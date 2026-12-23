"""Explicit machine state, nexus selection and durable native-attempt fencing."""

from __future__ import annotations

import fcntl
import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from folded.model import (
    DEFAULT_RETENTION_DAYS,
    DeliveryError,
    canonical,
    compact_harness_evidence,
    cutoff_timestamp,
    identifier,
    matches_envelope,
    retention_bytes_value,
    retention_cutoff,
    retention_days_value,
    timestamp,
    utc_now,
)
from folded.store import Store, parse_retention_setting, sqlite_file_sizes, sqlite_reclaim

MACHINE_APPLICATION_ID = 0x464D4332
DEFAULT_PORT = 47437
MACHINE_SCHEMA_VERSION = 2
# Receipt metadata is independent of the three-value envelope write contract.
_OUTBOX_RECEIPTS = """CREATE TABLE IF NOT EXISTS outbox_receipts(
    id TEXT PRIMARY KEY REFERENCES outbox(id) ON DELETE CASCADE, accepted_at TEXT NOT NULL)"""
# A positive marker distinguishes new saves from pre-tracking gaps (including v2).
_OUTBOX_TRACKED = """CREATE TABLE IF NOT EXISTS outbox_tracked(
    id TEXT PRIMARY KEY REFERENCES outbox(id) ON DELETE CASCADE)"""
_UNSET = object()
_TERMINAL_OUTCOMES = ("delivered", "pending", "nonexistent")


def server_url(value: str) -> str:
    """Keep ordinary encrypted transport outside the local machine."""
    if not isinstance(value, str):
        raise DeliveryError("invalid-request", "Expected a server URL string")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except (TypeError, ValueError) as exc:
        raise DeliveryError("invalid-request", "Expected a server URL") from exc
    if (
        parsed.username is not None
        or parsed.password is not None
        or not parsed.hostname
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
        or (port is not None and not 1 <= port <= 65535)
        or parsed.scheme not in {"http", "https"}
    ):
        raise DeliveryError("invalid-request", "Use an HTTP(S) server origin without credentials")
    if parsed.scheme != "https" and parsed.hostname not in {"127.0.0.1", "::1", "localhost"}:
        raise DeliveryError("invalid-request", "Off-machine connections require HTTPS")
    canonical(value)
    return urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))


class Machine:
    """One explicitly initialized directory; no legacy discovery or implicit adoption."""

    def __init__(self, root: Path, machine_id: str) -> None:
        self.root = root
        self.machine_id = machine_id
        self.path = root / "machine.sqlite"

    @classmethod
    def create(cls, path: str | Path) -> Machine:
        root = Path(path).resolve()
        try:
            root.mkdir(parents=True, exist_ok=False)
        except FileExistsError as exc:
            raise DeliveryError(
                "already-exists", "Machine initialization requires a new directory"
            ) from exc
        machine_id = str(uuid4())
        machine = cls(root, machine_id)
        try:
            with closing(sqlite3.connect(machine.path)) as db:
                db.execute("PRAGMA journal_mode=WAL")
                db.executescript("""
                    CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                    CREATE TABLE nexuses(id TEXT PRIMARY KEY,name TEXT NOT NULL,url TEXT NOT NULL,
                      host_machine TEXT NOT NULL,path TEXT);
                    CREATE TABLE nodes(nexus TEXT NOT NULL,machine TEXT NOT NULL,url TEXT NOT NULL,
                      PRIMARY KEY(nexus,machine));
                    CREATE TABLE outbox(id TEXT PRIMARY KEY,nexus TEXT NOT NULL,
                      envelope TEXT NOT NULL);
                    CREATE TABLE attempts(key TEXT PRIMARY KEY,nexus TEXT NOT NULL,
                      recipient TEXT NOT NULL,attempt TEXT NOT NULL,payload TEXT,
                      phase TEXT NOT NULL,result TEXT,updated_at TEXT NOT NULL);
                    CREATE TABLE workers(address TEXT PRIMARY KEY,route TEXT NOT NULL,
                      native_id TEXT,start_identity TEXT,state TEXT NOT NULL);
                """)
                db.execute(_OUTBOX_RECEIPTS)
                db.execute(_OUTBOX_TRACKED)
                db.execute(f"PRAGMA application_id={MACHINE_APPLICATION_ID}")
                db.executemany(
                    "INSERT INTO metadata VALUES (?,?)",
                    [
                        ("machine_id", machine_id),
                        ("server_url", f"http://127.0.0.1:{DEFAULT_PORT}"),
                        ("schema_version", str(MACHINE_SCHEMA_VERSION)),
                    ],
                )
                db.commit()
            (root / "nexuses").mkdir()
        except BaseException:
            # Only this newly created, unpublished registry is ours to remove.
            if machine.path.is_file():
                machine.path.unlink()
            try:
                root.rmdir()
            except OSError:
                pass
            raise
        return machine

    @classmethod
    def open(cls, path: str | Path) -> Machine:
        root = Path(path).resolve()
        database = root / "machine.sqlite"
        if not database.is_file():
            raise DeliveryError(
                "not-initialized", "Initialize an explicit new machine directory first"
            )
        try:
            with closing(
                sqlite3.connect(database.as_uri() + "?mode=rw", uri=True, timeout=10)
            ) as db:
                if db.execute("PRAGMA application_id").fetchone()[0] != MACHINE_APPLICATION_ID:
                    raise DeliveryError("not-initialized", "Unknown machine-state format")
                row = db.execute("SELECT value FROM metadata WHERE key='machine_id'").fetchone()
                if row is None:
                    raise DeliveryError("not-initialized", "Machine identity is missing")
                machine_id = identifier(row[0])
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                raise DeliveryError("unavailable", "Machine database is busy") from exc
            raise DeliveryError("not-initialized", "Unknown machine-state format") from exc
        except sqlite3.DatabaseError as exc:
            raise DeliveryError("not-initialized", "Unknown machine-state format") from exc
        return cls(root, machine_id)

    @contextmanager
    def db(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        with closing(
            sqlite3.connect(
                self.path.as_uri() + "?mode=rw", uri=True, timeout=10, isolation_level=None
            )
        ) as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.row_factory = sqlite3.Row
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @contextmanager
    def server_lock(self) -> Iterator[None]:
        with (self.root / "server.lock").open("a+b") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise DeliveryError(
                    "invalid-state", "This machine already has a Folded server"
                ) from exc
            try:
                yield
            finally:
                fcntl.flock(handle, fcntl.LOCK_UN)

    def info(self) -> dict:
        with self.db() as db:
            return dict(
                db.execute(
                    "SELECT key,value FROM metadata WHERE key IN ('machine_id','server_url')"
                )
            )

    def retention_policy(self) -> tuple[int | None, int | None]:
        with self.db() as db:
            rows = dict(
                db.execute(
                    "SELECT key,value FROM metadata WHERE key IN "
                    "('retention_days','retention_max_bytes')"
                )
            )
        try:
            days = parse_retention_setting(
                rows.get("retention_days"), DEFAULT_RETENTION_DAYS, retention_days_value
            )
        except (ValueError, DeliveryError) as exc:
            raise DeliveryError("not-initialized", "Invalid stored retention_days setting") from exc
        try:
            max_bytes = parse_retention_setting(
                rows.get("retention_max_bytes"), None, retention_bytes_value
            )
        except (ValueError, DeliveryError) as exc:
            raise DeliveryError(
                "not-initialized", "Invalid stored retention_max_bytes setting"
            ) from exc
        return days, max_bytes

    def retention(self) -> dict[str, Any]:
        days, max_bytes = self.retention_policy()
        return {"machine_id": self.machine_id, "retain_days": days, "max_bytes": max_bytes}

    def set_retention(
        self, *, retain_days: Any = _UNSET, max_bytes: Any = _UNSET
    ) -> dict[str, Any]:
        updates: list[tuple[str, int | None]] = []
        if retain_days is not _UNSET:
            updates.append(("retention_days", retention_days_value(retain_days)))
        if max_bytes is not _UNSET:
            updates.append(("retention_max_bytes", retention_bytes_value(max_bytes)))
        if updates:
            with self.db(write=True) as db:
                for key, value in updates:
                    encoded = "none" if value is None else str(value)
                    db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", (key, encoded))
        return self.retention()

    def disk_usage(self) -> dict[str, Any]:
        """Explicit local machine.sqlite occupancy and protected vs disposable record counts."""
        with self.db() as db:
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            page_count = db.execute("PRAGMA page_count").fetchone()[0]
            freelist_count = db.execute("PRAGMA freelist_count").fetchone()[0]
            outbox_count = db.execute("SELECT count(*) FROM outbox").fetchone()[0]
            unresolved_outbox = (
                outbox_count - db.execute("SELECT count(*) FROM outbox_receipts").fetchone()[0]
            )
            attempts_count = db.execute("SELECT count(*) FROM attempts").fetchone()[0]
            unresolved_attempts = db.execute(
                """SELECT count(*) FROM attempts
                   WHERE phase='prepared'
                      OR (phase='sending'
                          AND (result IS NULL
                               OR json_extract(result, '$.outcome') NOT IN (?,?,?)))""",
                _TERMINAL_OUTCOMES,
            ).fetchone()[0]
            workers_count = db.execute("SELECT count(*) FROM workers").fetchone()[0]
        retain_days, max_bytes = self.retention_policy()
        db_bytes, wal_bytes, shm_bytes = sqlite_file_sizes(self.path)
        return {
            "machine_id": self.machine_id,
            "total_bytes": db_bytes + wal_bytes + shm_bytes,
            "db_bytes": db_bytes,
            "wal_bytes": wal_bytes,
            "shm_bytes": shm_bytes,
            "page_bytes": page_count * page_size,
            "free_bytes": freelist_count * page_size,
            "outbox_count": outbox_count,
            "unresolved_outbox_count": unresolved_outbox,
            "attempts_count": attempts_count,
            "unresolved_attempts_count": unresolved_attempts,
            "workers_count": workers_count,
            "retain_days": retain_days,
            "max_bytes": max_bytes,
        }

    def migrate(
        self, *, now: datetime | None = None, apply_retention: bool = False
    ) -> dict[str, Any]:
        """Restart-safe machine.sqlite upgrade: add outbox receipts, compact legacy attempt
        results, reclaim SQLite space, and optionally run retention on disposable rows only."""
        bytes_before = sum(sqlite_file_sizes(self.path))
        compacted_attempts = 0
        schema_changed = False
        with self.db() as db:
            ver_row = db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()
            already_v2 = ver_row is not None and ver_row[0] == str(MACHINE_SCHEMA_VERSION)
        with self.db(write=True) as db:
            db.execute(_OUTBOX_TRACKED)
        if not already_v2:
            with self.db(write=True) as db:
                db.execute(_OUTBOX_RECEIPTS)
                updates: list[tuple[str, str]] = []
                for row in db.execute("SELECT key, result FROM attempts WHERE result IS NOT NULL"):
                    try:
                        parsed = json.loads(row["result"])
                    except ValueError:
                        continue
                    if not isinstance(parsed, dict):
                        continue
                    ev = parsed.get("evidence")
                    if isinstance(ev, dict):
                        new_ev = {k: v for k, v in ev.items() if k != "initial_result"}
                        if isinstance(new_ev.get("harness"), dict):
                            new_ev["harness"] = compact_harness_evidence(new_ev["harness"])
                        new_parsed = {**parsed, "evidence": new_ev}
                        encoded = canonical(new_parsed)
                        if encoded != row["result"]:
                            updates.append((encoded, row["key"]))
                if updates:
                    db.executemany("UPDATE attempts SET result=? WHERE key=?", updates)
                    compacted_attempts = len(updates)
                db.execute(
                    "INSERT OR REPLACE INTO metadata VALUES ('schema_version', ?)",
                    (str(MACHINE_SCHEMA_VERSION),),
                )
                schema_changed = True
        reclaim_ok = True
        if schema_changed or compacted_attempts:
            reclaim_ok = sqlite_reclaim(self.path)
        purge: dict[str, Any] | None = None
        if apply_retention:
            days, max_bytes = self.retention_policy()
            if days is not None or max_bytes is not None:
                before = retention_cutoff(days, now or datetime.now(UTC))
                purge = self.purge_local(before=before, max_bytes=max_bytes)
        bytes_after = sum(sqlite_file_sizes(self.path))
        usage = self.disk_usage()
        return {
            "machine_id": self.machine_id,
            "schema_version": MACHINE_SCHEMA_VERSION,
            "migrated": schema_changed,
            "compacted_attempt_rows": compacted_attempts,
            "deleted_attempts": purge["deleted_attempts"] if purge else 0,
            "deleted_outbox": purge["deleted_outbox"] if purge else 0,
            "protected_attempts": usage["unresolved_attempts_count"],
            "protected_outbox": usage["unresolved_outbox_count"],
            "reclamation_busy": (not reclaim_ok)
            or (purge is not None and purge["unreached_reason"] == "reclamation-busy"),
            "bytes_before": bytes_before,
            "bytes_after": bytes_after,
            "reclaimed_bytes": max(0, bytes_before - bytes_after),
        }

    def purge_local(
        self, *, before: str | None = None, max_bytes: int | None = None
    ) -> dict[str, Any]:
        """Delete ONLY disposable machine.sqlite rows (terminal attempts and already-accepted
        outbox entries), never machine identity, workers, or unresolved work."""
        if before is None and max_bytes is None:
            raise DeliveryError("invalid-request", "Specify before, max_bytes, or both")
        cutoff = cutoff_timestamp(before) if before is not None else None
        limit = retention_bytes_value(max_bytes)
        deleted_attempts = 0
        deleted_outbox = 0
        reclaimed = False
        reclamation_busy = False

        if cutoff is not None:
            with self.db(write=True) as db:
                deleted_attempts += db.execute(
                    """DELETE FROM attempts
                       WHERE updated_at < ?
                         AND (phase='abandoned'
                              OR (phase='sending'
                                  AND result IS NOT NULL
                                  AND json_extract(result, '$.outcome') IN (?,?,?)))""",
                    (cutoff, *_TERMINAL_OUTCOMES),
                ).rowcount
                deleted_outbox += db.execute(
                    "DELETE FROM outbox WHERE id IN "
                    "(SELECT id FROM outbox_receipts WHERE accepted_at < ?)",
                    (cutoff,),
                ).rowcount
            if deleted_attempts or deleted_outbox:
                if not sqlite_reclaim(self.path):
                    reclamation_busy = True
                reclaimed = True

        if limit is not None:
            total_bytes = sum(sqlite_file_sizes(self.path))
            if total_bytes > limit and not reclaimed:
                if not sqlite_reclaim(self.path):
                    reclamation_busy = True
                reclaimed = True
                total_bytes = sum(sqlite_file_sizes(self.path))
            while total_bytes > limit and not reclamation_busy:
                excess = total_bytes - limit
                target = max(1, (excess * 3) // 4)
                with self.db(write=True) as db:
                    att_keys: list[str] = []
                    out_ids: list[str] = []
                    estimated = 0
                    for row in db.execute(
                        """SELECT key,
                                  coalesce(length(CAST(payload AS BLOB)), 0)
                                  + coalesce(length(CAST(result AS BLOB)), 0) + 128 AS approx
                           FROM attempts
                           WHERE phase='abandoned'
                              OR (phase='sending'
                                  AND result IS NOT NULL
                                  AND json_extract(result, '$.outcome') IN (?,?,?))
                           ORDER BY updated_at, key""",
                        _TERMINAL_OUTCOMES,
                    ):
                        att_keys.append(row["key"])
                        estimated += row["approx"]
                        if estimated >= target or len(att_keys) >= 1000:
                            break
                    if estimated < target:
                        for row in db.execute(
                            """SELECT id, length(CAST(envelope AS BLOB)) + 128 AS approx
                               FROM outbox JOIN outbox_receipts USING(id)
                               ORDER BY accepted_at, id"""
                        ):
                            out_ids.append(row["id"])
                            estimated += row["approx"]
                            if estimated >= target or len(out_ids) >= 1000:
                                break
                    if not att_keys and not out_ids:
                        break
                    for start in range(0, len(att_keys), 500):
                        chunk = att_keys[start : start + 500]
                        ph = ",".join("?" for _ in chunk)
                        deleted_attempts += db.execute(
                            f"DELETE FROM attempts WHERE key IN ({ph})", chunk
                        ).rowcount
                    for start in range(0, len(out_ids), 500):
                        chunk = out_ids[start : start + 500]
                        ph = ",".join("?" for _ in chunk)
                        deleted_outbox += db.execute(
                            f"DELETE FROM outbox WHERE id IN ({ph})", chunk
                        ).rowcount
                if not sqlite_reclaim(self.path):
                    reclamation_busy = True
                    break
                total_bytes = sum(sqlite_file_sizes(self.path))

        usage = self.disk_usage()
        total_bytes = usage["total_bytes"]
        if limit is None:
            target_reached = None
            unreached_reason = None
        elif total_bytes <= limit:
            target_reached = True
            unreached_reason = None
        else:
            target_reached = False
            unreached_reason = (
                "reclamation-busy" if reclamation_busy else "protected-machine-state-exceeds-limit"
            )
        return {
            "machine_id": self.machine_id,
            "before": cutoff,
            "max_bytes": limit,
            "deleted_attempts": deleted_attempts,
            "deleted_outbox": deleted_outbox,
            "protected_attempts": usage["unresolved_attempts_count"],
            "protected_outbox": usage["unresolved_outbox_count"],
            "total_bytes": total_bytes,
            "target_reached": target_reached,
            "unreached_reason": unreached_reason,
        }

    def _enforce_admission_budget(self) -> None:
        """Refuse new local work when a configured machine max_bytes budget is filled by
        protected/unresolved work; first reclaims disposable terminal records."""
        _, max_bytes = self.retention_policy()
        if max_bytes is None:
            return
        if sum(sqlite_file_sizes(self.path)) < max_bytes:
            return
        result = self.purge_local(max_bytes=max_bytes)
        if result["total_bytes"] >= max_bytes:
            raise DeliveryError(
                "unavailable",
                "Machine local storage budget is full with protected or unresolved work; "
                "resolve pending items or raise machine max_bytes",
            )

    def configure_url(self, value: str) -> None:
        value = server_url(value)
        with self.db(write=True) as db:
            db.execute("UPDATE metadata SET value=? WHERE key='server_url'", (value,))
            db.execute("UPDATE nexuses SET url=? WHERE path IS NOT NULL", (value,))

    def host(self, name: str) -> dict:
        candidate = self.root / "nexuses" / (uuid4().hex + ".sqlite")
        store = Store.create(candidate, name)
        info = store.info()
        try:
            with self.db(write=True) as db:
                url = db.execute("SELECT value FROM metadata WHERE key='server_url'").fetchone()[0]
                db.execute(
                    "INSERT INTO nexuses VALUES (?,?,?,?,?)",
                    (store.nexus_id, info["name"], url, self.machine_id, str(candidate)),
                )
        except BaseException:
            candidate.unlink()
            raise
        return {
            "id": store.nexus_id,
            "name": info["name"],
            "url": url,
            "host_machine": self.machine_id,
            "path": str(candidate),
        }

    def nexus(self, nexus_id: str) -> dict:
        nexus_id = identifier(nexus_id)
        with self.db() as db:
            row = db.execute("SELECT * FROM nexuses WHERE id=?", (nexus_id,)).fetchone()
            if row is None:
                raise DeliveryError("foreign-nexus", "Select a hosted or explicitly joined NexusID")
            return dict(row)

    def nexuses(self) -> list[dict]:
        with self.db() as db:
            return [dict(row) for row in db.execute("SELECT * FROM nexuses ORDER BY id")]

    def join(self, nexus_id: str, name: str, host_machine: str, url: str) -> dict:
        nexus_id, host_machine = identifier(nexus_id), identifier(host_machine)
        url = server_url(url)
        with self.db(write=True) as db:
            old = db.execute("SELECT * FROM nexuses WHERE id=?", (nexus_id,)).fetchone()
            if old and (old["path"] or old["host_machine"] != host_machine):
                raise DeliveryError("integrity-conflict", "Nexus host identity cannot be replaced")
            db.execute(
                "INSERT INTO nexuses VALUES (?,?,?,?,NULL) ON CONFLICT(id) DO UPDATE SET "
                "name=excluded.name,url=excluded.url",
                (nexus_id, name, url, host_machine),
            )
        return self.nexus(nexus_id)

    def store(self, nexus_id: str) -> Store:
        row = self.nexus(nexus_id)
        if row["path"] is None:
            raise DeliveryError("foreign-nexus", "Connect directly to the selected nexus host")
        store = Store.open(row["path"])
        if store.nexus_id != nexus_id:
            raise DeliveryError(
                "integrity-conflict", "Stored nexus identity does not match selection"
            )
        return store

    def bind_node(self, nexus_id: str, machine_id: str, url: str) -> None:
        self.store(nexus_id)
        machine_id, url = identifier(machine_id), server_url(url)
        with self.db(write=True) as db:
            db.execute(
                "INSERT INTO nodes VALUES (?,?,?) ON CONFLICT(nexus,machine) DO UPDATE "
                "SET url=excluded.url",
                (nexus_id, machine_id, url),
            )

    def node(self, nexus_id: str, machine_id: str) -> str:
        if machine_id == self.machine_id:
            return self.info()["server_url"]
        with self.db() as db:
            row = db.execute(
                "SELECT url FROM nodes WHERE nexus=? AND machine=?",
                (nexus_id, identifier(machine_id)),
            ).fetchone()
            if row is None:
                raise DeliveryError("unavailable", "Destination machine has not joined this nexus")
            return row[0]

    def save_envelope(self, message_id: str, nexus_id: str, envelope: dict) -> None:
        encoded = canonical(envelope)
        with self.db() as db:
            existing = db.execute(
                "SELECT envelope FROM outbox WHERE id=?", (message_id,)
            ).fetchone()
        if existing is not None:
            if existing[0] != encoded:
                raise DeliveryError("integrity-conflict", "An outbox hash cannot change bytes")
            return
        self._enforce_admission_budget()
        with self.db(write=True) as db:
            old = db.execute("SELECT envelope FROM outbox WHERE id=?", (message_id,)).fetchone()
            if old and old[0] != encoded:
                raise DeliveryError("integrity-conflict", "An outbox hash cannot change bytes")
            if old is None:
                db.execute("INSERT INTO outbox VALUES (?,?,?)", (message_id, nexus_id, encoded))
                db.execute("INSERT INTO outbox_tracked VALUES (?)", (message_id,))

    def reconcile_outbox(
        self, nexus_id: str, lookup: Callable[[list[str]], dict], apply_digest: str | None
    ) -> dict[str, Any]:
        """Preview exact acceptances, or apply only a still-matching preview atomically."""
        self.nexus(nexus_id)
        missing: dict[str, bool] = {}
        candidates = []
        with self.db() as db:
            existing = db.execute(
                "SELECT count(*) FROM outbox JOIN outbox_receipts USING(id) WHERE nexus=?",
                (nexus_id,),
            ).fetchone()[0]
            for mid, encoded, tracked in db.execute(
                """SELECT o.id, o.envelope, t.id IS NOT NULL FROM outbox o
                   LEFT JOIN outbox_receipts r USING(id) LEFT JOIN outbox_tracked t USING(id)
                   WHERE o.nexus=? AND r.id IS NULL ORDER BY o.id""",
                (nexus_id,),
            ):
                missing[mid] = tracked
                if matches_envelope(encoded, nexus_id, mid):
                    candidates.append(mid)

        # No machine transaction spans a host request. Fail before any writes on outage.
        verified: dict[str, str] = {}
        for start in range(0, len(candidates), 500):
            batch = candidates[start : start + 500]
            reply = lookup(batch)
            receipts = reply.get("receipts") if isinstance(reply, dict) else None
            if (
                not isinstance(receipts, dict)
                or reply.get("nexus_id") != nexus_id
                or not receipts.keys() <= set(batch)
            ):
                raise DeliveryError("uncorrelated-evidence", "Unmatched host receipt batch")
            for mid, accepted in receipts.items():
                timestamp(accepted)
                verified[mid] = accepted

        digest = sha256(canonical([self.machine_id, nexus_id, verified]).encode()).hexdigest()
        written = 0
        if apply_digest is not None and verified:
            if apply_digest != digest:
                raise DeliveryError("invalid-state", "Acceptance set changed. Preview again")
            with self.db(write=True) as db:
                for mid, accepted in verified.items():
                    row = db.execute(
                        "SELECT envelope FROM outbox WHERE nexus=? AND id=?", (nexus_id, mid)
                    ).fetchone()
                    if not row or not matches_envelope(row[0], nexus_id, mid):
                        raise DeliveryError("invalid-state", "Outbox changed. Preview again")
                    written += db.execute(
                        "INSERT OR IGNORE INTO outbox_receipts VALUES (?,?)", (mid, accepted)
                    ).rowcount

        unproven = missing.keys() - verified.keys()
        pending = sum(missing[mid] for mid in unproven)
        return {
            "machine_id": self.machine_id,
            "nexus_id": nexus_id,
            "already_receipted": existing,
            "verified_accepted": len(verified),
            "legacy_unknown": len(unproven) - pending,
            "pending_since_tracking": pending,
            "preview_digest": digest,
            "written": written,
            "dry_run": apply_digest is None,
        }

    def mark_outbox_accepted(self, message_id: str, accepted_at: str) -> None:
        """Keep the first acceptance time, unless another sweep already removed the copy."""
        with self.db(write=True) as db:
            db.execute(
                "INSERT OR IGNORE INTO outbox_receipts SELECT id,? FROM outbox WHERE id=?",
                (accepted_at, message_id),
            )

    def envelope(self, message_id: str) -> dict:
        with self.db() as db:
            row = db.execute("SELECT envelope FROM outbox WHERE id=?", (message_id,)).fetchone()
            if row is None:
                raise DeliveryError("not-found", "No retained outgoing envelope with that hash")
            return json.loads(row[0])

    @staticmethod
    def attempt_key(nexus_id: str, recipient: dict, attempt: str) -> str:
        return canonical([identifier(nexus_id), recipient, identifier(attempt)])

    def prepare_attempt(self, nexus_id: str, recipient: dict, attempt: str, payload: str) -> dict:
        key = self.attempt_key(nexus_id, recipient, attempt)
        with self.db() as db:
            existing = db.execute("SELECT payload FROM attempts WHERE key=?", (key,)).fetchone()
        if existing is None:
            self._enforce_admission_budget()
        with self.db(write=True) as db:
            row = db.execute("SELECT * FROM attempts WHERE key=?", (key,)).fetchone()
            if row is None:
                db.execute(
                    "INSERT INTO attempts"
                    "(key,nexus,recipient,attempt,payload,phase,result,updated_at) "
                    "VALUES (?,?,?,?,?,'prepared',NULL,?)",
                    (key, nexus_id, canonical(recipient), attempt, payload, utc_now()),
                )
            elif row["payload"] is not None and row["payload"] != payload:
                raise DeliveryError(
                    "integrity-conflict", "A native attempt cannot change its input"
                )
            elif row["payload"] is None and row["result"] is not None:
                result = json.loads(row["result"])
                if (
                    result["outcome"] == "not_delivered"
                    and result["evidence"].get("submitted_payload_sha256")
                    != sha256(payload.encode()).hexdigest()
                ):
                    raise DeliveryError(
                        "integrity-conflict", "A native attempt cannot change its input"
                    )
        return self.attempt(nexus_id, recipient, attempt)

    def claim_attempt(self, key: str) -> bool:
        with self.db(write=True) as db:
            return (
                db.execute(
                    "UPDATE attempts SET phase='sending',updated_at=? WHERE key=? "
                    "AND phase='prepared'",
                    (utc_now(), key),
                ).rowcount
                == 1
            )

    def reconcile_attempt(self, nexus_id: str, recipient: dict, attempt: str) -> dict:
        """Absence is safe to retry only after this transaction fences delayed delivery."""
        key = self.attempt_key(nexus_id, recipient, attempt)
        with self.db(write=True) as db:
            db.execute(
                "INSERT OR IGNORE INTO attempts"
                "(key,nexus,recipient,attempt,payload,phase,result,updated_at) "
                "VALUES (?,?,?,?,NULL,'abandoned',NULL,?)",
                (key, nexus_id, canonical(recipient), attempt, utc_now()),
            )
            db.execute(
                "UPDATE attempts SET phase='abandoned',updated_at=? WHERE key=? "
                "AND phase='prepared'",
                (utc_now(), key),
            )
        return self.attempt(nexus_id, recipient, attempt)

    def attempt(self, nexus_id: str, recipient: dict, attempt: str) -> dict:
        with self.db() as db:
            row = db.execute(
                "SELECT * FROM attempts WHERE key=?",
                (self.attempt_key(nexus_id, recipient, attempt),),
            ).fetchone()
            if row is None:
                raise DeliveryError("not-found", "Unknown executor attempt")
            result = dict(row)
            result["result"] = json.loads(result["result"]) if result["result"] else None
            return result

    def finish_attempt(self, key: str, result: dict) -> None:
        encoded = canonical(result)
        with self.db(write=True) as db:
            # Keep an exact negative receipt even when the host lost the response. If the
            # executor forgot the attempt, reconciliation could treat it as never started.
            db.execute(
                "UPDATE attempts SET result=?,updated_at=?,"
                "payload=CASE WHEN ? THEN NULL ELSE payload END "
                "WHERE key=? AND phase='sending'",
                (encoded, utc_now(), result["outcome"] == "not_delivered", key),
            )

    def record_worker(
        self,
        recipient: dict,
        route: dict,
        native_id: str | None,
        start_identity: str | None,
        state: str,
        *,
        exclusive: bool = False,
    ) -> None:
        with self.db(write=True) as db:
            sql = "INSERT INTO workers VALUES (?,?,?,?,?)"
            if not exclusive:
                sql += (
                    " ON CONFLICT(address) DO UPDATE SET route=excluded.route,"
                    "native_id=excluded.native_id,start_identity=excluded.start_identity,"
                    "state=excluded.state"
                )
            try:
                db.execute(
                    sql, (canonical(recipient), canonical(route), native_id, start_identity, state)
                )
            except sqlite3.IntegrityError:
                raise DeliveryError(
                    "invalid-state", "Native worker identity already recorded; ownership preserved"
                ) from None

    def workers(self) -> list[dict]:
        with self.db() as db:
            return [
                {
                    **dict(row),
                    "address": json.loads(row["address"]),
                    "route": json.loads(row["route"]),
                }
                for row in db.execute("SELECT * FROM workers ORDER BY address")
            ]

    def worker(self, recipient: dict) -> dict:
        with self.db() as db:
            row = db.execute(
                "SELECT * FROM workers WHERE address=?", (canonical(recipient),)
            ).fetchone()
        if row is None:
            raise DeliveryError(
                "invalid-state", "Only a recorded Folded-created worker can be stopped"
            )
        return {
            **dict(row),
            "address": json.loads(row["address"]),
            "route": json.loads(row["route"]),
        }
