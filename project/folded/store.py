"""Transactional nexus-owned acceptance, recipient copies, and delivery evidence."""

from __future__ import annotations

import base64
import json
import os
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

from folded.model import (
    DEFAULT_NEXUS_MAX_BYTES,
    DEFAULT_RETENTION_DAYS,
    Address,
    Coordinator,
    DeliveryError,
    Envelope,
    MessageTooLarge,
    State,
    Thread,
    _Bounce,
    _Nexus,
    _Room,
    address,
    canonical,
    compact_observation,
    cutoff_timestamp,
    decode_attachment_bytes,
    identifier,
    matches_envelope,
    message_hash,
    name,
    normalize_attachment_refs,
    retention_bytes_value,
    retention_cutoff,
    retention_days_value,
    timestamp,
    utc_now,
)
from folded.model import (
    topic as normalize_topic,
)

APPLICATION_ID = 0x464F4C32
TRANSPORT_LIMIT_REASON = "Envelope exceeds native transport byte limit"
SCHEMA = (
    "CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE endpoints (address TEXT PRIMARY KEY, handle TEXT NOT NULL UNIQUE,
       route TEXT NOT NULL, managed INTEGER NOT NULL CHECK(managed IN (0,1)))""",
    "CREATE TABLE rooms (room_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
    """CREATE TABLE subscriptions (room_id TEXT REFERENCES rooms(room_id),
       address TEXT REFERENCES endpoints(address), PRIMARY KEY(room_id,address))""",
    """CREATE TABLE messages (id TEXT PRIMARY KEY, envelope TEXT NOT NULL,
       sender TEXT NOT NULL, room_id TEXT, sent_at TEXT NOT NULL, accepted_at TEXT NOT NULL,
       topic TEXT)""",
    """CREATE TABLE deliveries (message_id TEXT REFERENCES messages(id),
       recipient TEXT REFERENCES endpoints(address), state TEXT NOT NULL, reason TEXT NOT NULL,
       attempt TEXT, transmitting INTEGER NOT NULL DEFAULT 0, cancel_reason TEXT,
       updated_at TEXT NOT NULL, bounce_id TEXT, PRIMARY KEY(message_id,recipient))""",
    """CREATE TABLE evidence (sequence INTEGER PRIMARY KEY, message_id TEXT NOT NULL,
       recipient TEXT NOT NULL, observed_at TEXT NOT NULL, observation TEXT NOT NULL)""",
    """CREATE TABLE attachments (attachment_id TEXT PRIMARY KEY,
       message_id TEXT NOT NULL REFERENCES messages(id), position INTEGER NOT NULL,
       media_type TEXT NOT NULL, filename TEXT, size_bytes INTEGER NOT NULL,
       sha256 TEXT NOT NULL, data BLOB NOT NULL, UNIQUE(message_id,position))""",
    "CREATE INDEX delivery_ready ON deliveries(recipient,state)",
    "CREATE INDEX delivery_attempt ON deliveries(attempt) WHERE attempt IS NOT NULL",
    "CREATE INDEX evidence_copy ON evidence(message_id,recipient,sequence)",
    "CREATE INDEX attachment_message ON attachments(message_id,position)",
    "CREATE INDEX message_room_order ON messages(room_id,sent_at,id) WHERE room_id IS NOT NULL",
    "CREATE INDEX message_room_topic ON messages(room_id,topic) "
    "WHERE room_id IS NOT NULL AND topic IS NOT NULL",
    "CREATE INDEX message_sender ON messages(sender)",
    "CREATE INDEX message_accepted_at ON messages(accepted_at)",
)


_UNSET = object()
SPACE_PURGE_BATCH_LIMIT = 2000
STORE_SCHEMA_VERSION = 2


def sqlite_file_sizes(path: Path) -> tuple[int, int, int]:
    """Return exact on-disk (db_bytes, wal_bytes, shm_bytes) for one SQLite database."""

    def size(candidate: Path) -> int:
        try:
            return candidate.stat().st_size
        except FileNotFoundError:
            return 0

    base = str(path)
    return size(path), size(Path(base + "-wal")), size(Path(base + "-shm"))


def sqlite_reclaim(path: Path) -> bool:
    """Compact freelist pages and truncate the WAL so filesystem occupancy shrinks.
    Returns False without throwing when a concurrent reader/writer blocks reclamation."""
    db = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=0.2, isolation_level=None)
    try:
        pre = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if pre is None or pre[0] != 0:
            return False
        db.execute("VACUUM")
        post = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        return post is not None and post[0] == 0
    except sqlite3.OperationalError as exc:
        if exc.sqlite_errorcode in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            return False
        raise
    finally:
        db.close()


def parse_retention_setting(raw: str | None, default: int | None, validator: Any) -> int | None:
    """Decode one metadata retention setting: absent uses shipped default, 'none' disables."""
    if raw is None:
        return default
    if raw == "none":
        return None
    return validator(int(raw))


def _key(value: Any) -> str:
    return canonical(value.as_dict())


def _reservation_key(token: str) -> str:
    return canonical({"reservation": identifier(token)})


def _reserved(row: sqlite3.Row) -> bool:
    return "reservation" in json.loads(row["address"])


class Store:
    """One explicitly selected, fresh-format nexus file; no default or migration reader."""

    def __init__(self, path: Path, nexus_id: str) -> None:
        self.path = path.resolve()
        self.nexus_id = nexus_id

    @classmethod
    def create(cls, path: Path | str, display_name: str) -> Store:
        path = Path(path).resolve()
        normalized = name(display_name)
        nexus_id = str(uuid4())
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists():
            raise DeliveryError("already-exists", "Nexus creation refuses an existing file")
        fd, temporary_name = tempfile.mkstemp(prefix=".folded-create-", dir=path.parent)
        os.close(fd)
        temporary = Path(temporary_name)
        try:
            with closing(sqlite3.connect(temporary.as_uri() + "?mode=rw", uri=True)) as init_db:
                init_db.execute("PRAGMA journal_mode=WAL")
            store = cls(temporary, nexus_id)
            with store._db(write=True) as db:
                for statement in SCHEMA:
                    db.execute(statement)
                db.execute(f"PRAGMA application_id={APPLICATION_ID}")
                db.executemany(
                    "INSERT INTO metadata VALUES (?,?)",
                    (
                        ("nexus_id", nexus_id),
                        ("name", normalized),
                        ("schema_version", str(STORE_SCHEMA_VERSION)),
                    ),
                )
            # Publish a complete database without replacing a target created concurrently.
            os.link(temporary, path)
        except FileExistsError as exc:
            raise DeliveryError(
                "already-exists", "Nexus creation refuses an existing file"
            ) from exc
        except sqlite3.Error as exc:
            raise DeliveryError("not-initialized", "New nexus initialization failed") from exc
        finally:
            for suffix in ("", "-wal", "-shm"):
                side = Path(temporary_name + suffix)
                if side.exists():
                    side.unlink()
        return cls(path, nexus_id)

    @classmethod
    def open(cls, path: Path | str) -> Store:
        path = Path(path).resolve()
        if not path.is_file():
            raise DeliveryError("not-found", "The selected nexus file does not exist")
        try:
            with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=10)) as db:
                if db.execute("PRAGMA application_id").fetchone()[0] != APPLICATION_ID:
                    raise DeliveryError("not-initialized", "Not a new folded nexus file")
                row = db.execute("SELECT value FROM metadata WHERE key='nexus_id'").fetchone()
                if row is None:
                    raise DeliveryError("not-initialized", "Nexus identity is missing")
                nexus_id = identifier(row[0])
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                raise DeliveryError("unavailable", "The selected nexus database is busy") from exc
            raise DeliveryError(
                "not-initialized", "The selected nexus database is invalid"
            ) from exc
        except sqlite3.DatabaseError as exc:
            raise DeliveryError(
                "not-initialized", "The selected nexus database is invalid"
            ) from exc
        return cls(path, nexus_id)

    @contextmanager
    def _db(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        db = sqlite3.connect(
            self.path.as_uri() + "?mode=rw", uri=True, timeout=10, isolation_level=None
        )
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def info(self) -> dict[str, str]:
        with self._db() as db:
            return dict(
                db.execute("SELECT key,value FROM metadata WHERE key IN ('nexus_id','name')")
            )

    def rename_nexus(self, display_name: str) -> dict[str, str]:
        with self._db(write=True) as db:
            db.execute("UPDATE metadata SET value=? WHERE key='name'", (name(display_name),))
            return dict(
                db.execute("SELECT key,value FROM metadata WHERE key IN ('nexus_id','name')")
            )

    def _file_sizes(self) -> tuple[int, int, int]:
        return sqlite_file_sizes(self.path)

    def _reclaim(self) -> bool:
        return sqlite_reclaim(self.path)

    def disk_usage(self) -> dict[str, Any]:
        """Explicit on-disk nexus storage occupancy plus SQLite page and attachment statistics."""
        with self._db() as db:
            page_size = db.execute("PRAGMA page_size").fetchone()[0]
            page_count = db.execute("PRAGMA page_count").fetchone()[0]
            freelist_count = db.execute("PRAGMA freelist_count").fetchone()[0]
            message_count = db.execute("SELECT count(*) FROM messages").fetchone()[0]
            has_attachments = (
                db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attachments'"
                ).fetchone()
                is not None
            )
            if has_attachments:
                att_row = db.execute(
                    "SELECT count(*), coalesce(sum(size_bytes), 0) FROM attachments"
                ).fetchone()
                attachment_count, attachment_bytes = att_row[0], att_row[1]
            else:
                attachment_count, attachment_bytes = 0, 0
        retain_days, max_bytes = self.retention_policy()
        db_bytes, wal_bytes, shm_bytes = self._file_sizes()
        return {
            "nexus_id": self.nexus_id,
            "total_bytes": db_bytes + wal_bytes + shm_bytes,
            "db_bytes": db_bytes,
            "wal_bytes": wal_bytes,
            "shm_bytes": shm_bytes,
            "page_bytes": page_count * page_size,
            "free_bytes": freelist_count * page_size,
            "message_count": message_count,
            "attachment_count": attachment_count,
            "attachment_bytes": attachment_bytes,
            "retain_days": retain_days,
            "max_bytes": max_bytes,
        }

    def retention_policy(self) -> tuple[int | None, int | None]:
        with self._db() as db:
            return self._retention_policy(db)

    @staticmethod
    def _retention_policy(db: sqlite3.Connection) -> tuple[int | None, int | None]:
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
                rows.get("retention_max_bytes"), DEFAULT_NEXUS_MAX_BYTES, retention_bytes_value
            )
        except (ValueError, DeliveryError) as exc:
            raise DeliveryError(
                "not-initialized", "Invalid stored retention_max_bytes setting"
            ) from exc
        return days, max_bytes

    def _delivery_cutoff(self, db: sqlite3.Connection) -> str:
        # Compare canonical UTC acceptance timestamps in the same transaction as admission.
        days, _ = self._retention_policy(db)
        return retention_cutoff(days, datetime.now(UTC)) or ""

    def retention(self) -> dict[str, Any]:
        days, max_bytes = self.retention_policy()
        return {"nexus_id": self.nexus_id, "retain_days": days, "max_bytes": max_bytes}

    def set_retention(
        self, *, retain_days: Any = _UNSET, max_bytes: Any = _UNSET
    ) -> dict[str, Any]:
        updates: list[tuple[str, int | None]] = []
        if retain_days is not _UNSET:
            updates.append(("retention_days", retention_days_value(retain_days)))
        if max_bytes is not _UNSET:
            updates.append(("retention_max_bytes", retention_bytes_value(max_bytes)))
        if updates:
            with self._db(write=True) as db:
                for key, value in updates:
                    encoded = "none" if value is None else str(value)
                    db.execute("INSERT OR REPLACE INTO metadata VALUES (?, ?)", (key, encoded))
        return self.retention()

    def migrate(
        self, *, now: datetime | None = None, apply_retention: bool = False
    ) -> dict[str, Any]:
        """Restart-safe schema upgrade, legacy evidence compaction/dedup and optional retention
        cleanup with physical SQLite reclamation."""
        bytes_before = sum(self._file_sizes())
        compacted_rows = 0
        deduped_rows = 0
        schema_changed = False
        with self._db() as db:
            ver_row = db.execute("SELECT value FROM metadata WHERE key='schema_version'").fetchone()
            already_v2 = ver_row is not None and ver_row[0] == str(STORE_SCHEMA_VERSION)
        if not already_v2:
            with self._db(write=True) as db:
                db.execute(
                    """CREATE TABLE IF NOT EXISTS attachments (attachment_id TEXT PRIMARY KEY,
                       message_id TEXT NOT NULL REFERENCES messages(id), position INTEGER NOT NULL,
                       media_type TEXT NOT NULL, filename TEXT, size_bytes INTEGER NOT NULL,
                       sha256 TEXT NOT NULL, data BLOB NOT NULL, UNIQUE(message_id,position))"""
                )
                db.execute(
                    "CREATE INDEX IF NOT EXISTS attachment_message "
                    "ON attachments(message_id,position)"
                )
                db.execute(
                    "CREATE INDEX IF NOT EXISTS message_accepted_at ON messages(accepted_at)"
                )
                seen: dict[tuple[str, str], set[str]] = {}
                last_pending: dict[tuple[str, str], dict[str, Any]] = {}
                to_delete: list[int] = []
                to_update: list[tuple[str, int]] = []
                for row in db.execute(
                    "SELECT sequence, message_id, recipient, observation "
                    "FROM evidence ORDER BY message_id, recipient, sequence"
                ):
                    pair = (row["message_id"], row["recipient"])
                    raw_text = row["observation"]
                    try:
                        parsed = json.loads(raw_text)
                    except ValueError:
                        continue
                    if not isinstance(parsed, dict):
                        continue
                    compact_obj = compact_observation(parsed)
                    compact_text = canonical(compact_obj)
                    bucket = seen.setdefault(pair, set())
                    is_dup_exact = compact_text in bucket
                    is_dup_pending = False
                    if not is_dup_exact and compact_obj.get("outcome") == "pending":
                        keyed = {k: v for k, v in compact_obj.items() if k != "attempt"}
                        if last_pending.get(pair) == keyed:
                            is_dup_pending = True
                        else:
                            last_pending[pair] = keyed
                    else:
                        last_pending.pop(pair, None)
                    if is_dup_exact or is_dup_pending:
                        to_delete.append(row["sequence"])
                    else:
                        bucket.add(compact_text)
                        if compact_text != raw_text:
                            to_update.append((compact_text, row["sequence"]))
                if to_update:
                    db.executemany("UPDATE evidence SET observation=? WHERE sequence=?", to_update)
                    compacted_rows = len(to_update)
                for start in range(0, len(to_delete), 500):
                    chunk = to_delete[start : start + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    deduped_rows += db.execute(
                        f"DELETE FROM evidence WHERE sequence IN ({placeholders})", chunk
                    ).rowcount
                db.execute(
                    "INSERT OR REPLACE INTO metadata VALUES ('schema_version', ?)",
                    (str(STORE_SCHEMA_VERSION),),
                )
                schema_changed = True
        reclaim_ok = True
        if schema_changed or compacted_rows or deduped_rows:
            reclaim_ok = self._reclaim()
        purge: dict[str, Any] | None = None
        if apply_retention:
            days, max_bytes = self.retention_policy()
            if days is not None or max_bytes is not None:
                before = retention_cutoff(days, now or datetime.now(UTC))
                purge = self.purge_messages(before=before, max_bytes=max_bytes)
        bytes_after = sum(self._file_sizes())
        return {
            "nexus_id": self.nexus_id,
            "schema_version": STORE_SCHEMA_VERSION,
            "migrated": schema_changed,
            "compacted_evidence_rows": compacted_rows,
            "deduped_evidence_rows": deduped_rows,
            "deleted_messages": purge["deleted_messages"] if purge else 0,
            "deleted_attachments": purge["deleted_attachments"] if purge else 0,
            "skipped_in_flight": purge["skipped_in_flight"] if purge else 0,
            "reclamation_busy": (not reclaim_ok)
            or (purge is not None and purge["unreached_reason"] == "reclamation-busy"),
            "bytes_before": bytes_before,
            "bytes_after": bytes_after,
            "reclaimed_bytes": max(0, bytes_before - bytes_after),
        }

    @staticmethod
    def _endpoint(
        db: sqlite3.Connection,
        value: Address | dict[str, Any] | str,
        reason: str = "unknown-destination",
    ) -> sqlite3.Row:
        if isinstance(value, str):
            row = db.execute("SELECT * FROM endpoints WHERE handle=?", (name(value),)).fetchone()
            if row is not None and _reserved(row):
                raise DeliveryError("handle-in-use", "This handle is reserved for a new worker")
        else:
            row = db.execute(
                "SELECT * FROM endpoints WHERE address=?", (_key(address(value)),)
            ).fetchone()
        if row is None:
            raise DeliveryError(reason, "The endpoint is not registered in this nexus")
        return row

    @staticmethod
    def _public_endpoint(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "address": json.loads(row["address"]),
            "handle": row["handle"],
            "route": json.loads(row["route"]),
            "managed": bool(row["managed"]),
        }

    @staticmethod
    def _eligible(row: sqlite3.Row) -> bool:
        value = json.loads(row["address"])
        return value.get("harness") != "codex" or bool(row["managed"])

    @classmethod
    def _require_eligible(cls, row: sqlite3.Row) -> None:
        if not cls._eligible(row):
            raise DeliveryError("unmanaged", "Codex endpoint is known not to be app-server-managed")

    def register(
        self,
        value: Address | dict[str, Any],
        handle: str,
        route: dict[str, Any] | None = None,
        managed: bool | None = None,
    ) -> dict[str, Any]:
        endpoint = address(value)
        handle = name(handle)
        route = dict(route or {})
        if isinstance(endpoint, Thread) and endpoint.harness == "codex":
            if managed is False:
                raise DeliveryError("unmanaged", "Known unmanaged Codex sessions cannot register")
            if (
                managed is not True
                or not isinstance(route.get("app_server_endpoint"), str)
                or not route["app_server_endpoint"]
            ):
                raise DeliveryError(
                    "management-unverified",
                    "Positive app-server management evidence and endpoint are required",
                )
        with self._db(write=True) as db:
            existing = db.execute(
                "SELECT address FROM endpoints WHERE handle=?", (handle,)
            ).fetchone()
            if existing is not None and existing[0] != _key(endpoint):
                raise DeliveryError("handle-in-use", "Another endpoint already has this handle")
            db.execute(
                """INSERT INTO endpoints VALUES (?,?,?,1)
                ON CONFLICT(address) DO UPDATE SET handle=excluded.handle,
                route=excluded.route, managed=1""",
                (_key(endpoint), handle, canonical(route)),
            )
            return self._public_endpoint(self._endpoint(db, endpoint))

    def handle_taken(self, handle: str) -> bool:
        """Read-only: whether a handle is registered or reserved in this nexus. Advisory only;
        reserve_handle is the authoritative atomic check."""
        with self._db() as db:
            return (
                db.execute("SELECT 1 FROM endpoints WHERE handle=?", (name(handle),)).fetchone()
                is not None
            )

    def reserve_handle(self, handle: str, token: str) -> None:
        """Atomically reserve a handle for one new-worker launch, before any native effect.
        The endpoints handle uniqueness makes a concurrent or existing claim refuse."""
        handle, key = name(handle), _reservation_key(token)
        with self._db(write=True) as db:
            if db.execute("SELECT 1 FROM endpoints WHERE handle=?", (handle,)).fetchone():
                raise DeliveryError("handle-in-use", "Another endpoint already has this handle")
            db.execute("INSERT INTO endpoints VALUES (?,?,?,0)", (key, handle, canonical({})))

    def bind_reservation(self, token: str, launch_attempt_id: str) -> None:
        """Record the node's launch attempt against its reservation, once, for reconciliation."""
        key = _reservation_key(token)
        with self._db(write=True) as db:
            row = db.execute("SELECT route FROM endpoints WHERE address=?", (key,)).fetchone()
            if row is None:
                raise DeliveryError("not-found", "No such handle reservation")
            if json.loads(row["route"]):
                raise DeliveryError("stale-attempt", "This reservation is already bound")
            db.execute(
                "UPDATE endpoints SET route=? WHERE address=?",
                (canonical({"launch_attempt_id": identifier(launch_attempt_id)}), key),
            )

    def register_reserved(
        self, token: str, thread: Thread, route: dict[str, Any]
    ) -> dict[str, Any]:
        """Turn one reservation into the created thread's endpoint in a single transaction,
        keeping the reserved handle. Like adoption, the route is the one the session's own
        machine resolved for a session it confirmed exists."""
        key = _reservation_key(token)
        with self._db(write=True) as db:
            if db.execute("SELECT 1 FROM endpoints WHERE address=?", (key,)).fetchone() is None:
                raise DeliveryError("not-found", "No such handle reservation")
            if db.execute("SELECT 1 FROM endpoints WHERE address=?", (_key(thread),)).fetchone():
                raise DeliveryError("already-exists", "The created thread is already registered")
            db.execute(
                "UPDATE endpoints SET address=?, route=?, managed=1 WHERE address=?",
                (_key(thread), canonical(dict(route)), key),
            )
            return self._public_endpoint(self._endpoint(db, thread))

    def release_reservation(self, token: str) -> None:
        """Free a reservation whose launch is known not to have started."""
        with self._db(write=True) as db:
            db.execute("DELETE FROM endpoints WHERE address=?", (_reservation_key(token),))

    def adopt(self, thread: Thread, route: dict[str, Any]) -> dict[str, Any]:
        """Record an extant native session its own machine confirmed, on first use. An existing
        row for the address, including a known-unmanaged one, is returned unchanged."""
        handle = name(thread.harness + "-" + thread.session_id)
        with self._db(write=True) as db:
            key = _key(thread)
            if db.execute("SELECT 1 FROM endpoints WHERE address=?", (key,)).fetchone() is None:
                other = db.execute(
                    "SELECT address FROM endpoints WHERE handle=?", (handle,)
                ).fetchone()
                if other is not None:
                    raise DeliveryError(
                        "handle-in-use", "Another endpoint already has this session's handle"
                    )
                db.execute(
                    "INSERT INTO endpoints VALUES (?,?,?,1)", (key, handle, canonical(dict(route)))
                )
            return self._public_endpoint(self._endpoint(db, thread))

    def lookup(self, value: Address | dict[str, Any] | str) -> dict[str, Any]:
        with self._db() as db:
            return self._public_endpoint(self._endpoint(db, value))

    def participants(self) -> list[dict[str, Any]]:
        with self._db() as db:
            return [
                self._public_endpoint(row)
                for row in db.execute(
                    "SELECT * FROM endpoints WHERE json_extract(address, '$.reservation') IS NULL "
                    "ORDER BY handle"
                )
            ]

    def rename(self, value: Address | dict[str, Any] | str, handle: str) -> dict[str, Any]:
        handle = name(handle)
        with self._db(write=True) as db:
            row = self._endpoint(db, value)
            other = db.execute("SELECT address FROM endpoints WHERE handle=?", (handle,)).fetchone()
            if other is not None and other[0] != row["address"]:
                raise DeliveryError("handle-in-use", "Another endpoint already has this handle")
            db.execute("UPDATE endpoints SET handle=? WHERE address=?", (handle, row["address"]))
            return self._public_endpoint(self._endpoint(db, address(json.loads(row["address"]))))

    @staticmethod
    def _observe(
        db: sqlite3.Connection, message_id: str, recipient: str, observation: dict[str, Any]
    ) -> None:
        db.execute(
            "INSERT INTO evidence(message_id,recipient,observed_at,observation) VALUES (?,?,?,?)",
            (message_id, recipient, utc_now(), canonical(observation)),
        )

    @classmethod
    def _cancel(
        cls, db: sqlite3.Connection, row: sqlite3.Row, disposition: State, reason: str
    ) -> None:
        if row["state"] == State.PENDING or (
            row["state"] == State.IN_FLIGHT and not row["transmitting"]
        ):
            db.execute(
                "UPDATE deliveries SET state=?,reason=?,cancel_reason=?,updated_at=? WHERE "
                "message_id=? AND recipient=?",
                (disposition, reason, disposition, utc_now(), row["message_id"], row["recipient"]),
            )
        elif row["state"] in {State.IN_FLIGHT, State.UNCERTAIN} and row["cancel_reason"] is None:
            db.execute(
                "UPDATE deliveries SET cancel_reason=?,reason=?,updated_at=? WHERE "
                "message_id=? AND recipient=?",
                (
                    disposition,
                    reason + "; actual delivery remains unresolved",
                    utc_now(),
                    row["message_id"],
                    row["recipient"],
                ),
            )
        else:
            return
        cls._observe(
            db,
            row["message_id"],
            row["recipient"],
            {"source": "cancellation", "disposition": disposition, "reason": reason},
        )

    def mark_unmanaged(self, value: Address | dict[str, Any] | str) -> dict[str, Any]:
        with self._db(write=True) as db:
            endpoint = self._endpoint(db, value)
            if json.loads(endpoint["address"]).get("harness") != "codex":
                raise DeliveryError("invalid-state", "Only Codex has app-server eligibility")
            db.execute("UPDATE endpoints SET managed=0 WHERE address=?", (endpoint["address"],))
            copies = list(
                db.execute(
                    """SELECT * FROM deliveries WHERE recipient=? AND state IN (?,?,?)
                UNION
                SELECT d.* FROM deliveries d JOIN messages m ON m.id=d.message_id
                WHERE m.sender=? AND d.state IN (?,?,?)""",
                    (
                        endpoint["address"],
                        State.PENDING,
                        State.IN_FLIGHT,
                        State.UNCERTAIN,
                        endpoint["address"],
                        State.PENDING,
                        State.IN_FLIGHT,
                        State.UNCERTAIN,
                    ),
                )
            )
            for row in copies:
                self._cancel(
                    db,
                    row,
                    State.UNMANAGED,
                    "Codex management lost; no further delivery attempts",
                )
            return self._public_endpoint(
                self._endpoint(db, address(json.loads(endpoint["address"])))
            )

    def create_room(self, display_name: str) -> dict[str, str]:
        normalized = name(display_name)
        with self._db(write=True) as db:
            if db.execute("SELECT 1 FROM rooms WHERE name=?", (normalized,)).fetchone():
                raise DeliveryError("handle-in-use", "A room already has this name")
            room_id = str(uuid4())
            db.execute("INSERT INTO rooms VALUES (?,?)", (room_id, normalized))
            return {"room_id": room_id, "name": normalized}

    @staticmethod
    def _room(db: sqlite3.Connection, value: Any) -> sqlite3.Row:
        if isinstance(value, _Room):
            column, key = "room_id", value.room_id
        elif isinstance(value, dict) and set(value) == {"room_id"}:
            column, key = "room_id", identifier(value["room_id"])
        elif isinstance(value, dict) and set(value) == {"room"}:
            column, key = "name", name(value["room"])
        elif isinstance(value, str):
            column, key = "name", name(value)
        else:
            raise DeliveryError("invalid-name", "Expected a room name or explicit room_id")
        row = db.execute(f"SELECT * FROM rooms WHERE {column}=?", (key,)).fetchone()
        if row is None:
            raise DeliveryError("not-found", "Unknown room")
        return row

    def rooms(self) -> list[dict[str, str]]:
        with self._db() as db:
            return [dict(row) for row in db.execute("SELECT * FROM rooms ORDER BY name")]

    def members(self, room: str | dict[str, str]) -> list[dict[str, Any]]:
        with self._db() as db:
            room_id = self._room(db, room)["room_id"]
            return [
                self._public_endpoint(row)
                for row in db.execute(
                    """SELECT e.* FROM endpoints e
                JOIN subscriptions s ON s.address=e.address WHERE s.room_id=? ORDER BY e.handle""",
                    (room_id,),
                )
            ]

    def subscribe(
        self, room: str | dict[str, str], endpoint: Address | dict[str, Any] | str
    ) -> None:
        with self._db(write=True) as db:
            room_id = self._room(db, room)["room_id"]
            key = self._endpoint(db, endpoint)["address"]
            db.execute("INSERT OR IGNORE INTO subscriptions VALUES (?,?)", (room_id, key))

    def unsubscribe(
        self, room: str | dict[str, str], endpoint: Address | dict[str, Any] | str
    ) -> None:
        with self._db(write=True) as db:
            room_id = self._room(db, room)["room_id"]
            key = self._endpoint(db, endpoint)["address"]
            db.execute("DELETE FROM subscriptions WHERE room_id=? AND address=?", (room_id, key))
            rows = list(
                db.execute(
                    """SELECT d.* FROM deliveries d JOIN messages m ON m.id=d.message_id
                WHERE m.room_id=? AND d.recipient=? AND d.state IN (?,?,?)""",
                    (room_id, key, State.PENDING, State.IN_FLIGHT, State.UNCERTAIN),
                )
            )
            for row in rows:
                self._cancel(db, row, State.UNSUBSCRIBED, "Room subscription ended")

    def _resolve_destination(self, db: sqlite3.Connection, value: Any) -> Address | _Room:
        if (isinstance(value, dict) and set(value) in ({"room"}, {"room_id"})) or isinstance(
            value, _Room
        ):
            return _Room(self._room(db, value)["room_id"])
        return address(json.loads(self._endpoint(db, value)["address"]))

    def prepare(
        self,
        sender: Any,
        to: Any,
        body: str,
        *,
        topic: str | None = None,
        reply_to: str | None = None,
        nonce: str | None = None,
        sent_at: str | None = None,
        attachments: list[Any] | tuple[Any, ...] | None = None,
        preview: bool = False,
    ) -> Envelope:
        refs = normalize_attachment_refs(attachments)
        with self._db() as db:
            origin = self._endpoint(db, sender, "unknown-sender")
            self._require_eligible(origin)
            # An exact session needs no adoption or native wake to measure its framing.
            if preview and isinstance(to, dict) and "session_id" in to:
                target = address(to)
            else:
                target = self._resolve_destination(db, to)
            # Resolve once; subsequent acceptance and retries name this exact destination.
            return Envelope.new(
                self.nexus_id,
                address(json.loads(origin["address"])),
                target,
                body,
                topic=normalize_topic(topic),
                reply_to=reply_to,
                nonce=nonce,
                sent_at=sent_at,
                attachments=refs,
            )

    def _insert(
        self, db: sqlite3.Connection, envelope: Envelope, recipients: list[sqlite3.Row]
    ) -> None:
        accepted = utc_now()
        room_id = envelope.to.room_id if isinstance(envelope.to, _Room) else None
        floor = db.execute("SELECT value FROM metadata WHERE key='message_rowid_floor'").fetchone()
        if floor is not None:
            current_max = db.execute("SELECT coalesce(max(rowid),0) FROM messages").fetchone()[0]
            next_rowid = max(int(floor[0]), current_max) + 1
            db.execute(
                "INSERT INTO messages(rowid,id,envelope,sender,room_id,sent_at,accepted_at,topic) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (
                    next_rowid,
                    envelope.id,
                    envelope.canonical,
                    _key(envelope.sender),
                    room_id,
                    envelope.sent_at,
                    accepted,
                    envelope.topic,
                ),
            )
        else:
            db.execute(
                "INSERT INTO messages VALUES (?,?,?,?,?,?,?)",
                (
                    envelope.id,
                    envelope.canonical,
                    _key(envelope.sender),
                    room_id,
                    envelope.sent_at,
                    accepted,
                    envelope.topic,
                ),
            )
        for endpoint in recipients:
            eligible = self._eligible(endpoint)
            state = State.PENDING if eligible else State.UNMANAGED
            reason = (
                "Awaiting active delivery"
                if eligible
                else "Known unmanaged Codex subscriber; delivery refused"
            )
            if isinstance(address(json.loads(endpoint["address"])), Coordinator) and eligible:
                reason = "Retained for coordinator retrieval and acknowledgment"
            db.execute(
                """INSERT INTO deliveries(message_id,recipient,state,reason,updated_at)
                VALUES (?,?,?,?,?)""",
                (envelope.id, endpoint["address"], state, reason, accepted),
            )

    def accept(
        self,
        envelope: Envelope | dict[str, Any],
        message_id: str | None = None,
        attachments: list[Any] | None = None,
        *,
        size_error: MessageTooLarge | None = None,
    ) -> dict[str, Any]:
        envelope = Envelope.from_dict(envelope) if isinstance(envelope, dict) else envelope
        if not isinstance(envelope, Envelope):
            raise DeliveryError("invalid-envelope", "Expected an immutable envelope")
        if envelope.nexus_id != self.nexus_id:
            raise DeliveryError("foreign-nexus", "Send directly to the selected destination nexus")
        if message_id is not None and message_id != envelope.id:
            raise DeliveryError("id-mismatch", "Supplied ID does not match the canonical envelope")
        if isinstance(envelope.sender, _Nexus):
            raise DeliveryError("invalid-envelope", "Transport bounces are created by the nexus")
        decoded_blobs: list[bytes] | None = None
        if attachments is not None:
            if not isinstance(attachments, list):
                raise DeliveryError("invalid-request", "attachments must be a list")
            if envelope.attachments is None:
                if attachments:
                    raise DeliveryError(
                        "integrity-conflict", "Unexpected attachment bytes for a text-only envelope"
                    )
            else:
                if len(attachments) != len(envelope.attachments):
                    raise DeliveryError(
                        "integrity-conflict",
                        "Attachment count does not match the prepared envelope",
                    )
                decoded_blobs = []
                for ref, item in zip(envelope.attachments, attachments, strict=True):
                    raw = decode_attachment_bytes(item)
                    if len(raw) != ref.size_bytes or sha256(raw).hexdigest() != ref.sha256:
                        raise DeliveryError(
                            "integrity-conflict",
                            "Attachment bytes do not match the envelope digest",
                        )
                    decoded_blobs.append(raw)
        with self._db(write=True) as db:
            previous = db.execute(
                "SELECT envelope FROM messages WHERE id=?", (envelope.id,)
            ).fetchone()
            if previous is not None:
                if previous[0] != envelope.canonical:
                    raise DeliveryError(
                        "integrity-conflict", "One hash identifies different canonical bytes"
                    )
            else:
                # Repeated acceptance of an existing hash survives subsequent limit changes.
                if size_error is not None:
                    raise size_error
                if envelope.attachments is not None and decoded_blobs is None:
                    raise DeliveryError(
                        "invalid-request",
                        "Envelope declares attachments; supply matching attachment bytes on submit",
                    )
                sender = self._endpoint(db, envelope.sender, "unknown-sender")
                self._require_eligible(sender)
                if isinstance(envelope.to, _Room):
                    self._room(db, envelope.to)
                    recipients = list(
                        db.execute(
                            """SELECT e.* FROM endpoints e JOIN subscriptions s
                        ON s.address=e.address WHERE s.room_id=? AND e.address!=?
                        ORDER BY e.address""",
                            (envelope.to.room_id, _key(envelope.sender)),
                        )
                    )
                else:
                    recipient = self._endpoint(db, envelope.to)
                    self._require_eligible(recipient)
                    recipients = [recipient]
                self._insert(db, envelope, recipients)
                if envelope.attachments is not None and decoded_blobs is not None:
                    for pos, (ref, raw) in enumerate(
                        zip(envelope.attachments, decoded_blobs, strict=True)
                    ):
                        db.execute(
                            "INSERT INTO attachments VALUES (?,?,?,?,?,?,?,?)",
                            (
                                f"{envelope.id}-{pos}",
                                envelope.id,
                                pos,
                                ref.media_type,
                                ref.filename,
                                ref.size_bytes,
                                ref.sha256,
                                sqlite3.Binary(raw),
                            ),
                        )
            return self._status(db, envelope.id)

    def _authorize_message_access(
        self, db: sqlite3.Connection, message: sqlite3.Row, requester: Any
    ) -> None:
        key = self._endpoint(db, requester, "unknown-destination")["address"]
        if key == message["sender"]:
            return
        if (
            db.execute(
                "SELECT 1 FROM deliveries WHERE message_id=? AND recipient=?",
                (message["id"], key),
            ).fetchone()
            is not None
        ):
            return
        if (
            message["room_id"] is not None
            and db.execute(
                "SELECT 1 FROM subscriptions WHERE room_id=? AND address=?",
                (message["room_id"], key),
            ).fetchone()
            is not None
        ):
            return
        raise DeliveryError(
            "unknown-destination",
            "Requester is not authorized to access attachments for this message",
        )

    def list_attachments(self, message_id: str, requester: Any) -> dict[str, Any]:
        """Return attachment metadata for one message without loading any BLOB bytes."""
        with self._db() as db:
            message = self._message(db, message_id)
            self._authorize_message_access(db, message, requester)
            has_attachments = (
                db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attachments'"
                ).fetchone()
                is not None
            )
            rows = (
                db.execute(
                    """SELECT attachment_id, position, media_type, filename, size_bytes, sha256
                       FROM attachments WHERE message_id=? ORDER BY position""",
                    (message_id,),
                ).fetchall()
                if has_attachments
                else []
            )
            return {
                "nexus_id": self.nexus_id,
                "message_id": message_id,
                "attachments": [
                    {
                        "attachment_id": row["attachment_id"],
                        "index": row["position"],
                        "media_type": row["media_type"],
                        "filename": row["filename"],
                        "size_bytes": row["size_bytes"],
                        "sha256": row["sha256"],
                    }
                    for row in rows
                ],
            }

    def get_attachment(self, message_id: str, index: int, requester: Any) -> dict[str, Any]:
        """Retrieve exact raw attachment bytes (base64-encoded for wire transport) and media type
        after verifying message access authorization and stored digest integrity."""
        if type(index) is not int or index < 0:
            raise DeliveryError(
                "invalid-request", "Attachment index must be a non-negative integer"
            )
        with self._db() as db:
            message = self._message(db, message_id)
            self._authorize_message_access(db, message, requester)
            has_attachments = (
                db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attachments'"
                ).fetchone()
                is not None
            )
            row = (
                db.execute(
                    """SELECT attachment_id, position, media_type, filename, size_bytes,
                              sha256, data
                       FROM attachments WHERE message_id=? AND position=?""",
                    (message_id, index),
                ).fetchone()
                if has_attachments
                else None
            )
            if row is None:
                raise DeliveryError("not-found", "Unknown attachment index")
            raw = bytes(row["data"])
            if len(raw) != row["size_bytes"] or sha256(raw).hexdigest() != row["sha256"]:
                raise DeliveryError("integrity-conflict", "Stored attachment failed digest check")
            return {
                "nexus_id": self.nexus_id,
                "message_id": message_id,
                "attachment_id": row["attachment_id"],
                "index": row["position"],
                "media_type": row["media_type"],
                "filename": row["filename"],
                "size_bytes": row["size_bytes"],
                "sha256": row["sha256"],
                "content_base64": base64.b64encode(raw).decode("ascii"),
            }

    @staticmethod
    def _message(db: sqlite3.Connection, message_id: str) -> sqlite3.Row:
        row = db.execute("SELECT * FROM messages WHERE id=?", (message_id,)).fetchone()
        if row is None:
            raise DeliveryError("not-found", "Unknown message ID")
        return row

    def reply(self, original_id: str, sender: Any, body: str) -> Envelope:
        with self._db() as db:
            original = Envelope.from_dict(json.loads(self._message(db, original_id)["envelope"]))
        if isinstance(original.sender, _Nexus):
            raise DeliveryError("invalid-state", "A transport bounce has no worker reply inbox")
        return self.prepare(
            sender, original.sender, body, topic=original.topic, reply_to=original_id
        )

    def _status(self, db: sqlite3.Connection, message_id: str) -> dict[str, Any]:
        message = self._message(db, message_id)
        by_recipient: dict[str, list[Any]] = {}
        for recipient, observation in db.execute(
            "SELECT recipient, observation FROM evidence WHERE message_id=? ORDER BY sequence",
            (message_id,),
        ):
            by_recipient.setdefault(recipient, []).append(json.loads(observation))
        copies = [
            {
                "recipient": json.loads(row["recipient"]),
                "state": row["state"],
                "reason": row["reason"],
                "attempt": row["attempt"],
                "transmitting": bool(row["transmitting"]),
                "cancellation_requested": row["cancel_reason"] is not None,
                "cancellation_disposition": row["cancel_reason"],
                "updated_at": row["updated_at"],
                "bounce_id": row["bounce_id"],
                "evidence": by_recipient.get(row["recipient"], []),
            }
            for row in db.execute(
                "SELECT * FROM deliveries WHERE message_id=? ORDER BY recipient", (message_id,)
            )
        ]
        return {
            "message_id": message_id,
            "nexus_id": self.nexus_id,
            "envelope": json.loads(message["envelope"]),
            "accepted_at": message["accepted_at"],
            "age_seconds": max(
                0.0, (datetime.now(UTC) - timestamp(message["accepted_at"])).total_seconds()
            ),
            "deliveries": copies,
        }

    def status(self, message_id: str, *, for_delivery: bool = False) -> dict[str, Any]:
        with self._db() as db:
            result = self._status(db, message_id)
            if for_delivery:
                result["expired"] = result["accepted_at"] < self._delivery_cutoff(db)
            return result

    def acceptance_receipts(self, ids: list[str]) -> dict[str, Any]:
        """Read only retained, content-verified acceptance evidence, never delivery state."""
        if not isinstance(ids, list) or not 1 <= len(ids) <= 500:
            raise DeliveryError("invalid-request", "Expected 1 to 500 message IDs")
        placeholders = ",".join("?" for _ in ids)
        with self._db() as db:
            rows = db.execute(
                f"SELECT id, envelope, accepted_at FROM messages WHERE id IN ({placeholders})",
                [message_hash(mid) for mid in ids],
            )
            receipts = {
                mid: accepted
                for mid, encoded, accepted in rows
                if matches_envelope(encoded, self.nexus_id, mid)
            }
        return {"nexus_id": self.nexus_id, "receipts": receipts}

    def notification_boundary(self) -> int:
        """Committed acceptance boundary for a new future-only subscription."""
        with self._db() as db:
            current_max = db.execute("SELECT coalesce(max(rowid),0) FROM messages").fetchone()[0]
            stored = db.execute(
                "SELECT value FROM metadata WHERE key='message_rowid_floor'"
            ).fetchone()
            return max(current_max, int(stored[0]) if stored is not None else 0)

    def notification_page(
        self, recipient: Coordinator, after: int, *, limit: int = 50
    ) -> list[dict]:
        """Accepted non-self coordinator copies, independent of inbox ACK state."""
        if not isinstance(recipient, Coordinator) or type(after) is not int or after < 0:
            raise DeliveryError(
                "invalid-request", "Expected exact coordinator and acceptance boundary"
            )
        if type(limit) is not int or not 1 <= limit <= 100:
            raise DeliveryError("invalid-request", "Notification page limit is 1..100")
        with self._db() as db:
            endpoint = self._endpoint(db, recipient)
            self._require_eligible(endpoint)
            return [
                {
                    "sequence": row["sequence"],
                    "message_id": row["id"],
                    "envelope": json.loads(row["envelope"])
                    if row["envelope"] is not None
                    else None,
                    "topic": row["topic"],
                    "accepted_at": row["accepted_at"],
                }
                for row in db.execute(
                    "SELECT m.rowid AS sequence,m.id,"
                    "CASE WHEN length(CAST(m.envelope AS BLOB))<=32768 THEN m.envelope END "
                    "AS envelope,substr(m.topic,1,1025) AS topic,m.accepted_at FROM messages m "
                    "CROSS JOIN deliveries d ON d.message_id=m.id AND d.recipient=? "
                    "WHERE m.rowid>? AND m.sender<>? AND d.cancel_reason IS NULL "
                    "AND m.accepted_at>=? ORDER BY m.rowid LIMIT ?",
                    (
                        endpoint["address"],
                        after,
                        endpoint["address"],
                        self._delivery_cutoff(db),
                        limit,
                    ),
                )
            ]

    def pending_unacked_for_reminder(
        self, recipient: Coordinator, *, topic_prefix: str | None = None, limit: int = 50
    ) -> list[dict]:
        """Oldest still-unacknowledged coordinator inbox copies for bounded reminder wakes."""
        if not isinstance(recipient, Coordinator):
            raise DeliveryError("invalid-request", "Expected exact coordinator")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise DeliveryError("invalid-request", "Reminder page limit is 1..100")
        with self._db() as db:
            endpoint = self._endpoint(db, recipient)
            self._require_eligible(endpoint)
            rows = []
            for row in db.execute(
                "SELECT m.rowid AS sequence,m.id,"
                "CASE WHEN length(CAST(m.envelope AS BLOB))<=32768 THEN m.envelope END "
                "AS envelope,substr(m.topic,1,1025) AS topic,m.accepted_at FROM messages m "
                "CROSS JOIN deliveries d ON d.message_id=m.id AND d.recipient=? "
                "WHERE d.state=? AND m.sender<>? AND d.cancel_reason IS NULL "
                "AND m.accepted_at>=? ORDER BY m.rowid LIMIT ?",
                (
                    endpoint["address"],
                    State.PENDING,
                    endpoint["address"],
                    self._delivery_cutoff(db),
                    limit,
                ),
            ):
                t = row["topic"] or ""
                if topic_prefix and t != topic_prefix and not t.startswith(topic_prefix + "/"):
                    continue
                rows.append(
                    {
                        "sequence": row["sequence"],
                        "message_id": row["id"],
                        "envelope": json.loads(row["envelope"])
                        if row["envelope"] is not None
                        else None,
                        "topic": row["topic"],
                        "accepted_at": row["accepted_at"],
                    }
                )
            return rows

    def note_pending(self, recipient: Any, detail: str) -> None:
        """Persist changed readiness reasons without minting attempts or duplicate evidence."""
        canonical(detail)
        with self._db(write=True) as db:
            key = self._endpoint(db, recipient)["address"]
            db.execute(
                "UPDATE deliveries SET reason=?,updated_at=? WHERE recipient=? AND state=? "
                "AND cancel_reason IS NULL AND reason IS NOT ? AND reason NOT LIKE ?",
                (detail, utc_now(), key, State.PENDING, detail, TRANSPORT_LIMIT_REASON + "%"),
            )

    def reserve(self, recipient: Any, *, max_bytes: int | None = None) -> dict[str, Any] | None:
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
            raise DeliveryError("invalid-request", "Reservation budget must be nonnegative")
        with self._db(write=True) as db:
            endpoint = self._endpoint(db, recipient)
            key = endpoint["address"]
            if isinstance(address(json.loads(key)), Coordinator) or not self._eligible(endpoint):
                return None
            if db.execute(
                "SELECT 1 FROM deliveries WHERE recipient=? AND state=?", (key, State.IN_FLIGHT)
            ).fetchone():
                return None
            cutoff = self._delivery_cutoff(db)
            if max_bytes is not None:
                selected = []
                oversized = []
                used = 2
                cursor = db.execute(
                    """SELECT m.id,
                    length(CAST(m.envelope AS BLOB)) AS env_bytes,
                    CASE WHEN length(CAST(m.envelope AS BLOB)) + length(m.id) + 31 <= ?
                         THEN m.envelope END AS envelope
                    FROM messages m JOIN deliveries d ON d.message_id=m.id
                    WHERE d.recipient=? AND d.state=? AND d.cancel_reason IS NULL
                    AND m.accepted_at>=? ORDER BY m.sent_at,m.id""",
                    (max_bytes, key, State.PENDING, cutoff),
                )
                for row in cursor:
                    # canonical({"envelope":<canonical>,"message_id":"<id>"}) adds 29 bytes.
                    size = row["env_bytes"] + len(row["id"]) + 29
                    if size + 2 > max_bytes:
                        oversized.append((row["id"], size + 2))
                        continue
                    if used + size + bool(selected) > max_bytes:
                        break
                    selected.append(row)
                    used += size + (len(selected) > 1)
                cursor.close()
                for message_id, actual in oversized:
                    reason = (
                        f"{TRANSPORT_LIMIT_REASON} ({actual} UTF-8 bytes in the message array, "
                        f"limit {max_bytes}). Pending intact. Check delivery_status and withdraw "
                        "before replacing with shorter text or an attachment."
                    )
                    db.execute(
                        "UPDATE deliveries SET reason=?,updated_at=? "
                        "WHERE message_id=? AND recipient=? AND reason<>?",
                        (
                            reason,
                            utc_now(),
                            message_id,
                            key,
                            reason,
                        ),
                    )
                rows = selected
            else:
                rows = list(
                    db.execute(
                        """SELECT m.id,m.envelope FROM messages m JOIN deliveries d
                        ON d.message_id=m.id WHERE d.recipient=? AND d.state=?
                        AND d.cancel_reason IS NULL AND m.accepted_at>=?
                        ORDER BY m.sent_at,m.id""",
                        (key, State.PENDING, cutoff),
                    )
                )
            if not rows:
                return None
            attempt = str(uuid4())
            for row in rows:
                db.execute(
                    "UPDATE deliveries SET "
                    "state=?,attempt=?,transmitting=0,reason=?,updated_at=? WHERE message_id=? "
                    "AND recipient=?",
                    (
                        State.IN_FLIGHT,
                        attempt,
                        "Reserved; transmission has not begun",
                        utc_now(),
                        row["id"],
                        key,
                    ),
                )
            return {
                "attempt": attempt,
                "recipient": json.loads(key),
                "route": json.loads(endpoint["route"]),
                "messages": [
                    {"message_id": row["id"], "envelope": json.loads(row["envelope"])}
                    for row in rows
                ],
            }

    def begin_transmission(self, attempt: str) -> list[dict[str, Any]]:
        with self._db(write=True) as db:
            rows = list(
                db.execute(
                    """SELECT d.*,m.envelope,m.sent_at,m.accepted_at
                       FROM deliveries d JOIN messages m ON m.id=d.message_id
                       WHERE d.attempt=? ORDER BY m.sent_at,m.id""",
                    (attempt,),
                )
            )
            if not rows:
                raise DeliveryError("stale-attempt", "Unknown delivery attempt")
            cutoff = self._delivery_cutoff(db)
            active = []
            for row in rows:
                if row["state"] != State.IN_FLIGHT or row["cancel_reason"] is not None:
                    continue
                if row["transmitting"]:
                    raise DeliveryError(
                        "invalid-state", "An attempt cannot begin transmission twice"
                    )
                if row["accepted_at"] < cutoff:
                    # Release just this reservation. A transmitting sibling keeps its fence.
                    db.execute(
                        "UPDATE deliveries SET state=?,attempt=NULL,reason=?,updated_at=? "
                        "WHERE message_id=? AND recipient=?",
                        (
                            State.PENDING,
                            "Expired before transmission",
                            utc_now(),
                            row["message_id"],
                            row["recipient"],
                        ),
                    )
                    continue
                db.execute(
                    "UPDATE deliveries SET transmitting=1,reason=?,updated_at=? WHERE "
                    "message_id=? AND recipient=?",
                    (
                        "Transmission begun; outcome not yet confirmed",
                        utc_now(),
                        row["message_id"],
                        row["recipient"],
                    ),
                )
                active.append(
                    {"message_id": row["message_id"], "envelope": json.loads(row["envelope"])}
                )
            return active

    def _bounce(
        self, db: sqlite3.Connection, original: sqlite3.Row, copy: sqlite3.Row, reason: str
    ) -> str:
        envelope = Envelope.from_dict(json.loads(original["envelope"]))
        sender = self._endpoint(db, envelope.sender)
        failed = address(json.loads(copy["recipient"]))
        bounce = Envelope.new(
            self.nexus_id,
            _Nexus(self.nexus_id),
            envelope.sender,
            f"Delivery of {original['id']} to {_key(failed)} failed: {reason}",
            reply_to=original["id"],
            bounce=_Bounce(original["id"], failed, reason),
        )
        self._insert(db, bounce, [sender])
        if not self._eligible(sender):
            db.execute(
                "UPDATE deliveries SET state=?,reason=? WHERE message_id=?",
                (State.DEAD_LETTER, "Bounce cannot reach its unmanaged return endpoint", bounce.id),
            )
        return bounce.id

    def report(
        self, message_id: str, recipient: Any, attempt: str, result: str, evidence: dict[str, Any]
    ) -> dict[str, Any]:
        if result not in {"pending", "uncertain", "delivered", "nonexistent", "not_delivered"}:
            raise DeliveryError("invalid-state", "Unknown transport outcome")
        key = _key(address(recipient))
        if (
            not isinstance(evidence, dict)
            or evidence.get("message_id") != message_id
            or evidence.get("recipient") != json.loads(key)
            or not isinstance(evidence.get("source"), str)
            or not evidence["source"]
        ):
            raise DeliveryError(
                "uncorrelated-evidence", "Evidence must identify this message and exact recipient"
            )
        canonical(evidence)
        with self._db(write=True) as db:
            original = self._message(db, message_id)
            row = db.execute(
                "SELECT * FROM deliveries WHERE message_id=? AND recipient=?", (message_id, key)
            ).fetchone()
            if row is None or row["attempt"] != attempt:
                raise DeliveryError("stale-attempt", "Evidence does not match the reserved attempt")
            observation = {**evidence, "outcome": result, "attempt": attempt}
            previous = db.execute(
                "SELECT 1 FROM evidence WHERE message_id=? AND recipient=? AND observation=?",
                (message_id, key, canonical(observation)),
            ).fetchone()
            if previous is not None:
                return self._status(db, message_id)
            if row["state"] == State.DELIVERED:
                # A worker acknowledgment may precede the dispatcher's own report.
                # Correlated late observations cannot reverse positive delivery evidence.
                self._observe(db, message_id, key, observation)
            elif row["state"] not in {State.IN_FLIGHT, State.UNCERTAIN}:
                raise DeliveryError(
                    "invalid-state", "That copy already has a terminal or deferred disposition"
                )
            if row["state"] != State.DELIVERED:
                if (
                    result in {"delivered", "uncertain", "not_delivered"}
                    and not row["transmitting"]
                ):
                    raise DeliveryError(
                        "uncorrelated-evidence", "No transmission began for this attempt"
                    )
                reason = str(evidence.get("detail") or result)
                bounce_id = None
                if result in {"pending", "nonexistent"} and row["cancel_reason"] is not None:
                    state = row["cancel_reason"]
                elif result == "nonexistent":
                    is_bounce = json.loads(original["envelope"]).get("bounce") is not None
                    state = State.DEAD_LETTER if is_bounce else State.BOUNCED
                    if not is_bounce:
                        bounce_id = self._bounce(db, original, row, reason)
                elif result == "pending":
                    state = row["cancel_reason"] or State.PENDING
                else:
                    state = result
                db.execute(
                    "UPDATE deliveries SET state=?,reason=?,bounce_id=?,transmitting=?, "
                    "updated_at=? WHERE "
                    "message_id=? AND recipient=?",
                    (
                        state,
                        reason,
                        bounce_id,
                        0 if state in {State.PENDING, State.NOT_DELIVERED} else row["transmitting"],
                        utc_now(),
                        message_id,
                        key,
                    ),
                )
                skip_duplicate_pending = False
                if result == "pending":
                    latest = db.execute(
                        "SELECT observation FROM evidence WHERE message_id=? AND recipient=? "
                        "ORDER BY sequence DESC LIMIT 1",
                        (message_id, key),
                    ).fetchone()
                    if latest is not None:
                        prev_obs = json.loads(latest["observation"])
                        if {k: v for k, v in prev_obs.items() if k != "attempt"} == {
                            k: v for k, v in observation.items() if k != "attempt"
                        }:
                            skip_duplicate_pending = True
                if not skip_duplicate_pending:
                    self._observe(db, message_id, key, observation)
            return self._status(db, message_id)

    def recover(self, *, active_recipients: tuple[Thread, ...] = ()) -> list[dict[str, str]]:
        recovered = []
        active = {_key(thread) for thread in active_recipients}
        with self._db(write=True) as db:
            for row in list(
                db.execute("SELECT * FROM deliveries WHERE state=?", (State.IN_FLIGHT,))
            ):
                if row["recipient"] in active:
                    continue
                if row["transmitting"]:
                    state = State.UNCERTAIN
                    reason = (
                        "Server stopped after transmission began; reconcile exact native evidence"
                    )
                else:
                    state = row["cancel_reason"] or State.PENDING
                    reason = "Recovered reservation before transmission; safe to retry"
                db.execute(
                    "UPDATE deliveries SET state=?,reason=?,updated_at=? WHERE message_id=? "
                    "AND recipient=?",
                    (state, reason, utc_now(), row["message_id"], row["recipient"]),
                )
                self._observe(
                    db,
                    row["message_id"],
                    row["recipient"],
                    {
                        "source": "startup-recovery",
                        "state": state,
                        "transmission_begun": bool(row["transmitting"]),
                    },
                )
                recovered.append({"message_id": row["message_id"], "state": state})
        return recovered

    def unresolved(self, recipient: Any) -> list[dict[str, Any]]:
        """Exact attempts available for mechanical native-evidence reconciliation."""
        with self._db() as db:
            endpoint = self._endpoint(db, recipient)
            return [
                {
                    "message_id": row["message_id"],
                    "attempt": row["attempt"],
                    "envelope": json.loads(row["envelope"]),
                    "cancellation_requested": row["cancel_reason"] is not None,
                }
                for row in db.execute(
                    """SELECT d.*,m.envelope FROM deliveries d JOIN messages m
                        ON m.id=d.message_id WHERE d.recipient=? AND d.state=?
                        ORDER BY m.sent_at,m.id""",
                    (endpoint["address"], State.UNCERTAIN),
                )
            ]

    def withdraw(self, message_id: str) -> dict[str, Any]:
        with self._db(write=True) as db:
            self._message(db, message_id)
            for row in list(
                db.execute("SELECT * FROM deliveries WHERE message_id=?", (message_id,))
            ):
                self._cancel(db, row, State.WITHDRAWN, "Withdrawal requested by message ID")
            return self._status(db, message_id)

    @staticmethod
    def _limit(limit: int) -> int:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
            raise DeliveryError("invalid-state", "Read limit must be between 1 and 1000")
        return limit

    def inbox(self, endpoint: Any, limit: int = 100) -> list[dict[str, Any]]:
        with self._db() as db:
            key = self._endpoint(db, endpoint)["address"]
            return [
                {"message_id": row["id"], "envelope": json.loads(row["envelope"])}
                for row in db.execute(
                    """SELECT m.* FROM messages m JOIN deliveries d ON d.message_id=m.id
                        WHERE d.recipient=? AND d.state=? AND d.cancel_reason IS NULL
                        AND m.accepted_at>=? ORDER BY m.sent_at,m.id LIMIT ?""",
                    (key, State.PENDING, self._delivery_cutoff(db), self._limit(limit)),
                )
            ]

    def acknowledge(self, message_id: str, endpoint: Any) -> dict[str, Any]:
        with self._db(write=True) as db:
            key = self._endpoint(db, endpoint)["address"]
            self._message(db, message_id)
            row = db.execute(
                "SELECT * FROM deliveries WHERE message_id=? AND recipient=?", (message_id, key)
            ).fetchone()
            if row is None:
                raise DeliveryError(
                    "unknown-destination", "This endpoint has no copy of that message"
                )
            if row["state"] not in {
                State.PENDING,
                State.IN_FLIGHT,
                State.UNCERTAIN,
                State.DELIVERED,
            }:
                raise DeliveryError(
                    "invalid-state", "A cancelled or refused copy cannot be acknowledged"
                )
            if row["state"] != State.DELIVERED:
                db.execute(
                    "UPDATE deliveries SET state=?,reason=?,updated_at=? WHERE message_id=? "
                    "AND recipient=?",
                    (
                        State.DELIVERED,
                        "Exact recipient acknowledged this message",
                        utc_now(),
                        message_id,
                        key,
                    ),
                )
                self._observe(
                    db,
                    message_id,
                    key,
                    {
                        "source": "recipient-acknowledgment",
                        "message_id": message_id,
                        "recipient": json.loads(key),
                    },
                )
            return self._status(db, message_id)

    def history(
        self,
        to: Any,
        *,
        topic: str | None = None,
        prefix: bool = False,
        after: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        normalized = normalize_topic(topic)
        limit = self._limit(limit)
        with self._db() as db:
            target = self._resolve_destination(db, to)
            if isinstance(target, _Room):
                query = "SELECT m.* FROM messages m"
                conditions = ["m.room_id=?"]
                parameters: list[Any] = [target.room_id]
            else:
                query = "SELECT m.* FROM messages m JOIN deliveries d ON d.message_id=m.id"
                conditions = ["d.recipient=?"]
                parameters = [_key(target)]
            if after is not None:
                previous = self._message(db, after)
                conditions.append("(m.sent_at,m.id)>(?,?)")
                parameters.extend([previous["sent_at"], after])
            if normalized is not None:
                if prefix:
                    conditions.append("(m.topic=? OR substr(m.topic,1,length(?)+1)=?||'/')")
                    parameters.extend([normalized, normalized, normalized])
                else:
                    conditions.append("m.topic=?")
                    parameters.append(normalized)
            query += " WHERE " + " AND ".join(conditions) + " ORDER BY m.sent_at,m.id LIMIT ?"
            return [
                {"message_id": row["id"], "envelope": json.loads(row["envelope"])}
                for row in db.execute(query, [*parameters, limit])
            ]

    def topics(self, room: str | dict[str, str]) -> list[str]:
        with self._db() as db:
            room_id = self._room(db, room)["room_id"]
            return [
                row[0]
                for row in db.execute(
                    "SELECT DISTINCT topic FROM messages WHERE room_id=? AND topic IS NOT NULL "
                    "ORDER BY topic",
                    (room_id,),
                )
            ]

    @staticmethod
    def _delete_message_ids(db: sqlite3.Connection, message_ids: list[str]) -> tuple[int, int, int]:
        if not message_ids:
            return 0, 0, 0
        current_max = db.execute("SELECT coalesce(max(rowid),0) FROM messages").fetchone()[0]
        stored = db.execute("SELECT value FROM metadata WHERE key='message_rowid_floor'").fetchone()
        floor = max(current_max, int(stored[0]) if stored is not None else 0)
        db.execute(
            "INSERT OR REPLACE INTO metadata VALUES ('message_rowid_floor', ?)",
            (str(floor),),
        )
        has_attachments = (
            db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attachments'"
            ).fetchone()
            is not None
        )
        deleted_deliveries = 0
        deleted_evidence = 0
        deleted_attachments = 0
        for start in range(0, len(message_ids), 500):
            chunk = message_ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            deleted_evidence += db.execute(
                f"DELETE FROM evidence WHERE message_id IN ({placeholders})", chunk
            ).rowcount
            if has_attachments:
                deleted_attachments += db.execute(
                    f"DELETE FROM attachments WHERE message_id IN ({placeholders})", chunk
                ).rowcount
            deleted_deliveries += db.execute(
                f"DELETE FROM deliveries WHERE message_id IN ({placeholders})", chunk
            ).rowcount
            db.execute(f"DELETE FROM messages WHERE id IN ({placeholders})", chunk)
        return deleted_deliveries, deleted_evidence, deleted_attachments

    def purge_messages(
        self, *, before: str | None = None, max_bytes: int | None = None
    ) -> dict[str, Any]:
        """Permanently delete messages (with deliveries, evidence, and attachments): first any
        accepted strictly before `before`, then oldest remaining messages until on-disk occupancy
        is at or below `max_bytes`. Never interrupt active transmissions. Space pressure
        alone cannot remove a message with any unsettled recipient."""
        if before is None and max_bytes is None:
            raise DeliveryError("invalid-request", "Specify before, max_bytes, or both")
        cutoff = cutoff_timestamp(before) if before is not None else None
        limit = retention_bytes_value(max_bytes)
        deleted_messages = 0
        deleted_deliveries = 0
        deleted_evidence = 0
        deleted_attachments = 0
        skipped_in_flight = 0
        unsettled = False
        reclaimed = False
        reclamation_busy = False

        if cutoff is not None:
            with self._db(write=True) as db:
                rows = list(
                    db.execute(
                        """SELECT m.id,
                                  EXISTS(
                                      SELECT 1 FROM deliveries d
                                      WHERE d.message_id=m.id AND d.state=?
                                  ) AS in_flight
                           FROM messages m
                           WHERE m.accepted_at < ?""",
                        (State.IN_FLIGHT, cutoff),
                    )
                )
                deletable = [row["id"] for row in rows if not row["in_flight"]]
                skipped_in_flight = len(rows) - len(deletable)
                if deletable:
                    d_count, e_count, a_count = self._delete_message_ids(db, deletable)
                    deleted_messages += len(deletable)
                    deleted_deliveries += d_count
                    deleted_evidence += e_count
                    deleted_attachments += a_count
            if deleted_messages:
                if not self._reclaim():
                    reclamation_busy = True
                reclaimed = True

        if limit is not None:
            total_bytes = sum(self._file_sizes())
            if total_bytes > limit and not reclaimed:
                if not self._reclaim():
                    reclamation_busy = True
                reclaimed = True
                total_bytes = sum(self._file_sizes())
            while total_bytes > limit and not reclamation_busy:
                excess = total_bytes - limit
                target_bytes = max(1, (excess * 3) // 4)
                with self._db(write=True) as db:
                    has_attachments = (
                        db.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='attachments'"
                        ).fetchone()
                        is not None
                    )
                    att_expr = (
                        """+ coalesce(
                               (SELECT sum(a.size_bytes + 128)
                                FROM attachments a WHERE a.message_id=m.id),
                               0
                           )"""
                        if has_attachments
                        else ""
                    )
                    batch: list[str] = []
                    estimated = 0
                    cursor = db.execute(
                        f"""SELECT m.id,
                                  length(CAST(m.envelope AS BLOB)) + 128
                                  + coalesce(
                                      (SELECT sum(length(CAST(d.reason AS BLOB)) + 128)
                                       FROM deliveries d WHERE d.message_id=m.id),
                                      0
                                  )
                                  + coalesce(
                                      (SELECT sum(length(CAST(e.observation AS BLOB)) + 64)
                                       FROM evidence e WHERE e.message_id=m.id),
                                      0
                                  )
                                  {att_expr} AS approx_bytes
                           FROM messages m
                           WHERE NOT EXISTS(
                               SELECT 1 FROM deliveries d
                               WHERE d.message_id=m.id AND d.state IN (?,?,?)
                           )
                           ORDER BY m.accepted_at, m.id""",
                        (State.PENDING, State.IN_FLIGHT, State.UNCERTAIN),
                    )
                    for row in cursor:
                        batch.append(row["id"])
                        estimated += row["approx_bytes"]
                        if estimated >= target_bytes or len(batch) >= SPACE_PURGE_BATCH_LIMIT:
                            break
                    cursor.close()
                    if not batch:
                        remaining_in_flight = db.execute(
                            "SELECT count(DISTINCT message_id) FROM deliveries WHERE state=?",
                            (State.IN_FLIGHT,),
                        ).fetchone()[0]
                        skipped_in_flight = max(skipped_in_flight, remaining_in_flight)
                        unsettled = (
                            db.execute(
                                "SELECT 1 FROM deliveries WHERE state IN (?,?) LIMIT 1",
                                (State.PENDING, State.UNCERTAIN),
                            ).fetchone()
                            is not None
                        )
                        break
                    d_count, e_count, a_count = self._delete_message_ids(db, batch)
                    deleted_messages += len(batch)
                    deleted_deliveries += d_count
                    deleted_evidence += e_count
                    deleted_attachments += a_count
                if not self._reclaim():
                    reclamation_busy = True
                    break
                total_bytes = sum(self._file_sizes())

        total_bytes = sum(self._file_sizes())
        if limit is None:
            target_reached = None
            unreached_reason = None
        elif total_bytes <= limit:
            target_reached = True
            unreached_reason = None
        else:
            target_reached = False
            if reclamation_busy:
                unreached_reason = "reclamation-busy"
            elif unsettled:
                unreached_reason = "unsettled-messages-and-non-message-storage-exceed-limit"
            elif skipped_in_flight > 0:
                unreached_reason = "in-flight-messages-and-non-message-storage-exceed-limit"
            else:
                unreached_reason = "non-message-storage-exceeds-limit"
        return {
            "nexus_id": self.nexus_id,
            "before": cutoff,
            "max_bytes": limit,
            "deleted_messages": deleted_messages,
            "deleted_deliveries": deleted_deliveries,
            "deleted_evidence": deleted_evidence,
            "deleted_attachments": deleted_attachments,
            "skipped_in_flight": skipped_in_flight,
            "total_bytes": total_bytes,
            "target_reached": target_reached,
            "unreached_reason": unreached_reason,
        }
