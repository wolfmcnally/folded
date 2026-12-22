"""Explicit machine state, nexus selection and durable native-attempt fencing."""

from __future__ import annotations

import fcntl
import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from folded.model import DeliveryError, canonical, identifier, utc_now
from folded.store import Store

MACHINE_APPLICATION_ID = 0x464D4332
DEFAULT_PORT = 47437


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
                db.execute(f"PRAGMA application_id={MACHINE_APPLICATION_ID}")
                db.executemany(
                    "INSERT INTO metadata VALUES (?,?)",
                    [
                        ("machine_id", machine_id),
                        ("server_url", f"http://127.0.0.1:{DEFAULT_PORT}"),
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
            return dict(db.execute("SELECT key,value FROM metadata"))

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
        with self.db(write=True) as db:
            old = db.execute("SELECT envelope FROM outbox WHERE id=?", (message_id,)).fetchone()
            if old and old[0] != encoded:
                raise DeliveryError("integrity-conflict", "An outbox hash cannot change bytes")
            db.execute(
                "INSERT OR IGNORE INTO outbox VALUES (?,?,?)", (message_id, nexus_id, encoded)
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
            db.execute(
                "UPDATE attempts SET result=?,updated_at=? WHERE key=? AND phase='sending'",
                (encoded, utc_now(), key),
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
