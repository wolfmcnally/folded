"""Transactional nexus-owned acceptance, recipient copies, and delivery evidence."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from folded.model import (
    Address,
    Coordinator,
    DeliveryError,
    Envelope,
    State,
    Thread,
    _Bounce,
    _Nexus,
    _Room,
    address,
    canonical,
    identifier,
    name,
    timestamp,
    utc_now,
)
from folded.model import (
    topic as normalize_topic,
)

APPLICATION_ID = 0x464F4C32
TRANSPORT_LIMIT_REASON = (
    "Envelope exceeds native transport byte limit; pending until withdrawn or supported"
)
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
    "CREATE INDEX delivery_ready ON deliveries(recipient,state)",
    "CREATE INDEX delivery_attempt ON deliveries(attempt) WHERE attempt IS NOT NULL",
    "CREATE INDEX evidence_copy ON evidence(message_id,recipient,sequence)",
    "CREATE INDEX message_room_order ON messages(room_id,sent_at,id) WHERE room_id IS NOT NULL",
    "CREATE INDEX message_room_topic ON messages(room_id,topic) "
    "WHERE room_id IS NOT NULL AND topic IS NOT NULL",
    "CREATE INDEX message_sender ON messages(sender)",
)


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
                    (("nexus_id", nexus_id), ("name", normalized)),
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
            return dict(db.execute("SELECT key,value FROM metadata"))

    def rename_nexus(self, display_name: str) -> dict[str, str]:
        with self._db(write=True) as db:
            db.execute("UPDATE metadata SET value=? WHERE key='name'", (name(display_name),))
            return dict(db.execute("SELECT key,value FROM metadata"))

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
    ) -> Envelope:
        with self._db() as db:
            origin = self._endpoint(db, sender, "unknown-sender")
            self._require_eligible(origin)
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
            )

    def _insert(
        self, db: sqlite3.Connection, envelope: Envelope, recipients: list[sqlite3.Row]
    ) -> None:
        accepted = utc_now()
        room_id = envelope.to.room_id if isinstance(envelope.to, _Room) else None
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
        self, envelope: Envelope | dict[str, Any], message_id: str | None = None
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
            return self._status(db, envelope.id)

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

    def status(self, message_id: str) -> dict[str, Any]:
        with self._db() as db:
            return self._status(db, message_id)

    def notification_boundary(self) -> int:
        """Committed acceptance boundary for a new future-only subscription."""
        with self._db() as db:
            return db.execute("SELECT coalesce(max(rowid),0) FROM messages").fetchone()[0]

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
                    "ORDER BY m.rowid LIMIT ?",
                    (endpoint["address"], after, endpoint["address"], limit),
                )
            ]

    def note_pending(self, recipient: Any, detail: str) -> None:
        """Persist changed readiness reasons without minting attempts or duplicate evidence."""
        canonical(detail)
        with self._db(write=True) as db:
            key = self._endpoint(db, recipient)["address"]
            db.execute(
                "UPDATE deliveries SET reason=?,updated_at=? WHERE recipient=? AND state=? "
                "AND cancel_reason IS NULL AND reason IS NOT ? AND reason<>?",
                (detail, utc_now(), key, State.PENDING, detail, TRANSPORT_LIMIT_REASON),
            )

    def reserve(self, recipient: Any, *, max_bytes: int | None = None) -> dict[str, Any] | None:
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 1024):
            raise DeliveryError("invalid-request", "Reservation budget must be at least 1024 bytes")
        with self._db(write=True) as db:
            endpoint = self._endpoint(db, recipient)
            key = endpoint["address"]
            if isinstance(address(json.loads(key)), Coordinator) or not self._eligible(endpoint):
                return None
            if db.execute(
                "SELECT 1 FROM deliveries WHERE recipient=? AND state=?", (key, State.IN_FLIGHT)
            ).fetchone():
                return None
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
                    ORDER BY m.sent_at,m.id""",
                    (max_bytes, key, State.PENDING),
                )
                for row in cursor:
                    # canonical({"envelope":<canonical>,"message_id":"<id>"}) adds 29 bytes.
                    size = row["env_bytes"] + len(row["id"]) + 29
                    if size + 2 > max_bytes:
                        oversized.append(row["id"])
                        continue
                    if used + size + bool(selected) > max_bytes:
                        break
                    selected.append(row)
                    used += size + (len(selected) > 1)
                cursor.close()
                for message_id in oversized:
                    db.execute(
                        "UPDATE deliveries SET reason=?,updated_at=? "
                        "WHERE message_id=? AND recipient=? AND reason<>?",
                        (
                            TRANSPORT_LIMIT_REASON,
                            utc_now(),
                            message_id,
                            key,
                            TRANSPORT_LIMIT_REASON,
                        ),
                    )
                rows = selected
            else:
                rows = list(
                    db.execute(
                        """SELECT m.id,m.envelope FROM messages m JOIN deliveries d
                        ON d.message_id=m.id WHERE d.recipient=? AND d.state=?
                        AND d.cancel_reason IS NULL ORDER BY m.sent_at,m.id""",
                        (key, State.PENDING),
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
                    """SELECT d.*,m.envelope,m.sent_at FROM deliveries d JOIN messages m
                ON m.id=d.message_id WHERE d.attempt=? ORDER BY m.sent_at,m.id""",
                    (attempt,),
                )
            )
            if not rows:
                raise DeliveryError("stale-attempt", "Unknown delivery attempt")
            active = []
            for row in rows:
                if row["state"] != State.IN_FLIGHT or row["cancel_reason"] is not None:
                    continue
                if row["transmitting"]:
                    raise DeliveryError(
                        "invalid-state", "An attempt cannot begin transmission twice"
                    )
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
                self._observe(
                    db, message_id, key, {**evidence, "outcome": result, "attempt": attempt}
                )
            return self._status(db, message_id)

    def recover(self) -> list[dict[str, str]]:
        recovered = []
        with self._db(write=True) as db:
            for row in list(
                db.execute("SELECT * FROM deliveries WHERE state=?", (State.IN_FLIGHT,))
            ):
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
                        ORDER BY m.sent_at,m.id LIMIT ?""",
                    (key, State.PENDING, self._limit(limit)),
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
