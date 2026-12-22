"""Persisted delivery contracts, including races that can otherwise duplicate input."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pytest

from folded.model import Coordinator, DeliveryError, Envelope, Thread
from folded.store import Store


def native(
    machine: str | None = None, session: str | None = None, harness: str = "claude"
) -> Thread:
    return Thread(machine or str(uuid4()), harness, session or str(uuid4()))


def coordinator() -> Coordinator:
    return Coordinator(str(uuid4()))


def settled(future):
    """Keep a database failure visible to the concurrent-call result oracle."""
    try:
        return future.result(timeout=10)
    except sqlite3.Error as exc:
        return {"database_error": type(exc).__name__}


def refusal_of(operation):
    """Collect invalid-input outcomes without allowing an early error to mask later cases."""
    try:
        operation()
    except DeliveryError as exc:
        return exc.reason
    except (UnicodeError, sqlite3.Error) as exc:
        return type(exc).__name__
    return "accepted"


def copy_state(store: Store, message_id: str, recipient: Thread | Coordinator) -> dict:
    return next(
        row
        for row in store.status(message_id)["deliveries"]
        if row["recipient"] == recipient.as_dict()
    )


def observation(
    message_id: str, recipient: Thread | Coordinator, detail: str = "exact receipt"
) -> dict:
    return {
        "message_id": message_id,
        "recipient": recipient.as_dict(),
        "source": "isolated-native-receipt",
        "detail": detail,
    }


@pytest.fixture
def bus(tmp_path: Path) -> tuple[Store, Coordinator, Thread]:
    store = Store.create(tmp_path / "nexus.sqlite", "project")
    sender, worker = coordinator(), native()
    store.register(sender, "lead")
    store.register(worker, "worker")
    return store, sender, worker


def test_canonical_retry_restart_and_creation_boundaries(bus, tmp_path, monkeypatch):
    store, sender, worker = bus
    envelope = store.prepare(
        sender,
        worker,
        "café",
        nonce="12345678-1234-4234-8234-123456789abc",
        sent_at="2026-11-04T00:00:00.000001Z",
    )
    expected = (
        '{"body":"café","nexus_id":"' + store.nexus_id + '",'
        '"nonce":"12345678-1234-4234-8234-123456789abc","sender":{"endpoint_id":"'
        + sender.endpoint_id
        + '"},'
        '"sent_at":"2026-11-04T00:00:00.000001Z","to":{"harness":"claude","machine_id":"'
        + worker.machine_id
        + '","session_id":"'
        + worker.session_id
        + '"}}'
    )
    assert envelope.canonical == expected, "CANONICAL BYTE CONTRACT CHANGED"
    assert envelope.id == hashlib.sha256(expected.encode()).hexdigest(), (
        "CANONICAL HASH CONTRACT CHANGED"
    )
    reordered = dict(reversed(list(envelope.as_dict().items())))
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(store.accept, reordered) for _ in range(8)]
        outcomes = [settled(future) for future in futures]
    assert [
        {"id": result.get("message_id"), "copies": len(result.get("deliveries", []))}
        for result in outcomes
    ] == [{"id": envelope.id, "copies": 1}] * 8, "CONCURRENT ACCEPTANCE LOST ATOMICITY"
    reopened = Store.open(store.path)
    assert len(reopened.history(worker)) == 1, "DUPLICATE ACCEPTANCE SURVIVED RESTART"
    deliberate = reopened.prepare(sender, worker, "café", sent_at=envelope.sent_at)
    assert deliberate.id != envelope.id, "DELIBERATE SEND REUSED IDENTITY"
    reopened.accept(deliberate)
    assert len(reopened.history(worker)) == 2
    with pytest.raises(DeliveryError, match="existing file") as refusal:
        Store.create(store.path, "another")
    assert refusal.value.reason == "already-exists"
    with pytest.raises(DeliveryError, match="does not exist"):
        Store.open(tmp_path / "typo.sqlite")
    assert not (tmp_path / "typo.sqlite").exists()
    other = Store.create(tmp_path / "other.sqlite", "other")
    other.register(sender, "sender")
    other.register(worker, "worker")
    with pytest.raises(DeliveryError, match="destination nexus") as refusal:
        other.accept(envelope)
    assert refusal.value.reason == "foreign-nexus"
    with pytest.raises(DeliveryError, match="does not match"):
        store.accept(envelope, "0" * 64)
    with pytest.raises(DeliveryError, match="must be omitted"):
        Envelope.from_dict({**envelope.as_dict(), "topic": None})
    fixed_id = envelope.id

    class FixedCollision:
        def hexdigest(self):
            return fixed_id

    with monkeypatch.context() as patch:
        patch.setattr("folded.model.sha256", lambda _: FixedCollision())
        conflicting = store.prepare(sender, worker, "different canonical bytes")
        with pytest.raises(DeliveryError, match="different canonical bytes"):
            store.accept(conflicting)


def test_rename_binding_and_coordinator_inbox_reply_separation(bus, tmp_path):
    store, lead, worker = bus
    ops = coordinator()
    store.register(ops, "ops")
    sent = store.prepare("lead", "worker", "Please investigate")
    store.accept(sent)
    store.rename(worker, "renamed")
    moved = native(session=worker.session_id)
    store.register(moved, "worker")
    assert store.status(sent.id)["deliveries"][0]["recipient"] == worker.as_dict(), (
        "RENAME REDIRECTED QUEUED MAIL"
    )
    assert store.lookup("worker")["address"] == moved.as_dict()
    with pytest.raises(DeliveryError, match="already has this handle") as collision:
        store.rename(ops, "RENAMED")
    assert collision.value.reason == "handle-in-use", "SHARED HANDLE COLLISION LOST ITS REASON"
    with pytest.raises(DeliveryError, match="ASCII"):
        store.rename(ops, "оps")
    reply = store.reply(sent.id, worker, "Here is my progress")
    assert reply.to == lead and reply.reply_to == sent.id
    store.accept(reply)
    before = store.status(reply.id)
    assert [m["message_id"] for m in store.inbox(lead)] == [reply.id], (
        "COORDINATOR INBOX DELIVERY WAS MISROUTED"
    )
    assert store.inbox(ops) == [], "COORDINATOR INBOXES WERE MERGED"
    store.inbox(lead)
    assert store.status(reply.id)["deliveries"] == before["deliveries"], (
        "INBOX READ CLAIMED DELIVERY WITHOUT ACK"
    )
    with pytest.raises(DeliveryError, match="has no copy"):
        store.acknowledge(reply.id, ops)
    delivered = store.acknowledge(reply.id, lead)
    assert delivered["deliveries"][0]["state"] == "delivered"
    assert store.inbox(lead) == []
    assert store.acknowledge(reply.id, lead)["deliveries"] == delivered["deliveries"], (
        "REPEATED ACK CHANGED DELIVERY EVIDENCE"
    )
    assert store.withdraw(reply.id)["deliveries"][0]["state"] == "delivered"
    nexus_id = store.nexus_id
    assert store.rename_nexus("NEW-NAME")["nexus_id"] == nexus_id
    other = Store.create(tmp_path / "independent.sqlite", "new-name")
    other.register(worker, "different-handle")
    assert other.lookup(worker)["handle"] == "different-handle"
    assert store.lookup(worker)["handle"] == "renamed"
    assert {row["handle"]: row["address"] for row in store.participants()} == {
        "lead": lead.as_dict(),
        "ops": ops.as_dict(),
        "renamed": worker.as_dict(),
        "worker": moved.as_dict(),
    }, "PARTICIPANT DISCOVERY LOST A STABLE ENDPOINT"


def test_room_snapshot_history_topics_and_per_copy_cancellation(bus):
    store, sender, first = bus
    second, late = native(), coordinator()
    store.register(second, "second")
    store.register(late, "late")
    room = store.create_room("project")
    target = {"room_id": room["room_id"]}
    for endpoint in [sender, first, second]:
        store.subscribe("project", endpoint)
    early = store.prepare(sender, target, "one", topic="phase/one")
    store.accept(early)
    assert {
        json.dumps(c["recipient"], sort_keys=True) for c in store.status(early.id)["deliveries"]
    } == {json.dumps(e.as_dict(), sort_keys=True) for e in [first, second]}, (
        "ROOM SELF-ECHO OR INCORRECT SNAPSHOT"
    )
    store.subscribe("project", late)
    assert store.inbox(late) == [], "SUBSCRIBING REPLAYED ROOM HISTORY"
    assert [x["message_id"] for x in store.history(target)] == [early.id]
    messages = [early]
    for label in ["phase-two", "phase/two"]:
        message = store.prepare(sender, target, label, topic=label)
        store.accept(message)
        messages.append(message)
    assert store.topics("project") == ["phase-two", "phase/one", "phase/two"]
    assert [x["message_id"] for x in store.history(target, topic="phase", prefix=True)] == [
        early.id,
        messages[2].id,
    ], "TOPIC PREFIX MATCHED ANOTHER SEGMENT"
    assert [x["message_id"] for x in store.history(target, after=early.id, limit=1)] == [
        messages[1].id
    ]
    store.unsubscribe("project", first)
    assert all(copy_state(store, m.id, first)["state"] == "unsubscribed" for m in messages)
    attempt = store.reserve(second)
    assert len(store.begin_transmission(attempt["attempt"])) == 3
    store.unsubscribe("project", second)
    assert copy_state(store, early.id, second)["state"] == "in_flight"
    assert copy_state(store, early.id, second)["cancellation_requested"]
    store.report(early.id, second, attempt["attempt"], "delivered", observation(early.id, second))
    store.report(
        messages[1].id,
        second,
        attempt["attempt"],
        "pending",
        observation(messages[1].id, second, "definite rejection"),
    )
    store.report(
        messages[2].id,
        second,
        attempt["attempt"],
        "uncertain",
        observation(messages[2].id, second, "response lost"),
    )
    assert copy_state(store, early.id, second)["state"] == "delivered", (
        "POSITIVE RECEIPT WAS LOST AFTER UNSUBSCRIBE"
    )
    assert copy_state(store, messages[1].id, second)["state"] == "unsubscribed"
    assert copy_state(store, messages[2].id, second)["state"] == "uncertain", (
        "CANCELLATION INVENTED NON-DELIVERY"
    )
    assert store.reserve(second) is None
    assert len(store.history(target)) == 3
    assert {m["message_id"] for m in store.inbox(late)} == {m.id for m in messages[1:]}


def test_codex_management_loss_rejects_routes_and_preserves_uncertainty(bus):
    store, sender, worker = bus
    codex = native(harness="codex")
    with pytest.raises(DeliveryError) as refusal:
        store.register(codex, "codex", {}, managed=False)
    assert refusal.value.reason == "unmanaged"
    with pytest.raises(DeliveryError) as refusal:
        store.register(codex, "codex", {}, managed=None)
    assert refusal.value.reason == "management-unverified"
    route = {"app_server_endpoint": "unix:///isolated-test/daemon.sock"}
    store.register(codex, "codex", route, managed=True)
    in_flight = store.prepare(sender, codex, "already accepted")
    store.accept(in_flight)
    attempt = store.reserve(codex)
    store.begin_transmission(attempt["attempt"])
    pending = store.prepare(sender, codex, "not transmitted")
    outbound = store.prepare(codex, worker, "pending outgoing")
    store.accept(pending)
    store.accept(outbound)
    store.mark_unmanaged(codex)
    assert copy_state(store, pending.id, codex)["state"] == "unmanaged", (
        "MANAGEMENT LOSS LEFT RETRYABLE MAIL"
    )
    assert copy_state(store, outbound.id, worker)["state"] == "unmanaged", (
        "UNMANAGED SENDER LEFT RETRYABLE MAIL"
    )
    assert copy_state(store, in_flight.id, codex)["state"] == "in_flight"
    assert copy_state(store, in_flight.id, codex)["cancellation_requested"]
    with pytest.raises(DeliveryError) as refusal:
        store.prepare(codex, worker, "cannot send")
    assert refusal.value.reason == "unmanaged"
    fresh = Envelope.new(store.nexus_id, sender, codex, "cannot receive")
    with pytest.raises(DeliveryError) as refusal:
        store.accept(fresh)
    assert refusal.value.reason == "unmanaged"
    room = store.create_room("all")
    store.subscribe("all", codex)
    store.subscribe("all", worker)
    room_message = store.prepare(sender, {"room_id": room["room_id"]}, "valid recipients continue")
    store.accept(room_message)
    assert copy_state(store, room_message.id, codex)["state"] == "unmanaged", (
        "ROOM ACCEPTED AN UNMANAGED RECIPIENT"
    )
    assert copy_state(store, room_message.id, worker)["state"] == "pending"
    store.report(
        in_flight.id, codex, attempt["attempt"], "delivered", observation(in_flight.id, codex)
    )
    assert copy_state(store, in_flight.id, codex)["state"] == "delivered"
    store.register(codex, "codex", route, managed=True)
    assert store.reserve(codex) is None, "REGAINING MANAGEMENT REPLAYED TERMINAL MAIL"


def test_reservations_are_per_recipient_and_crash_recovery_is_causal(bus):
    store, sender, worker = bus
    messages = []
    for second in [3, 1, 2]:
        envelope = store.prepare(
            sender, worker, str(second), sent_at=f"2026-11-04T00:00:0{second}.000000Z"
        )
        store.accept(envelope)
        messages.append(envelope)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(store.reserve, worker) for _ in range(2)]
        results = [settled(future) for future in futures]
    assert (
        not any(r is not None and "database_error" in r for r in results)
        and sum(r is not None for r in results) == 1
    ), "CONCURRENT RESERVATION LOST ITS EXCLUSIVE OWNER"
    reserved = next(r for r in results if r is not None)
    assert [m["envelope"]["body"] for m in reserved["messages"]] == ["1", "2", "3"], (
        "RECIPIENT TRANCHE LOST SEND-TIME ORDER"
    )
    arriving = store.prepare(sender, worker, "arrived while reserved")
    store.accept(arriving)
    assert store.reserve(worker) is None, "IN-FLIGHT RECIPIENT WAS WOKEN AGAIN"
    assert (
        refusal_of(
            lambda: store.report(
                messages[0].id,
                worker,
                reserved["attempt"],
                "uncertain",
                observation(messages[0].id, worker),
            )
        )
        == "uncorrelated-evidence"
    ), "UNTRANSMITTED RESERVATION BECAME UNCERTAIN"
    reopened = Store.open(store.path)
    assert copy_state(reopened, messages[0].id, worker)["state"] == "in_flight"
    assert {row["state"] for row in reopened.recover()} == {"pending"}, (
        "UNTRANSMITTED RESERVATION WAS STRANDED"
    )
    attempt = reopened.reserve(worker)
    reopened.begin_transmission(attempt["attempt"])
    assert reopened.reserve(worker) is None
    crashed = Store.open(store.path)
    assert {row["state"] for row in crashed.recover()} == {"uncertain"}, (
        "CRASH PERMITTED A POSSIBLE REPLAY"
    )
    assert crashed.reserve(worker) is None
    assert len(crashed.unresolved(worker)) == 4
    first = messages[0]
    with pytest.raises(DeliveryError) as refusal:
        crashed.report(
            first.id, worker, attempt["attempt"], "delivered", observation(messages[1].id, worker)
        )
    assert refusal.value.reason == "uncorrelated-evidence"
    with pytest.raises(DeliveryError) as refusal:
        crashed.report(first.id, worker, str(uuid4()), "delivered", observation(first.id, worker))
    assert refusal.value.reason == "stale-attempt"
    crashed.report(first.id, worker, attempt["attempt"], "delivered", observation(first.id, worker))
    assert copy_state(crashed, first.id, worker)["state"] == "delivered"
    second = messages[1]
    crashed.acknowledge(second.id, worker)
    try:
        late = crashed.report(
            second.id, worker, attempt["attempt"], "delivered", observation(second.id, worker)
        )
    except DeliveryError as exc:
        late = {"refusal": exc.reason}
    assert late.get("deliveries", [{}])[0].get("state") == "delivered", (
        "LATE REPORT LOST ACKNOWLEDGMENT"
    )
    assert any(
        e.get("source") == "isolated-native-receipt" for e in late["deliveries"][0]["evidence"]
    ), "LATE REPORT LOST CORRELATED EVIDENCE"
    fresh = crashed.prepare(sender, worker, "new deliberate input")
    crashed.accept(fresh)
    assert [m["message_id"] for m in crashed.reserve(worker)["messages"]] == [fresh.id]


def test_offline_retention_bounce_idempotence_and_dead_letter_termination(bus):
    store, _, first = bus
    sender, second = native(), native()
    store.register(sender, "sender")
    store.register(second, "second")
    room = store.create_room("failures")
    for endpoint in [first, second]:
        store.subscribe("failures", endpoint)
    message = store.prepare(
        sender, {"room_id": room["room_id"]}, "important", sent_at="2000-01-01T00:00:00.000000Z"
    )
    store.accept(message)
    offline = store.reserve(first)
    store.begin_transmission(offline["attempt"])
    store.report(
        message.id,
        first,
        offline["attempt"],
        "pending",
        observation(message.id, first, "machine offline before transmission"),
    )
    assert copy_state(Store.open(store.path), message.id, first)["state"] == "pending", (
        "OFFLINE MAIL EXPIRED"
    )
    assert not copy_state(store, message.id, first)["transmitting"], (
        "DEFINITE REJECTION KEPT A POSSIBLE TRANSMISSION MARKER"
    )
    bounce_ids = []
    bounce_records = []
    for recipient in [first, second]:
        attempt = store.reserve(recipient)
        result = store.report(
            message.id,
            recipient,
            attempt["attempt"],
            "nonexistent",
            observation(message.id, recipient, "native session definitively absent"),
        )
        bounce_id = copy_state(store, message.id, recipient)["bounce_id"]
        bounce_ids.append(bounce_id)
        assert copy_state(store, message.id, recipient)["state"] == "bounced"
        try:
            repeated = store.report(
                message.id,
                recipient,
                attempt["attempt"],
                "nonexistent",
                observation(message.id, recipient, "native session definitively absent"),
            )
        except DeliveryError as exc:
            repeated = {"error": exc.reason}
        assert repeated.get("deliveries", []) == result["deliveries"], (
            "DUPLICATE REJECTION CHANGED ITS OUTCOME"
        )
        bounce = store.status(bounce_id)["envelope"]
        bounce_records.append(
            {
                "sender": bounce.get("sender"),
                "failed": bounce.get("bounce", {}).get("failed_recipient"),
                "original": bounce.get("bounce", {}).get("original"),
                "reply_to": bounce.get("reply_to"),
            }
        )
    assert {"distinct": len(set(bounce_ids)), "records": bounce_records} == {
        "distinct": 2,
        "records": [
            {
                "sender": {"nexus_id": store.nexus_id},
                "failed": endpoint.as_dict(),
                "original": message.id,
                "reply_to": message.id,
            }
            for endpoint in [first, second]
        ],
    }, "ROOM FAILURE BOUNCES LOST THEIR IDENTITY"
    assert len(store.history(sender)) == 2, "BOUNCE CREATED MORE THAN ONE RETURN COPY"
    attempt = store.reserve(sender)
    store.begin_transmission(attempt["attempt"])
    for bounce_id in bounce_ids:
        store.report(
            bounce_id,
            sender,
            attempt["attempt"],
            "nonexistent",
            observation(bounce_id, sender, "return session absent"),
        )
        assert copy_state(store, bounce_id, sender)["state"] == "dead_letter", (
            "BOUNCE FAILURE DID NOT TERMINATE"
        )
    assert len(store.history(sender)) == 2, "BOUNCE FAILURE CREATED ANOTHER BOUNCE"


def test_withdrawal_prevents_future_attempts_without_inventing_non_delivery(bus):
    store, sender, worker = bus
    pending = store.prepare(sender, worker, "cancel before reservation")
    store.accept(pending)
    store.withdraw(pending.id)
    assert store.reserve(worker) is None, "WITHDRAWN MESSAGE WAS RESERVED"
    assert store.inbox(worker) == []
    with pytest.raises(DeliveryError, match="cancelled or refused"):
        store.acknowledge(pending.id, worker)
    reserved = store.prepare(sender, worker, "cancel before transmission")
    store.accept(reserved)
    attempt = store.reserve(worker)
    store.withdraw(reserved.id)
    assert store.begin_transmission(attempt["attempt"]) == [], (
        "WITHDRAWN RESERVATION ENTERED TRANSPORT"
    )
    sent = store.prepare(sender, worker, "possibly delivered")
    store.accept(sent)
    attempt = store.reserve(worker)
    store.begin_transmission(attempt["attempt"])
    native_evidence = observation(sent.id, worker, "receipt pending")
    store.report(sent.id, worker, attempt["attempt"], "uncertain", native_evidence)
    store.withdraw(sent.id)
    before_repeat = copy_state(store, sent.id, worker)
    store.report(sent.id, worker, attempt["attempt"], "uncertain", native_evidence)
    after_repeat = copy_state(store, sent.id, worker)
    assert after_repeat == before_repeat, "REPEATED OUTCOME LOST CANCELLATION EVIDENCE"
    store.recover()
    assert copy_state(store, sent.id, worker)["state"] == "uncertain", (
        "WITHDRAWAL CLAIMED TO REVERSE TRANSMISSION"
    )
    assert copy_state(store, sent.id, worker)["cancellation_requested"]
    assert store.reserve(worker) is None
    receipt = store.acknowledge(sent.id, worker)
    assert receipt["deliveries"][0]["state"] == "delivered"
    assert store.acknowledge(sent.id, worker)["deliveries"] == receipt["deliveries"]
    assert store.history(worker)[0]["message_id"] == pending.id


def test_room_name_selectors_do_not_cross_endpoint_or_id_namespaces(bus):
    store, sender, worker = bus
    named_endpoint = coordinator()
    store.register(named_endpoint, "project")
    first = store.create_room("project")
    uuid_named = store.create_room(first["room_id"])
    store.subscribe({"room_id": first["room_id"]}, worker)
    store.subscribe(first["room_id"], named_endpoint)
    messages = [
        store.prepare(sender, target, label)
        for target, label in [
            ("project", "direct"),
            ({"room": "project"}, "named"),
            ({"room_id": first["room_id"]}, "by-id"),
            ({"room": first["room_id"]}, "UUID-shaped name"),
        ]
    ]
    for message in messages:
        store.accept(message)
    actual = {
        "recipients": [
            [copy["recipient"] for copy in store.status(message.id)["deliveries"]]
            for message in messages
        ],
        "room-ids": [message.to.as_dict().get("room_id") for message in messages[1:]],
        "named-history": [m["message_id"] for m in store.history({"room": "project"})],
        "id-history": [m["message_id"] for m in store.history({"room_id": first["room_id"]})],
        "malformed-membership": refusal_of(lambda: store.members(3)),
    }
    assert actual == {
        "recipients": [
            [named_endpoint.as_dict()],
            [worker.as_dict()],
            [worker.as_dict()],
            [named_endpoint.as_dict()],
        ],
        "room-ids": [first["room_id"], first["room_id"], uuid_named["room_id"]],
        "named-history": [messages[1].id, messages[2].id],
        "id-history": [messages[1].id, messages[2].id],
        "malformed-membership": "invalid-name",
    }, "ROOM SELECTORS CROSSED NAMESPACES"


def test_invalid_utf8_and_noncanonical_dates_have_coded_refusals(bus):
    store, sender, worker = bus
    valid = store.prepare(sender, worker, "valid UTF-8: café")
    store.accept(valid)
    attempt = store.reserve(worker)
    store.begin_transmission(attempt["attempt"])
    malformed = chr(0xD800)
    probes = {
        "body": lambda: store.prepare(sender, worker, malformed),
        "native-session": lambda: Thread(str(uuid4()), "claude", malformed),
        "route": lambda: store.register(worker, "worker", {"cwd": malformed}),
        "receipt": lambda: store.report(
            valid.id,
            worker,
            attempt["attempt"],
            "delivered",
            observation(valid.id, worker, malformed),
        ),
        "timestamp": lambda: Envelope.from_dict(
            {**valid.as_dict(), "sent_at": "٢٠٢٦-11-04T00:00:00.000000Z"}
        ),
    }
    assert {label: refusal_of(operation) for label, operation in probes.items()} == {
        label: "invalid-envelope" for label in probes
    }, "INVALID WIRE TEXT ESCAPED CODED VALIDATION"


def test_storage_initialization_is_atomic_and_unknown_files_are_refused(tmp_path, monkeypatch):
    import folded.store as storage

    empty = tmp_path / "empty.sqlite"
    empty.write_bytes(b"")
    foreign = tmp_path / "foreign.sqlite"
    with closing(sqlite3.connect(foreign)) as db:
        db.execute("CREATE TABLE metadata(key TEXT, value TEXT)")
        db.execute("INSERT INTO metadata VALUES ('nexus_id',?)", (str(uuid4()),))
        db.commit()
    originals = {path: path.read_bytes() for path in [empty, foreign]}
    failures = {path.name: refusal_of(lambda path=path: Store.open(path)) for path in originals}
    untouched = {path.name: path.read_bytes() == data for path, data in originals.items()}
    failed = tmp_path / "failed.sqlite"
    with monkeypatch.context() as patch:
        patch.setattr(storage, "SCHEMA", (*storage.SCHEMA, "INVALID SQL"))
        initialization = refusal_of(lambda: Store.create(failed, "failed"))
    assert {
        "open": failures,
        "untouched": untouched,
        "creation": initialization,
        "published-failed-file": failed.exists(),
        "temporary-files": [p.name for p in tmp_path.glob(".folded-create-*")],
    } == {
        "open": {"empty.sqlite": "not-initialized", "foreign.sqlite": "not-initialized"},
        "untouched": {"empty.sqlite": True, "foreign.sqlite": True},
        "creation": "not-initialized",
        "published-failed-file": False,
        "temporary-files": [],
    }, "FAILED OR FOREIGN INITIALIZATION WAS EXPOSED"


def test_store_query_plans_use_indexes_and_repeated_withdraw_on_uncertain_is_idempotent(tmp_path):
    store = Store.create(tmp_path / "indexed.sqlite", "indexed")
    sender = Coordinator(str(uuid4()))
    worker = Thread(str(uuid4()), "claude", str(uuid4()))
    store.register(sender, "lead")
    store.register(worker, "worker", {"cwd": str(tmp_path)})
    with closing(sqlite3.connect(store.path)) as db:
        mode = db.execute("PRAGMA journal_mode").fetchone()[0]
        assert mode.lower() == "wal", "STORE_NOT_WAL"
        plans = {
            "evidence": " ".join(
                row[3]
                for row in db.execute(
                    "EXPLAIN QUERY PLAN SELECT recipient, observation FROM evidence "
                    "WHERE message_id=? ORDER BY sequence",
                    ("m1",),
                )
            ),
            "attempt": " ".join(
                row[3]
                for row in db.execute(
                    "EXPLAIN QUERY PLAN SELECT d.* FROM deliveries d WHERE d.attempt=?",
                    ("a1",),
                )
            ),
            "notify": " ".join(
                row[3]
                for row in db.execute(
                    "EXPLAIN QUERY PLAN SELECT m.rowid FROM messages m CROSS JOIN deliveries d "
                    "ON d.message_id=m.id AND d.recipient=? WHERE m.rowid>? "
                    "AND m.sender<>? AND d.cancel_reason IS NULL ORDER BY m.rowid LIMIT 50",
                    ("r", 0, "r"),
                )
            ),
        }
    assert (
        "SCAN evidence" not in plans["evidence"]
        and "SCAN d" not in plans["attempt"]
        and "TEMP B-TREE" not in plans["notify"]
    ), "STORE_HOT_QUERY_USED_TABLE_SCAN"
    env = store.prepare(sender, worker, "uncertain body")
    store.accept(env)
    reserved = store.reserve(worker)
    store.begin_transmission(reserved["attempt"])
    store.report(
        env.id,
        worker,
        reserved["attempt"],
        "uncertain",
        {"message_id": env.id, "recipient": worker.as_dict(), "source": "test", "detail": "lost"},
    )
    first = store.withdraw(env.id)["deliveries"][0]["evidence"]
    second = store.withdraw(env.id)["deliveries"][0]["evidence"]
    assert first == second, "UNCERTAIN_WITHDRAW_NOT_IDEMPOTENT"


def test_store_open_maps_sqlite_busy_to_unavailable_instead_of_not_initialized(
    tmp_path, monkeypatch
):
    import folded.store as storage

    store = Store.create(tmp_path / "busy.sqlite", "busy")
    real_connect = sqlite3.connect
    locker = real_connect(store.path, isolation_level=None)
    try:
        locker.execute("PRAGMA locking_mode=EXCLUSIVE")
        locker.execute("BEGIN EXCLUSIVE")
        monkeypatch.setattr(
            storage.sqlite3,
            "connect",
            lambda *args, **kwargs: real_connect(*args, **{**kwargs, "timeout": 0.02}),
        )
        assert refusal_of(lambda: Store.open(store.path)) == "unavailable", (
            "SQLITE_BUSY_MISCLASSIFIED_AS_NOT_INITIALIZED"
        )
    finally:
        locker.rollback()
        locker.close()
