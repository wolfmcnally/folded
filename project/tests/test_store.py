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
    store.register(sender, "clu")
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
    store, clu, worker = bus
    ops = coordinator()
    store.register(ops, "ops")
    sent = store.prepare("clu", "worker", "Please investigate")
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
    assert reply.to == clu and reply.reply_to == sent.id
    store.accept(reply)
    before = store.status(reply.id)
    assert [m["message_id"] for m in store.inbox(clu)] == [reply.id], (
        "COORDINATOR INBOX DELIVERY WAS MISROUTED"
    )
    assert store.inbox(ops) == [], "COORDINATOR INBOXES WERE MERGED"
    store.inbox(clu)
    assert store.status(reply.id)["deliveries"] == before["deliveries"], (
        "INBOX READ CLAIMED DELIVERY WITHOUT ACK"
    )
    with pytest.raises(DeliveryError, match="has no copy"):
        store.acknowledge(reply.id, ops)
    delivered = store.acknowledge(reply.id, clu)
    assert delivered["deliveries"][0]["state"] == "delivered"
    assert store.inbox(clu) == []
    assert store.acknowledge(reply.id, clu)["deliveries"] == delivered["deliveries"], (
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
        "clu": clu.as_dict(),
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
    store.register(sender, "clu")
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


def _set_accepted_at(store: Store, message_id: str, accepted_at: str) -> None:
    with closing(sqlite3.connect(store.path)) as db:
        db.execute("UPDATE messages SET accepted_at=? WHERE id=?", (accepted_at, message_id))
        db.commit()


def test_permanent_deletion_cutoff_space_reclamation_and_unreached_target(tmp_path):
    store = Store.create(tmp_path / "retention.sqlite", "retention")
    boss = Coordinator(str(uuid4()))
    peer = Coordinator(str(uuid4()))
    store.register(boss, "boss")
    store.register(peer, "peer")
    room = store.create_room("hall")
    store.subscribe(room["name"], peer)

    payload = "z" * 24000
    stamps = [
        "2026-01-01T00:00:00.000000Z",
        "2026-01-05T12:00:00.000000Z",
        "2026-01-10T00:00:00.000000Z",
        "2026-01-15T00:00:00.000000Z",
        "2026-01-20T00:00:00.000000Z",
        "2026-01-25T00:00:00.000000Z",
    ]
    ids = []
    for index, accepted_at in enumerate(stamps):
        env = store.prepare(boss, peer, f"{index}:{payload}", topic="work/old")
        store.accept(env)
        store.acknowledge(env.id, peer)
        _set_accepted_at(store, env.id, accepted_at)
        ids.append(env.id)

    before_usage = store.disk_usage()
    assert (
        before_usage["message_count"] == 6
        and before_usage["total_bytes"]
        == before_usage["db_bytes"] + before_usage["wal_bytes"] + before_usage["shm_bytes"]
        and before_usage["total_bytes"] > 150000
    ), "DISK_USAGE_MEASURE_WRONG"

    # Cutoff date YYYY-MM-DD is strict UTC midnight: 2026-01-10T00:00:00.000000Z stays.
    cut = store.purge_messages(before="2026-01-10")
    assert (
        cut["before"] == "2026-01-10T00:00:00.000000Z"
        and cut["deleted_messages"] == 2
        and cut["deleted_deliveries"] == 2
        and cut["deleted_evidence"] == 2
        and cut["skipped_in_flight"] == 0
        and cut["target_reached"] is None
        and cut["unreached_reason"] is None
    ), "CUTOFF_DELETION_BOUNDARY_WRONG"
    assert cut["total_bytes"] < before_usage["total_bytes"], "SQLITE_SPACE_NOT_RECLAIMED"
    # Rows are permanently deleted from messages, deliveries, and evidence (not withdrawn).
    with closing(sqlite3.connect(store.path)) as db:
        remaining_ids = [r[0] for r in db.execute("SELECT id FROM messages ORDER BY accepted_at")]
        assert remaining_ids == ids[2:], "WRONG_MESSAGES_REMAINED_AFTER_CUTOFF"
        for deleted_id in ids[:2]:
            assert (
                db.execute("SELECT 1 FROM deliveries WHERE message_id=?", (deleted_id,)).fetchone()
                is None
            )
            assert (
                db.execute("SELECT 1 FROM evidence WHERE message_id=?", (deleted_id,)).fetchone()
                is None
            )
    # Offset-aware timestamp normalizes to UTC and repeat call is idempotent.
    repeat = store.purge_messages(before="2026-01-09T17:00:00-07:00")
    assert repeat["before"] == "2026-01-10T00:00:00.000000Z" and repeat["deleted_messages"] == 0

    # Composed age + space: first remove < 2026-01-15 (ids[2]), then trim oldest down to cap.
    mid_usage = store.disk_usage()["total_bytes"]
    cap = mid_usage - 30000
    composed = store.purge_messages(before="2026-01-15", max_bytes=cap)
    assert (
        composed["target_reached"] is True
        and composed["unreached_reason"] is None
        and composed["total_bytes"] <= cap
        and composed["deleted_messages"] >= 2
    ), "COMPOSED_AGE_AND_SPACE_PURGE_FAILED"
    assert store.status(ids[-1])["message_id"] == ids[-1], "NEWEST_MESSAGE_DELETED_OUT_OF_ORDER"

    # Pinned WAL reader blocks reclamation: disk-driven deletion stops without deleting extra rows.
    count_before_pin = store.disk_usage()["message_count"]
    reader = sqlite3.connect(store.path.as_uri() + "?mode=ro", uri=True, isolation_level=None)
    try:
        reader.execute("BEGIN")
        reader.execute("SELECT count(*) FROM messages").fetchone()
        pinned = store.purge_messages(max_bytes=1024)
    finally:
        reader.rollback()
        reader.close()
    assert (
        pinned["deleted_messages"] == 0
        and pinned["target_reached"] is False
        and pinned["unreached_reason"] == "reclamation-busy"
        and store.disk_usage()["message_count"] == count_before_pin
    ), "PINNED_WAL_DELETED_EXTRA_MESSAGES"

    # Unreachable byte limit reports target_reached=False truthfully instead of claiming success.
    impossible = store.purge_messages(max_bytes=1024)
    assert (
        impossible["target_reached"] is False
        and impossible["unreached_reason"] == "non-message-storage-exceeds-limit"
        and impossible["total_bytes"] > 1024
        and store.disk_usage()["message_count"] == 0
    ), "UNREACHED_SPACE_TARGET_MISREPORTED"

    # Metadata keys for retention/rowid_floor never leak into info() or rename_nexus().
    assert store.set_retention(retain_days=30, max_bytes=2 * 1024**3) == {
        "nexus_id": store.nexus_id,
        "retain_days": 30,
        "max_bytes": 2 * 1024**3,
    }
    assert set(store.info()) == {"nexus_id", "name"}, "INTERNAL_METADATA_LEAKED_INTO_INFO"
    assert set(store.rename_nexus("clean")) == {"nexus_id", "name"}, (
        "INTERNAL_METADATA_LEAKED_INTO_RENAME"
    )
    for bad_call in (
        lambda: store.purge_messages(),
        lambda: store.purge_messages(before="2026-01-10T12:00:00"),
        lambda: store.purge_messages(before="2026-02-30"),
        lambda: store.purge_messages(max_bytes=0),
        lambda: store.purge_messages(max_bytes=True),
        lambda: store.set_retention(retain_days=0),
        lambda: store.set_retention(retain_days=True),
        lambda: store.set_retention(max_bytes=-5),
    ):
        assert refusal_of(bad_call) == "invalid-request", "INVALID_RETENTION_INPUT_ACCEPTED"


def test_permanent_deletion_delivery_retry_and_event_cursor_boundaries(tmp_path):
    store = Store.create(tmp_path / "integrity.sqlite", "integrity")
    sender = Coordinator(str(uuid4()))
    coord = Coordinator(str(uuid4()))
    worker = Thread(str(uuid4()), "claude", str(uuid4()))
    store.register(sender, "sender")
    store.register(coord, "coord")
    store.register(worker, "worker", {"cwd": str(tmp_path)})

    # 1. Active in_flight message is skipped; pending and uncertain old messages are deleted.
    in_flight = store.prepare(sender, worker, "active:" + ("a" * 30000))
    pending = store.prepare(sender, coord, "stale-pending")
    uncertain = store.prepare(sender, worker, "stale-uncertain")
    for env in (in_flight, pending, uncertain):
        store.accept(env)

    # Move uncertain to UNCERTAIN first, then reserve in_flight so only in_flight is active.
    first_tranche = store.reserve(worker)
    store.begin_transmission(first_tranche["attempt"])
    for msg in first_tranche["messages"]:
        outcome = "uncertain" if msg["message_id"] == uncertain.id else "pending"
        store.report(
            msg["message_id"],
            worker,
            first_tranche["attempt"],
            outcome,
            {"message_id": msg["message_id"], "recipient": worker.as_dict(), "source": "test"},
        )
    active_tranche = store.reserve(worker)
    assert [m["message_id"] for m in active_tranche["messages"]] == [in_flight.id]
    store.begin_transmission(active_tranche["attempt"])

    # A space-only sweep must preserve every open copy and its attempt evidence.
    before = [store.status(env.id)["deliveries"] for env in (in_flight, pending, uncertain)]
    space = store.purge_messages(max_bytes=1024)
    after = (
        [store.status(env.id)["deliveries"] for env in (in_flight, pending, uncertain)]
        if not space["deleted_messages"]
        else []
    )
    assert (
        space["deleted_messages"],
        space["target_reached"],
        space["unreached_reason"],
        after,
    ) == (0, False, "unsettled-messages-and-non-message-storage-exceed-limit", before), (
        "CAPACITY_LOST_UNSETTLED_COPIES"
    )
    for env in (in_flight, pending, uncertain):
        _set_accepted_at(store, env.id, "2026-01-01T00:00:00.000000Z")
    boundary_before_purge = store.notification_boundary()
    purged = store.purge_messages(before="2026-06-01", max_bytes=1024)
    assert (
        purged["deleted_messages"] == 2
        and purged["skipped_in_flight"] == 1
        and purged["target_reached"] is False
        and purged["unreached_reason"] == "in-flight-messages-and-non-message-storage-exceed-limit"
    ), "IN_FLIGHT_MESSAGE_WAS_NOT_PROTECTED"
    assert store.inbox(coord) == [] and store.unresolved(worker) == []
    assert refusal_of(lambda: store.status(pending.id)) == "not-found"
    assert refusal_of(lambda: store.acknowledge(pending.id, coord)) == "not-found"
    assert refusal_of(lambda: store.withdraw(uncertain.id)) == "not-found"
    assert refusal_of(lambda: store.reply(pending.id, coord, "late")) == "not-found"
    assert refusal_of(lambda: store.history(coord, after=pending.id)) == "not-found"

    # Active in_flight attempt completes normally and is then deletable.
    delivered = store.report(
        in_flight.id,
        worker,
        active_tranche["attempt"],
        "delivered",
        {"message_id": in_flight.id, "recipient": worker.as_dict(), "source": "test"},
    )
    assert delivered["deliveries"][0]["state"] == "delivered"
    final_purge = store.purge_messages(before="2026-06-01")
    assert final_purge["deleted_messages"] == 1 and store.disk_usage()["message_count"] == 0

    # 2. Exact-envelope retry after permanent deletion accepts anew (no tombstones).
    reaccepted = store.accept(pending)
    assert (
        reaccepted["message_id"] == pending.id and reaccepted["deliveries"][0]["state"] == "pending"
    ), "REACCEPT_AFTER_PERMANENT_DELETE_FAILED"

    # 3. Monotonic rowid floor keeps notification_page working after table empty + VACUUM.
    page = store.notification_page(coord, boundary_before_purge)
    assert [row["message_id"] for row in page] == [pending.id] and (
        page[0]["sequence"] > boundary_before_purge
    ), "EVENT_CURSOR_BROKE_AFTER_PURGE"


def test_space_purge_counts_attached_evidence_and_preserves_newer_suffix(tmp_path):
    store = Store.create(tmp_path / "evidence-heavy.sqlite", "evidence-heavy")
    sender = Coordinator(str(uuid4()))
    worker = Thread(str(uuid4()), "claude", str(uuid4()))
    store.register(sender, "sender")
    store.register(worker, "worker", {"cwd": str(tmp_path)})

    # Small message bodies (~1 KB total) with heavy attached evidence (~32 KB per message).
    ids = []
    for idx in range(10):
        env = store.prepare(sender, worker, f"small-{idx}")
        store.accept(env)
        tranche = store.reserve(worker)
        store.begin_transmission(tranche["attempt"])
        store.report(
            env.id,
            worker,
            tranche["attempt"],
            "delivered",
            {
                "message_id": env.id,
                "recipient": worker.as_dict(),
                "source": "test",
                "detail": "e" * 32000,
            },
        )
        _set_accepted_at(store, env.id, f"2026-01-{idx + 1:02d}T00:00:00.000000Z")
        ids.append(env.id)

    before = store.disk_usage()
    assert before["message_count"] == 10 and before["total_bytes"] > 300000
    cap = before["total_bytes"] // 2
    purged = store.purge_messages(max_bytes=cap)
    assert (
        purged["target_reached"] is True
        and purged["total_bytes"] <= cap
        and purged["deleted_messages"] < 10
    ), "EVIDENCE_HEAVY_PURGE_OVERDELETED"
    with closing(sqlite3.connect(store.path)) as db:
        remaining = [r[0] for r in db.execute("SELECT id FROM messages ORDER BY accepted_at")]
    assert len(remaining) >= 3 and remaining == ids[-len(remaining) :], (
        "EVIDENCE_HEAVY_PURGE_DROPPED_NEWER_SUFFIX"
    )


def test_binary_attachments_storage_authorization_retry_and_retention(tmp_path):
    import base64

    from folded.model import MAX_ATTACHMENT_BYTES, MAX_ATTACHMENTS_PER_MESSAGE

    store = Store.create(tmp_path / "attachments.sqlite", "attachments")
    sender = Coordinator(str(uuid4()))
    recipient = Coordinator(str(uuid4()))
    outsider = Coordinator(str(uuid4()))
    store.register(sender, "sender")
    store.register(recipient, "recipient")
    store.register(outsider, "outsider")

    # Unchanged text-only message omits attachments from canonical envelope.
    plain = store.prepare(sender, recipient, "plain text only")
    assert "attachments" not in plain.as_dict(), "TEXT_ONLY_ENVELOPE_CHANGED"
    store.accept(plain)

    # Multiple non-UTF8 binary attachments stored as raw SQLite BLOB with separate media_type.
    png_bytes = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR" + bytes(range(256)) * 120
    bin_bytes = bytes(reversed(range(256))) * 80
    png_b64 = base64.b64encode(png_bytes).decode("ascii")
    bin_b64 = base64.b64encode(bin_bytes).decode("ascii")

    env = store.prepare(
        sender,
        recipient,
        "see screenshots",
        attachments=[
            {"media_type": "image/png", "filename": "screen.png", "content_base64": png_b64},
            {
                "media_type": "application/octet-stream",
                "filename": "dump.bin",
                "content_base64": bin_b64,
            },
        ],
    )
    assert "content_base64" not in env.canonical, "RAW_BLOB_LEAKED_INTO_ENVELOPE"
    # Missing or tampered bytes refuse before acceptance.
    assert refusal_of(lambda: store.accept(env)) == "invalid-request"
    assert (
        refusal_of(
            lambda: store.accept(
                env, attachments=[base64.b64encode(b"tampered").decode("ascii"), bin_b64]
            )
        )
        == "integrity-conflict"
    )
    # Bounds refuse > MAX_ATTACHMENTS_PER_MESSAGE or > MAX_ATTACHMENT_BYTES.
    assert (
        refusal_of(
            lambda: store.prepare(
                sender,
                recipient,
                "too many",
                attachments=[
                    {"media_type": "application/octet-stream", "content_base64": "YQ=="}
                    for _ in range(MAX_ATTACHMENTS_PER_MESSAGE + 1)
                ],
            )
        )
        == "invalid-request"
    )
    assert (
        refusal_of(
            lambda: store.prepare(
                sender,
                recipient,
                "too big",
                attachments=[
                    {
                        "media_type": "application/octet-stream",
                        "size_bytes": MAX_ATTACHMENT_BYTES + 1,
                        "sha256": "0" * 64,
                    }
                ],
            )
        )
        == "invalid-request"
    )

    accepted = store.accept(env, attachments=[png_b64, bin_b64])
    # Exact retry with or without re-sent blobs deduplicates with zero duplicate rows.
    retried = store.accept(env, attachments=[png_b64, bin_b64])
    assert retried["message_id"] == accepted["message_id"]
    assert store.accept(env)["message_id"] == accepted["message_id"]

    with closing(sqlite3.connect(store.path)) as db:
        rows = db.execute(
            "SELECT position, media_type, filename, size_bytes, typeof(data), data "
            "FROM attachments WHERE message_id=? ORDER BY position",
            (env.id,),
        ).fetchall()
    assert (
        len(rows) == 2
        and rows[0][4] == "blob"
        and rows[0][5] == png_bytes
        and (rows[0][1] == "image/png" and rows[1][5] == bin_bytes)
    ), "ATTACHMENT_NOT_STORED_AS_RAW_BLOB"

    # Recipient authorization and metadata-without-blob listing.
    listed = store.list_attachments(env.id, recipient)
    assert len(listed["attachments"]) == 2 and all(
        "content_base64" not in item for item in listed["attachments"]
    ), "LIST_ATTACHMENTS_LOADED_BLOBS"
    got0 = store.get_attachment(env.id, 0, recipient)
    got1 = store.get_attachment(env.id, 1, sender)
    assert (
        base64.b64decode(got0["content_base64"]) == png_bytes and got0["media_type"] == "image/png"
    )
    assert base64.b64decode(got1["content_base64"]) == bin_bytes
    assert refusal_of(lambda: store.list_attachments(env.id, outsider)) == "unknown-destination", (
        "UNAUTHORIZED_ATTACHMENT_LIST_ALLOWED"
    )
    assert refusal_of(lambda: store.get_attachment(env.id, 0, outsider)) == "unknown-destination", (
        "UNAUTHORIZED_ATTACHMENT_GET_ALLOWED"
    )

    # Routine reads never carry raw blob bytes.
    assert png_b64 not in json.dumps(store.inbox(recipient))
    assert png_b64 not in json.dumps(store.history(recipient))
    assert png_b64 not in json.dumps(store.status(env.id))

    # Usage counts attachments and deletion removes them atomically with space reclamation.
    usage_before = store.disk_usage()
    assert usage_before["attachment_count"] == 2 and usage_before["attachment_bytes"] == len(
        png_bytes
    ) + len(bin_bytes), "DISK_USAGE_MISSING_ATTACHMENTS"

    protected = store.purge_messages(max_bytes=1024)
    assert protected["deleted_attachments"] == 0 and (
        store.get_attachment(env.id, 0, recipient)["content_base64"] == png_b64
    ), "CAPACITY_LOST_PENDING_ATTACHMENT"
    _set_accepted_at(store, env.id, "2026-01-01T00:00:00.000000Z")
    purged = store.purge_messages(before="2026-06-01")
    assert (
        purged["deleted_messages"] == 1
        and purged["deleted_attachments"] == 2
        and purged["total_bytes"] < usage_before["total_bytes"]
    ), "ATTACHMENT_PURGE_OR_RECLAMATION_FAILED"
    usage_after = store.disk_usage()
    assert usage_after["attachment_count"] == 0 and usage_after["attachment_bytes"] == 0
    with closing(sqlite3.connect(store.path)) as db:
        assert db.execute("SELECT count(*) FROM attachments").fetchone()[0] == 0, (
            "ORPHAN_ATTACHMENT_BLOBS_REMAINED"
        )


def test_restart_safe_legacy_schema_migration_compacts_evidence_and_reclaims_space(tmp_path):
    from datetime import UTC, datetime

    # Build a representative pre-v2 nexus SQLite file (no attachments table, no schema_version).
    legacy_path = tmp_path / "legacy-nexus.sqlite"
    nexus_id = str(uuid4())
    sender = Coordinator(str(uuid4()))
    worker = Thread(str(uuid4()), "claude", str(uuid4()))
    with closing(sqlite3.connect(legacy_path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(
            """
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE endpoints (address TEXT PRIMARY KEY, handle TEXT NOT NULL UNIQUE,
                route TEXT NOT NULL, managed INTEGER NOT NULL CHECK(managed IN (0,1)));
            CREATE TABLE rooms (room_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE);
            CREATE TABLE subscriptions (room_id TEXT REFERENCES rooms(room_id),
                address TEXT REFERENCES endpoints(address), PRIMARY KEY(room_id,address));
            CREATE TABLE messages (id TEXT PRIMARY KEY, envelope TEXT NOT NULL,
                sender TEXT NOT NULL, room_id TEXT, sent_at TEXT NOT NULL,
                accepted_at TEXT NOT NULL, topic TEXT);
            CREATE TABLE deliveries (message_id TEXT REFERENCES messages(id),
                recipient TEXT REFERENCES endpoints(address), state TEXT NOT NULL,
                reason TEXT NOT NULL, attempt TEXT, transmitting INTEGER NOT NULL DEFAULT 0,
                cancel_reason TEXT, updated_at TEXT NOT NULL, bounce_id TEXT,
                PRIMARY KEY(message_id,recipient));
            CREATE TABLE evidence (sequence INTEGER PRIMARY KEY, message_id TEXT NOT NULL,
                recipient TEXT NOT NULL, observed_at TEXT NOT NULL, observation TEXT NOT NULL);
            """
        )
        db.execute("PRAGMA application_id=0x464F4C32")
        db.executemany(
            "INSERT INTO metadata VALUES (?,?)", (("nexus_id", nexus_id), ("name", "old"))
        )
        db.commit()

    store = Store.open(legacy_path)
    assert store.retention() == {
        "nexus_id": nexus_id,
        "retain_days": 30,
        "max_bytes": 2_000_000_000,
    }, "SHIPPED_DEFAULTS_NOT_ACTIVE"
    store.register(sender, "sender")
    store.register(worker, "worker", {"cwd": str(tmp_path)})

    kept = store.prepare(sender, worker, "kept recent")
    expired = store.prepare(sender, worker, "old expired")
    active = store.prepare(sender, worker, "old but in flight")
    for env in (kept, expired, active):
        store.accept(env)
    _set_accepted_at(store, kept.id, "2026-12-10T00:00:00.000000Z")
    _set_accepted_at(store, expired.id, "2026-01-01T00:00:00.000000Z")
    _set_accepted_at(store, active.id, "2026-01-01T00:00:00.000000Z")

    # Reserve active so it is in_flight and must be protected during migration retention.
    with closing(sqlite3.connect(legacy_path)) as db:
        db.execute(
            "UPDATE deliveries SET state='in_flight', attempt='att-live', transmitting=1 "
            "WHERE message_id=?",
            (active.id,),
        )
        # Seed 15 bloated legacy evidence rows (20 KB each + changing observed_at + initial_result).
        raw_blob = {"transcript_tail": "b" * 20000}
        worker_key = json.dumps(worker.as_dict(), sort_keys=True, separators=(",", ":"))
        for i in range(14):
            obs = {
                "message_id": kept.id,
                "recipient": worker.as_dict(),
                "source": "native-executor",
                "detail": "input-evidence-unresolved",
                "outcome": "uncertain",
                "attempt": "att-kept",
                "harness": {
                    "protocol": "harness.v1",
                    "operation": "reconcile",
                    "status": "uncertain",
                    "dispatch": "possible",
                    "cleanup": "ok",
                    "reason": "input-evidence-unresolved",
                    "observed_at": f"2026-12-10T00:00:{i:02d}Z",
                    "data": raw_blob,
                    "evidence": [],
                    "consumer_process": {"returncode": 0, "cleanup": "ok", "reason": None},
                },
            }
            db.execute(
                "INSERT INTO evidence(message_id,recipient,observed_at,observation) "
                "VALUES (?,?,?,?)",
                (kept.id, worker_key, f"2026-12-10T00:00:{i:02d}.000000Z", json.dumps(obs)),
            )
        final_obs = {
            "message_id": kept.id,
            "recipient": worker.as_dict(),
            "source": "native-executor",
            "detail": "Exact native user-input evidence",
            "outcome": "delivered",
            "attempt": "att-kept",
            "native_item_id": "item-99",
            "fingerprint": "a" * 64,
            "initial_result": {"outcome": "uncertain", "evidence": {"harness": {"data": raw_blob}}},
            "harness": {
                "operation": "reconcile",
                "status": "ok",
                "dispatch": "confirmed",
                "cleanup": "ok",
                "observed_at": "2026-12-10T00:05:00Z",
                "data": raw_blob,
            },
        }
        db.execute(
            "INSERT INTO evidence(message_id,recipient,observed_at,observation) VALUES (?,?,?,?)",
            (kept.id, worker_key, "2026-12-10T00:05:00.000000Z", json.dumps(final_obs)),
        )
        db.commit()

    report = store.migrate(now=datetime(2026, 12, 13, 12, 0, 0, tzinfo=UTC), apply_retention=True)
    assert (
        report["migrated"] is True
        and report["compacted_evidence_rows"] >= 2
        and report["deduped_evidence_rows"] == 13
        and report["deleted_messages"] == 1
        and report["skipped_in_flight"] == 1
        and report["reclamation_busy"] is False
        and report["reclaimed_bytes"] > 200000
        and report["bytes_after"] < report["bytes_before"]
    ), "LEGACY_MIGRATION_FAILED_OR_DID_NOT_RECLAIM"

    kept_ev = store.status(kept.id)["deliveries"][0]["evidence"]
    assert (
        len(kept_ev) == 2
        and kept_ev[-1]["native_item_id"] == "item-99"
        and ("initial_result" not in kept_ev[-1] and "data" not in kept_ev[-1].get("harness", {}))
    ), "MIGRATED_EVIDENCE_LOST_RECEIPT_OR_KEPT_BLOAT"
    assert store.status(active.id)["deliveries"][0]["state"] == "in_flight"
    assert refusal_of(lambda: store.status(expired.id)) == "not-found"

    # Restart-safe idempotency: reopening and re-running migrate is a clean no-op.
    reopened = Store.open(legacy_path)
    second = reopened.migrate(now=datetime(2026, 12, 13, 12, 0, 0, tzinfo=UTC))
    assert (
        second["migrated"] is False
        and second["compacted_evidence_rows"] == 0
        and second["deduped_evidence_rows"] == 0
    ), "MIGRATION_NOT_IDEMPOTENT"

    # Explicit operator override to disable persists across reopen (never reverts to default).
    reopened.set_retention(retain_days=None, max_bytes=None)
    assert Store.open(legacy_path).retention() == {
        "nexus_id": nexus_id,
        "retain_days": None,
        "max_bytes": None,
    }, "EXPLICIT_DISABLE_LOST_ON_REOPEN"
