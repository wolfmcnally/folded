"""Cooperative shutdown: stop gate, admitted-work drain, dispatcher stop points, process exit."""

import json
import runpy
import signal
import socket
import sqlite3
import threading
import time
from pathlib import Path
from uuid import uuid4

import pytest
import uvicorn

from folded.client import Client, rpc
from folded.machine import Machine
from folded.model import DeliveryError, Thread
from folded.service import (
    SHUTDOWN_GRACE,
    STOPPING_ALLOWED,
    Service,
    StoppingServer,
    create_app,
)

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "coordinator_demo.py"


def coordinator(client, nexus_id, handle):
    return client.call("coordinator.create", {"handle": handle}, nexus_id)["address"]


def delivery(client, nexus_id, message_id, recipient):
    return next(
        r
        for r in client.call("status", {"message_id": message_id}, nexus_id)["deliveries"]
        if r["recipient"] == recipient
    )


def dump(machine):
    """Every row of the machine database and each hosted nexus store, for before/after equality."""
    tables = {}
    paths = [("machine", machine.root / "machine.sqlite")]
    with sqlite3.connect((machine.root / "machine.sqlite").as_uri() + "?mode=ro", uri=True) as d:
        paths += [(n, Path(p)) for n, p in d.execute("select id,path from nexuses") if p]
    for name, path in paths:
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as d:
            for (table,) in d.execute("select name from sqlite_master where type='table'"):
                rows = d.execute('select * from "' + table + '"').fetchall()
                tables[name + "." + table] = sorted(map(repr, rows))
    return tables


def worker(client, nexus, fake, machine, *, hold=False):
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.live(thread.session_id, hold=hold)
    client.call(
        "register", {"address": thread.as_dict(), "handle": "worker", "route": fake.route()}, nexus
    )
    return thread


class Stopping:
    """An in-thread StoppingServer on a real socket; the test sends the exit signal itself."""

    def __init__(self, machine, native=None, *, grace=SHUTDOWN_GRACE):
        self.service = Service(machine, native)
        self.socket = socket.socket()
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen()
        self.url = "http://127.0.0.1:" + str(self.socket.getsockname()[1])
        app = create_app(self.service, polling=False, advertised_url=self.url)
        config = uvicorn.Config(
            app, log_level="critical", lifespan="on", timeout_graceful_shutdown=grace
        )
        self.server = StoppingServer(config, self.service)
        self.stopped_at = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        self.server.run(sockets=[self.socket])
        self.stopped_at = time.monotonic()

    def __enter__(self):
        self.thread.start()
        until = time.monotonic() + 5
        while not self.server.started and time.monotonic() < until:
            time.sleep(0.01)
        assert self.server.started, "STOPPING SERVER DID NOT START"
        return self

    def __exit__(self, *args):
        self.server.should_exit = True
        self.thread.join(timeout=60)
        self.socket.close()
        assert not self.thread.is_alive(), "STOPPING SERVER DID NOT EXIT"


def watch_connection_shutdown(monkeypatch, record):
    """Record when uvicorn's own connection-closing shutdown begins (after the admitted drain)."""
    base = uvicorn.Server.shutdown

    async def observed(self, sockets=None):
        record.setdefault("closing", time.monotonic())
        await base(self, sockets=sockets)

    monkeypatch.setattr(uvicorn.Server, "shutdown", observed)


def hold(service, operation, seconds, record):
    """Hold one admitted operation in flight for `seconds`, then let the real handler run."""
    original = service._call

    def held(name, arguments=None, nexus_id=None):
        if name == operation:
            record["started"] = time.monotonic()
            time.sleep(seconds)
            result = original(name, arguments, nexus_id)
            record["done"] = time.monotonic()
            return result
        return original(name, arguments, nexus_id)

    service._call = held


def test_first_signal_sets_stopping_and_gate_refuses_before_any_side_effect(
    tmp_path, fake_claude, running_service
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "stop"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        thread = worker(client, nexus, fake, machine)
        room = client.call("room.create", {"name": "ops"}, nexus)["name"]
        envelope = client.prepare(nexus, sender, "worker", "accepted before the stop")
        client.submit(envelope)
        late = client.prepare(nexus, sender, "worker", "arrives during the stop")
        signal_server = StoppingServer(uvicorn.Config(create_app(server.service)), server.service)
        signal_server.handle_exit(signal.SIGTERM, None)
        assert server.service.stopping.is_set() and signal_server.should_exit
        signal_server.handle_exit(signal.SIGINT, None)
        assert signal_server.force_exit, "SECOND SIGNAL LOST UVICORN'S FORCE EXIT"
        before, calls = dump(machine), len(fake.calls())
        refused = {
            "accept": {"envelope": late.as_dict()},
            "acknowledge": {"message_id": envelope.id, "address": thread.as_dict()},
            "native.deliver": {
                "address": thread.as_dict(),
                "attempt": str(uuid4()),
                "messages": [],
            },
            "native.control": {"address": thread.as_dict(), "control": "compact"},
            "worker.start": {
                "harness": "claude",
                "cwd": fake.route()["cwd"],
                "model": "opus",
                "effort": "medium",
            },
            "session.activity": {"participant": "worker"},
            "guide": {},
        }
        for operation, arguments in refused.items():
            with pytest.raises(DeliveryError) as failure:
                rpc(server.url, operation, arguments, nexus)
            assert failure.value.reason == "service-stopping", operation
        assert dump(machine) == before, "A REFUSED OPERATION WROTE DURABLE STATE"
        assert len(fake.calls()) == calls, "A REFUSED OPERATION STARTED A NATIVE PROCESS"
        answered = {
            "health": {},
            "nexus.list": {},
            "lookup": {"value": "worker"},
            "participants": {},
            "rooms": {},
            "members": {"room": room},
            "status": {"message_id": envelope.id},
            "inbox": {"address": thread.as_dict()},
            "history": {"to": thread.as_dict()},
            "topics": {"room": room},
        }
        for operation, arguments in answered.items():
            rpc(server.url, operation, arguments, nexus)
        assert (
            set(answered)
            == STOPPING_ALLOWED
            == frozenset(
                {"health", "nexus.list", "lookup", "participants", "rooms", "members"}
                | {"status", "inbox", "history", "topics"}
            )
        ), "THE STOPPING ALLOWLIST CHANGED WITHOUT REVIEW"
        assert dump(machine) == before


def test_tick_stops_at_probe_and_reconcile_but_finishes_a_reserved_tranche(
    tmp_path, fake_claude, running_service
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "tick"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        thread = worker(client, nexus, fake, machine)
        native = server.service.native
        probe = native.probe

        def stopping_probe(*args, **kwargs):
            server.service.stopping.set()
            return probe(*args, **kwargs)

        native.probe = stopping_probe
        first = client.prepare(nexus, sender, "worker", "probe sees the stop")
        client.submit(first)
        server.service.tick()
        copy = delivery(client, nexus, first.id, thread.as_dict())
        assert (copy["state"], copy["attempt"], len(fake.frames)) == ("pending", None, 0), (
            "DISPATCHER RESERVED AFTER THE STOP SIGNAL"
        )
        native.probe = probe
        server.service.stopping.clear()
        deliver = native.deliver

        def stopping_delivery(*args, **kwargs):
            server.service.stopping.set()
            return deliver(*args, **kwargs)

        native.deliver = stopping_delivery
        server.service.tick()
        sent = delivery(client, nexus, first.id, thread.as_dict())
        assert (len(fake.frames), sent["attempt"] is not None, sent["state"]) == (
            1,
            True,
            "uncertain",
        ), "A RESERVED TRANCHE WAS ABANDONED AT THE STOP SIGNAL"
        native.deliver = deliver
        server.service.stopping.clear()
        for _ in range(4):
            server.service._waiting.clear()
            server.service.tick()
        final = delivery(client, nexus, first.id, thread.as_dict())
        assert (final["state"], final["attempt"], len(fake.frames)) == (
            "delivered",
            sent["attempt"],
            1,
        ), "THE DRAINED TRANCHE DID NOT RECONCILE ONCE WITHOUT REPLAY"


def test_tick_starts_no_readiness_probe_after_the_stop_signal(
    tmp_path, fake_claude, running_service
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "probe"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        thread = worker(client, nexus, fake, machine)
        envelope = client.prepare(nexus, sender, "worker", "no probe after the stop")
        client.submit(envelope)
        service, probes = server.service, []
        due, probe = service._due, service.native.probe

        def stopping_due(key):
            # The stop lands after this endpoint's pending mail was found due, before its probe.
            service.stopping.set()
            return due(key)

        def counted_probe(*args, **kwargs):
            probes.append(args)
            return probe(*args, **kwargs)

        service._due, service.native.probe = stopping_due, counted_probe
        service.tick()
        assert not probes, "DISPATCHER STARTED A READINESS PROBE AFTER THE STOP SIGNAL"
        assert delivery(client, nexus, envelope.id, thread.as_dict())["attempt"] is None


def test_tick_stops_between_remote_reconcile_attempts(tmp_path, fake_claude, running_service):
    # A remote destination is not gated by the host's own stop, so only the host's per-attempt
    # check keeps it from starting another reconciliation there after the signal.
    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    remote_fake = fake_claude()
    with (
        running_service(host) as a,
        running_service(satellite, remote_fake.native(satellite)) as b,
    ):
        client = Client(host)
        nexus = client.call("nexus.create", {"name": "reconcile"})["nexus_id"]
        Client(satellite).call("nexus.join", {"url": a.url, "nexus_id": nexus})
        sender = coordinator(client, nexus, "lead")
        remote = Thread(satellite.machine_id, "claude", str(uuid4()))
        remote_fake.live(remote.session_id, hold=True)
        client.call(
            "register",
            {"address": remote.as_dict(), "handle": "remote", "route": remote_fake.route()},
            nexus,
        )
        sent = []
        for text in ["first held input", "second held input"]:
            envelope = client.prepare(nexus, sender, "remote", text)
            client.submit(envelope)
            a.service._waiting.clear()
            a.service.tick()
            sent.append(envelope.id)
            assert delivery(client, nexus, envelope.id, remote.as_dict())["state"] == "uncertain"

        def copies():
            return [
                (c["state"], c["attempt"])
                for c in (delivery(client, nexus, m, remote.as_dict()) for m in sent)
            ]

        before = copies()
        reconcile, seen = b.service.native.reconcile, []

        def stopping_reconcile(*args, **kwargs):
            seen.append(args)
            a.service.stopping.set()
            return reconcile(*args, **kwargs)

        b.service.native.reconcile = stopping_reconcile
        a.service._waiting.clear()
        a.service.tick()
        assert len(seen) == 1, "DISPATCHER STARTED ANOTHER RECONCILIATION AFTER THE STOP SIGNAL"
        assert copies() == before, "A STOP RECLASSIFIED A DELIVERY"
        assert len(remote_fake.frames) == 2, "RECONCILIATION REPLAYED NATIVE INPUT"


def test_stopping_refusal_from_a_destination_keeps_the_delivery_pending(
    tmp_path, fake_claude, running_service, monkeypatch
):
    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    local_fake, remote_fake = fake_claude(), fake_claude()
    with (
        running_service(host, local_fake.native(host)) as a,
        running_service(satellite, remote_fake.native(satellite)) as b,
    ):
        client = Client(host)
        nexus = client.call("nexus.create", {"name": "refusal"})["nexus_id"]
        Client(satellite).call("nexus.join", {"url": a.url, "nexus_id": nexus})
        sender = coordinator(client, nexus, "lead")
        local = worker(client, nexus, local_fake, host)
        remote = Thread(satellite.machine_id, "claude", str(uuid4()))
        remote_fake.live(remote.session_id)
        client.call(
            "register",
            {"address": remote.as_dict(), "handle": "remote", "route": remote_fake.route()},
            nexus,
        )
        original, current = a.service._node, {}

        def stop_destination(nexus_id, thread, operation, arguments, **kwargs):
            if operation == "native.deliver" and thread == current["thread"]:
                (b if thread.machine_id == satellite.machine_id else a).service.stopping.set()
            return original(nexus_id, thread, operation, arguments, **kwargs)

        monkeypatch.setattr(a.service, "_node", stop_destination)
        for handle, thread, fake in [
            ("remote", remote, remote_fake),
            ("worker", local, local_fake),
        ]:
            current["thread"] = thread
            envelope = client.prepare(nexus, sender, handle, "refused by a stopping destination")
            client.submit(envelope)
            a.service.stopping.clear()
            a.service.tick()
            copy = delivery(client, nexus, envelope.id, thread.as_dict())
            assert copy["state"] == "pending", (
                "A STOPPING DESTINATION'S REFUSAL BECAME " + copy["state"].upper()
            )
            assert not fake.frames, "A REFUSED DESTINATION RECEIVED NATIVE INPUT"


def test_admitted_operation_replies_over_its_connection_and_new_work_refuses(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    record, reply, late = {}, {}, {}
    grace = 1
    with Stopping(machine, grace=grace) as server:
        hold(server.service, "nexus.create", grace + 0.6, record)
        caller = threading.Thread(
            target=lambda: reply.update(
                value=rpc(server.url, "nexus.create", {"name": "held"}, timeout=30)
            )
        )
        caller.start()
        until = time.monotonic() + 5
        while "started" not in record and time.monotonic() < until:
            time.sleep(0.01)
        server.server.handle_exit(signal.SIGTERM, None)
        time.sleep(0.2)
        try:
            rpc(server.url, "nexus.create", {"name": "late"})
        except DeliveryError as exc:
            late["reason"] = exc.reason
        caller.join(timeout=30)
        server.thread.join(timeout=30)
    assert reply.get("value", {}).get("name") == "held", "ADMITTED CALL LOST ITS REPLY AT THE GRACE"
    assert late.get("reason") == "service-stopping", "NEW WORK DURING THE DRAIN WAS NOT REFUSED"
    assert record["done"] < server.stopped_at, "SERVER EXITED BEFORE THE ADMITTED CALL FINISHED"
    assert [n["name"] for n in Machine.open(machine.root).nexuses()] == ["held"]


def test_admitted_operation_finishes_after_its_caller_disconnects(tmp_path, monkeypatch):
    machine = Machine.create(tmp_path / "machine")
    record = {}
    watch_connection_shutdown(monkeypatch, record)
    grace = 1
    with Stopping(machine, grace=grace) as server:
        hold(server.service, "nexus.create", grace + 0.6, record)
        body = json.dumps(
            {"operation": "nexus.create", "arguments": {"name": "orphan"}, "nexus_id": None}
        ).encode()
        raw = socket.create_connection(server.socket.getsockname())
        raw.sendall(
            b"POST /rpc HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
            + b"Content-Length: "
            + str(len(body)).encode()
            + b"\r\n\r\n"
            + body
        )
        until = time.monotonic() + 5
        while "started" not in record and time.monotonic() < until:
            time.sleep(0.01)
        raw.close()
        server.server.handle_exit(signal.SIGTERM, None)
        server.thread.join(timeout=30)
    assert record.get("done") and record["done"] < record["closing"], (
        "SERVER BEGAN CLOSING BEFORE A DISCONNECTED CALLER'S ADMITTED OPERATION FINISHED"
    )
    assert [n["name"] for n in Machine.open(machine.root).nexuses()] == ["orphan"]
    assert server.service.admitted() == {}


def test_nested_local_call_inside_an_admitted_operation_is_not_refused(tmp_path, fake_claude):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    with Stopping(machine, fake.native(machine)) as server:
        nexus = rpc(server.url, "nexus.create", {"name": "nested"})["nexus_id"]
        thread = Thread(machine.machine_id, "claude", str(uuid4()))
        fake.live(thread.session_id)
        service, reached = server.service, {}
        sync, rename = service._sync_name, service._native_rename

        def signal_then_sync(*args, **kwargs):
            # The stop lands after `register` was admitted and before its nested native step.
            server.server.handle_exit(signal.SIGTERM, None)
            return sync(*args, **kwargs)

        def observed_rename(*args, **kwargs):
            reached["rename"] = True
            return rename(*args, **kwargs)

        service._sync_name, service._native_rename = signal_then_sync, observed_rename
        registered = rpc(
            server.url,
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        server.thread.join(timeout=30)
    assert reached.get("rename"), "THE GATE CUT A NESTED STEP OF AN ADMITTED OPERATION"
    assert "service-stopping" not in json.dumps(registered["native_name"])


def test_serve_exits_within_the_grace_while_a_request_is_still_arriving(tmp_path):
    owned_server = runpy.run_path(str(EXAMPLE))["OwnedServer"]
    machine = Machine.create(tmp_path / "machine")
    server = owned_server(machine)
    server.start()
    raw = None
    try:
        raw = socket.create_connection(("127.0.0.1", server.port))
        raw.sendall(
            b"POST /rpc HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n"
            b'Content-Length: 100\r\n\r\n{"operation"'
        )
        time.sleep(0.3)
        server.process.send_signal(signal.SIGTERM)
        try:
            server.process.wait(timeout=SHUTDOWN_GRACE + 5)
        except Exception:
            pytest.fail(
                "SERVER WAITED ON A PARTIAL REQUEST PAST THE GRACE: " + server.diagnostics()
            )
        assert f"Finished server process [{server.process.pid}]" in server.diagnostics()
    finally:
        if raw is not None:
            raw.close()
        if server.process.poll() is None:
            server.process.kill()
            server.process.wait(timeout=5)
    again = owned_server(machine)
    with again:
        assert rpc(again.url, "health")["machine_id"] == machine.machine_id, (
            "MACHINE LOCK WAS NOT RELEASED BY THE DRAINED STOP"
        )
