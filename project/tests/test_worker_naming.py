"""A new worker's native title and nexus handle are one unique name, reserved before any effect."""

import json
import subprocess
import threading
import time
from uuid import uuid4

import pytest

from folded.client import RpcUnavailable
from folded.machine import Machine
from folded.model import DeliveryError, Thread
from folded.native import Native
from folded.service import Service
from folded.store import Store

CLAUDE = {"model": "opus", "effort": "medium"}
CODEX = {"model": "gpt-6.1-sol", "effort": "high"}


class Producer:
    """Harness worker_name: answers a fixed sequence of names, recording each request."""

    def __init__(self, *names, source="generated"):
        self.names, self.source, self.requests = list(names), source, []

    def __call__(self, harness, cwd, project, name, *, timeout, end):
        self.requests.append({"harness": harness, "cwd": cwd, "project": project, "name": name})
        chosen = name if name is not None else self.names.pop(0)
        source = "explicit" if name is not None else self.source
        return {
            "status": "ok",
            "reason": "",
            "data": {
                "name": chosen,
                "source": source,
                "prefix": None if source == "explicit" else chosen.rsplit("-", 2)[0],
                "canonical_cwd": cwd,
            },
        }


def host(tmp_path, native):
    service = Service(native.machine, native)
    nexus = service.call("nexus.create", {"name": "naming"})["nexus_id"]
    return service, nexus


def launches(fake):
    return [call for call in fake.calls() if "--bg" in call]


def start(service, nexus, cwd, **extra):
    return service.call("worker.start", {"harness": "claude", "cwd": cwd, **CLAUDE, **extra}, nexus)


def test_generated_name_is_the_native_title_and_the_registered_handle(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-brave-otter")
    service, nexus = host(tmp_path, native)
    started = start(service, nexus, fake.route()["cwd"])
    assert started["naming"] == {
        "state": "reserved",
        "name": "work-brave-otter",
        "source": "generated",
        "prefix": "work",
        "draws": 1,
    }
    assert started["registration"] == {"state": "registered", "handle": "work-brave-otter"}
    assert launches(fake)[0][:3] == ["--bg", "--name", "work-brave-otter"], "TITLE_NOT_THE_NAME"
    endpoint = service.call("lookup", {"value": "work-brave-otter"}, nexus)
    assert endpoint["address"] == started["address"], "HANDLE_NOT_BOUND_TO_THE_NEW_WORKER"
    (record,) = native.launch_attempts()
    assert record["name"] == "work-brave-otter" and record["state"] == "created"


def test_explicit_collision_refuses_before_the_producer_or_any_launch(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    producer = Producer()
    native.vendor.worker_name = producer
    service, nexus = host(tmp_path, native)
    service.call("coordinator.create", {"handle": "taken-name"}, nexus)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"], name="taken-name")
    assert refused.value.reason == "handle-in-use"
    assert producer.requests == [] and launches(fake) == [], "EXPLICIT_COLLISION_HAD_AN_EFFECT"
    assert native.launch_attempts() == []


def test_generated_collisions_redraw_only_before_launch_and_stop_at_five(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service, nexus = host(tmp_path, native)
    service.call("coordinator.create", {"handle": "work-taken-one"}, nexus)
    native.vendor.worker_name = Producer("work-taken-one", "work-free-two")
    started = start(service, nexus, fake.route()["cwd"])
    assert started["naming"]["name"] == "work-free-two" and started["naming"]["draws"] == 2
    assert len(launches(fake)) == 1
    native.vendor.worker_name = exhausted = Producer(*["work-taken-one"] * 5)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"])
    assert refused.value.reason == "handle-in-use" and len(exhausted.requests) == 5
    assert len(launches(fake)) == 1, "AN_EXHAUSTED_DRAW_LAUNCHED"


def test_a_reservation_is_atomic_hidden_and_never_a_destination(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    service = Service(machine)
    nexus = service.call("nexus.create", {"name": "naming"})["nexus_id"]
    store = machine.store(nexus)
    barrier, outcomes = threading.Barrier(4), []

    def claim():
        other = Store.open(store.path)
        barrier.wait()
        try:
            other.reserve_handle("work-same-name", str(uuid4()))
            outcomes.append("reserved")
        except DeliveryError as exc:
            outcomes.append(exc.reason)

    workers = [threading.Thread(target=claim) for _ in range(4)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    assert sorted(outcomes) == ["handle-in-use"] * 3 + ["reserved"], outcomes
    assert service.call("participants", {}, nexus)["participants"] == [], "RESERVATION_LISTED"
    with pytest.raises(DeliveryError) as refused:
        service.call("lookup", {"value": "work-same-name"}, nexus)
    assert refused.value.reason == "handle-in-use", "RESERVATION_RESOLVED_AS_A_DESTINATION"


def test_an_unqualified_node_refuses_naming_before_the_launch_fence(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service, nexus = host(tmp_path, native)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"])
    assert refused.value.reason == "component-unqualified", refused.value
    assert launches(fake) == [] and native.launch_attempts() == []
    unregistered = start(service, nexus, fake.route()["cwd"], register=False)
    assert unregistered["name"].startswith("folded-launch-")
    assert unregistered["naming"]["source"] == "unqualified-default", "FALLBACK_NOT_REPORTED"
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"], register=False, name="alpha-one")
    assert refused.value.reason == "component-unqualified", "REQUESTED_NAME_SILENTLY_DROPPED"
    assert len(launches(fake)) == 1


@pytest.mark.parametrize("returned", ["beta-two", "Alpha-One"])
def test_a_substituted_explicit_name_refuses_before_any_reservation(
    tmp_path, fake_claude, returned
):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    producer = Producer()

    def substitute(harness, cwd, project, name, **kwargs):
        result = producer(harness, cwd, project, name, **kwargs)
        result["data"]["name"] = returned
        return result

    native.vendor.worker_name = substitute
    service, nexus = host(tmp_path, native)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"], name="alpha-one")
    assert refused.value.reason == "integrity-conflict", "SUBSTITUTED_NAME_ACCEPTED"
    assert launches(fake) == [] and not machine_has(service, nexus, returned)
    assert not machine_has(service, nexus, "alpha-one"), "REFUSED_NAME_STAYED_RESERVED"


def machine_has(service, nexus, handle):
    return service.machine.store(nexus).handle_taken(handle)


@pytest.mark.parametrize("prior", ["listed-before-launch", "stale-start-stamp"])
def test_a_pre_existing_row_never_attests_a_named_launch(tmp_path, prior):
    """The CLI reports the short id of a session that already carries the requested title.
    Listed before the launch, or appearing only afterwards with an older start stamp, it is
    not this launch's session."""
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    old = {
        "id": "abcdef12",
        "sessionId": str(uuid4()),
        "cwd": str(tmp_path),
        "kind": "background",
        "startedAt": time.time_ns() // 1_000_000 - 60_000,
        "pid": 100001,
        "name": "work-brave-otter",
    }
    reads = []

    def cli(args, cwd, deadline):
        if args[0] == "--bg":
            return subprocess.CompletedProcess(args, 0, "backgrounded · abcdef12", "")
        reads.append(args)
        before = len(reads) == 1
        rows = [old] if prior == "listed-before-launch" or not before else []
        return subprocess.CompletedProcess(args, 0, json.dumps(rows), "")

    native._claude = cli
    with pytest.raises(DeliveryError, match="identity is unconfirmed"):
        native.start(
            "claude", str(tmp_path), {}, "", CLAUDE, name="work-brave-otter", reservation=None
        )
    assert machine.workers() == [], "PRE_EXISTING_ROW_BECAME_OWNED"
    assert native.launch_attempts()[0]["state"] == "unconfirmed"


def test_a_lost_launch_reply_keeps_the_name_and_never_relaunches(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-lost-reply", "work-not-sent")
    service, nexus = host(tmp_path, native)
    real, calls = service._on_worker_machine, []

    def remote(nexus_id, target, operation, args, timeout):
        if operation != "native.start":
            return real(nexus_id, target, operation, args, timeout)
        calls.append(args["reservation"])
        if len(calls) == 1:
            real(nexus_id, target, operation, args, timeout)
            raise RpcUnavailable("reply lost", may_have_sent=True)
        raise RpcUnavailable("connect refused", may_have_sent=False)

    service._on_worker_machine = remote
    pending = start(service, nexus, fake.route()["cwd"])
    assert pending["creation"]["state"] == "uncertain"
    assert pending["registration"] == {"state": "not-attempted"}
    assert machine_has(service, nexus, "work-lost-reply"), "UNCERTAIN_LAUNCH_RELEASED_ITS_NAME"
    assert len(calls) == 1 and len(launches(fake)) == 1, "LOST_REPLY_WAS_RETRIED"
    with pytest.raises(DeliveryError, match="nothing ran"):
        start(service, nexus, fake.route()["cwd"])
    assert not machine_has(service, nexus, "work-not-sent"), "UNSENT_LAUNCH_KEPT_ITS_NAME"


def test_a_reservation_executes_at_most_once_on_its_machine(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service = Service(native.machine, native)
    execution = {
        "harness": "claude",
        "cwd": fake.route()["cwd"],
        "name": "work-once-only",
        "reservation": str(uuid4()),
        **CLAUDE,
    }
    first = service.call("native.start", execution)
    second = service.call("native.start", execution)
    assert first["state"] == "created"
    assert second["state"] == "not-started" and second["reason"] == "stale-attempt"
    assert len(launches(fake)) == 1, "A_RESERVATION_LAUNCHED_TWICE"


def test_codex_title_failure_after_creation_keeps_the_created_thread(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    fake_codex.refuse = {"thread/name/set"}
    route = {"app_server_endpoint": fake_codex.endpoint}
    created = native.start(
        "codex", str(tmp_path), route, "review", CODEX, name="work-codex-one", reservation=None
    )
    assert created["state"] == "created" and created["title"] == "uncertain"
    assert created["input"] == "not-sent" and fake_codex.queues == [], "INPUT_SENT_UNTITLED"
    assert [w["address"] for w in machine.workers()] == [created["address"]], (
        "CREATED_THREAD_LOST_AFTER_A_TITLE_FAILURE"
    )
    fake_codex.refuse = set()
    named = native.start(
        "codex", str(tmp_path), route, "", CODEX, name="work-codex-two", reservation=None
    )
    assert named["title"] == "confirmed" and named["name"] == "work-codex-two"
    assert named["input"] == "not-requested"


def qualified(machine, isolated_environment):
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].append("worker_name")
    (machine.root / "harness.json").write_text(json.dumps(profile))


def answer(isolated_environment, data):
    control = isolated_environment.harness / "control.json"
    control.write_text(json.dumps({"response": {"data": data}}))


def test_the_pinned_artifact_request_and_reply_are_checked_exactly(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    cwd = str((tmp_path / "work").resolve())
    (tmp_path / "work").mkdir()
    with pytest.raises(DeliveryError) as refused:
        native.resolve_name("codex", cwd, None, None)
    assert refused.value.reason == "component-unqualified", "UNQUALIFIED_OPERATION_RAN"
    qualified(machine, isolated_environment)
    reply = {"name": "work-calm-heron", "source": "generated", "prefix": "work"}
    answer(isolated_environment, {**reply, "canonical_cwd": cwd})
    assert native.resolve_name("codex", cwd, "work", None) == {**reply, "cwd": cwd}
    sent = json.loads(
        (isolated_environment.harness / "requests.jsonl").read_text().splitlines()[-1]
    )
    assert (
        {k: sent[k] for k in ("operation", "target", "cwd", "project", "constraint")}
        == {
            "operation": "worker_name",
            "target": {"vendor": "codex"},
            "cwd": cwd,
            "project": "work",
            "constraint": "bus-handle",
        }
        and sent["max_bytes"] == 32768
        and "name" not in sent
    )
    for data, reason in (
        ({**reply, "canonical_cwd": "/elsewhere"}, "integrity-conflict"),
        ({**reply, "canonical_cwd": cwd, "trust": True}, "unavailable"),
        ({**reply, "name": "Work-Calm", "canonical_cwd": cwd}, "integrity-conflict"),
    ):
        answer(isolated_environment, data)
        with pytest.raises(DeliveryError) as refused:
            native.resolve_name("codex", cwd, None, None)
        assert refused.value.reason == reason, (data, refused.value)


def test_overlapping_requests_for_one_reservation_launch_once(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service = Service(native.machine, native)
    execution = {
        "harness": "claude",
        "cwd": fake.route()["cwd"],
        "name": "work-overlap-once",
        "reservation": str(uuid4()),
        **CLAUDE,
    }
    barrier, results = threading.Barrier(2), []
    claim = native.launches.claim_reservation

    def synchronized(token):
        barrier.wait(timeout=5)
        return claim(token)

    native.launches.claim_reservation = synchronized

    def run():
        results.append(service.call("native.start", execution))

    workers = [threading.Thread(target=run) for _ in range(2)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join()
    assert len(launches(fake)) == 1, "OVERLAPPING_REQUESTS_LAUNCHED_TWICE"
    assert sorted(r["state"] for r in results) == ["created", "not-started"], results


def test_execution_classifies_from_what_was_dispatched(tmp_path, fake_codex):
    native = Native(Machine.create(tmp_path / "machine"))
    service = Service(native.machine, native)
    base = {"harness": "codex", "cwd": str(tmp_path), "name": "work-codex-run", **CODEX}
    fake_codex.effective_override = {"model": "other-model"}
    refused = service.call(
        "native.start",
        {
            **base,
            "route": {"app_server_endpoint": fake_codex.endpoint},
            "reservation": str(uuid4()),
        },
    )
    assert refused["state"] == "unconfirmed", ("CREATED_THEN_REFUSED_CALLED_NOT_STARTED", refused)
    missing = service.call(
        "native.start",
        {
            **base,
            "route": {"app_server_endpoint": "unix://" + str(tmp_path / "absent.sock")},
            "reservation": str(uuid4()),
        },
    )
    assert missing["state"] == "not-started", ("UNREACHED_ENDPOINT_CALLED_UNCONFIRMED", missing)


def test_a_registered_codex_worker_keeps_its_creation_endpoint(tmp_path, fake_codex):
    native = Native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-codex-endpoint")
    service, nexus = host(tmp_path, native)
    route = {"app_server_endpoint": fake_codex.endpoint}
    started = service.call(
        "worker.start", {"harness": "codex", "cwd": str(tmp_path), "route": route, **CODEX}, nexus
    )
    assert started["registration"]["state"] == "registered", started["registration"]
    endpoint = service.call("lookup", {"value": "work-codex-endpoint"}, nexus)
    assert endpoint["route"]["app_server_endpoint"] == fake_codex.endpoint, (
        "REGISTERED_AT_ANOTHER_ENDPOINT"
    )


def test_an_unparseable_title_reply_keeps_the_created_codex_thread(
    tmp_path, fake_codex, monkeypatch
):
    from folded import native as native_module

    request = native_module.CodexConnection.request

    def garbled(self, method, params):
        if method == "thread/name/set":
            raise json.JSONDecodeError("garbled", "", 0)
        return request(self, method, params)

    monkeypatch.setattr(native_module.CodexConnection, "request", garbled)
    native = Native(Machine.create(tmp_path / "machine"))
    created = native.start(
        "codex",
        str(tmp_path),
        {"app_server_endpoint": fake_codex.endpoint},
        "review",
        CODEX,
        name="work-codex-garbled",
        reservation=None,
    )
    assert created["state"] == "created" and created["title"] == "uncertain", (
        "PARSE_FAILURE_LOST_THE_CREATED_THREAD"
    )
    assert fake_codex.queues == [], "INPUT_SENT_UNTITLED"


def test_a_registration_storage_failure_keeps_the_creation_receipt(tmp_path, fake_claude):
    import sqlite3

    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-store-fails")
    service, nexus = host(tmp_path, native)
    opened = service.machine.store

    def failing(nexus_id):
        store = opened(nexus_id)

        def register_reserved(*args):
            raise sqlite3.OperationalError("database is locked")

        store.register_reserved = register_reserved
        return store

    service.machine.store = failing
    started = start(service, nexus, fake.route()["cwd"])
    assert started["creation"]["state"] == "created" and started["address"], (
        "STORAGE_FAILURE_HID_THE_CREATION"
    )
    assert started["registration"]["state"] == "failed"
    assert machine_has(service, nexus, "work-store-fails"), "FAILED_REGISTRATION_FREED_THE_NAME"
    assert len(launches(fake)) == 1


def failing_launch(fake, native, event):
    """A real --bg launch that exits nonzero, whose `event` journal write lands then fails."""
    write = native.launches.write

    def partial(attempt_id, name, value):
        if name == event:
            write(attempt_id, name, value)
            path = native.launches.root / attempt_id / (name + ".json")
            if name == "result":
                path.chmod(0o600)
                path.write_text("{")
            raise OSError("disk went away")
        return write(attempt_id, name, value)

    native.launches.write = partial


def test_an_unreadable_receipt_after_dispatch_keeps_the_launch_unconfirmed(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service = Service(native.machine, native)
    real = native._claude

    def exits(args, cwd, deadline):
        if args[0] == "--bg":
            real(args, cwd, deadline)
            return subprocess.CompletedProcess(args, 3, "", "")
        return real(args, cwd, deadline)

    native._claude = exits
    failing_launch(fake, native, "result")
    execution = {
        "harness": "claude",
        "cwd": fake.route()["cwd"],
        "name": "work-partial-one",
        "reservation": str(uuid4()),
        **CLAUDE,
    }
    outcome = service.call("native.start", execution)
    assert outcome["state"] == "unconfirmed", ("UNREADABLE_JOURNAL_CALLED_NOT_STARTED", outcome)
    assert len(launches(fake)) == 1


def test_a_failed_dispatch_record_is_proof_nothing_ran(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    service = Service(native.machine, native)
    failing_launch(fake, native, "dispatched")
    execution = {
        "harness": "claude",
        "cwd": fake.route()["cwd"],
        "name": "work-partial-two",
        "reservation": str(uuid4()),
        **CLAUDE,
    }
    outcome = service.call("native.start", execution)
    assert outcome["state"] == "not-started", ("REFUSED_DISPATCH_CALLED_UNCONFIRMED", outcome)
    assert launches(fake) == []


def test_a_saved_codex_thread_on_the_default_endpoint_registers(tmp_path):
    service = Service(Machine.create(tmp_path / "machine"))
    nexus = service.call("nexus.create", {"name": "naming"})["nexus_id"]
    thread = Thread(service.machine.machine_id, "codex", str(uuid4()))
    route = {"cwd": str(tmp_path), "app_server_endpoint": "unix:///default.sock"}
    service._node = lambda *args, **kwargs: {
        "outcome": "ready",
        "detail": "",
        "evidence": {"harness_observation": {"data": {"exists": True, "managed": None}}},
    }
    service._resolve = lambda nexus_id, thread: {"route": route}
    assert service._creation_route(nexus, thread, route) == route, "SAVED_DEFAULT_THREAD_REFUSED"
    elsewhere = {**route, "app_server_endpoint": "unix:///other.sock"}
    with pytest.raises(DeliveryError) as refused:
        service._creation_route(nexus, thread, elsewhere)
    assert refused.value.reason == "management-unverified"


def test_worker_machine_refusals_free_the_name_only_when_nothing_ran(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-was-stopping", "work-was-refused")
    service, nexus = host(tmp_path, native)
    real = service._on_worker_machine
    reasons = ["service-stopping", "invalid-request"]

    def refusing(nexus_id, target, operation, args, timeout):
        if operation == "native.start":
            raise DeliveryError(reasons.pop(0), "refused")
        return real(nexus_id, target, operation, args, timeout)

    service._on_worker_machine = refusing
    with pytest.raises(DeliveryError, match="the name was released"):
        start(service, nexus, fake.route()["cwd"])
    assert not machine_has(service, nexus, "work-was-stopping"), "STOPPING_REFUSAL_KEPT_THE_NAME"
    pending = start(service, nexus, fake.route()["cwd"])
    assert pending["creation"]["state"] == "uncertain"
    assert machine_has(service, nexus, "work-was-refused"), "AMBIGUOUS_REFUSAL_FREED_THE_NAME"


def test_an_unregistered_worker_is_named_without_a_handle(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Producer("work-solo-heron")
    service, nexus = host(tmp_path, native)
    started = start(service, nexus, fake.route()["cwd"], register=False)
    assert started["naming"]["state"] == "unreserved" and started["name"] == "work-solo-heron"
    assert launches(fake)[0][:3] == ["--bg", "--name", "work-solo-heron"], "UNREGISTERED_UNNAMED"
    assert not machine_has(service, nexus, "work-solo-heron"), "UNREGISTERED_NAME_RESERVED"


def test_dispatch_is_reported_only_where_the_fence_keeps_a_record(tmp_path):
    native = Native(Machine.create(tmp_path / "machine"))
    unrecorded = str(uuid4())
    native.launches.write(
        unrecorded, "started", {"launch_attempt_id": unrecorded, "state": "unconfirmed"}
    )
    kept = native.launches.begin(str(tmp_path), CLAUDE, "work-kept-fence", None)
    listed = {r["launch_attempt_id"]: r for r in native.launch_attempts()}
    assert "dispatched" not in listed[unrecorded], "UNRECORDED_DISPATCH_REPORTED_AS_KNOWN"
    assert listed[kept["launch_attempt_id"]]["dispatched"] is False
    native.launches.write(kept["launch_attempt_id"], "dispatched", {"at": "now"})
    listed = {r["launch_attempt_id"]: r for r in native.launch_attempts()}
    assert listed[kept["launch_attempt_id"]]["dispatched"] is True
