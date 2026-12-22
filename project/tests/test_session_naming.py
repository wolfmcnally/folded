"""Native session names follow Folded handles: one bounded rename, honest separate outcomes."""

import json
import sqlite3
import time
from uuid import uuid4

import pytest

import folded.client
import folded.service
import folded.vendor
from folded.client import PROBE_RPC_TIMEOUT, Client, RpcUnavailable
from folded.machine import Machine
from folded.model import Coordinator, DeliveryError, Envelope, Thread
from folded.service import Service
from folded.vendor import ADOPTION_WAIT, rename_deadline

ENDPOINT = "unix:///private/tmp/folded-naming-test.sock"
SYNCED = {
    "dispatch": "possible",
    "cleanup": "ok",
    "data": {"rename": {"observed_match": True, "association_preserved": True}},
}


def build(tmp_path, *, qualified=True):
    machine = Machine.create(tmp_path / "machine")
    if qualified:
        profile = json.loads((machine.root / "harness.json").read_text())
        for vendor in ("claude", "codex"):
            profile["qualified_operations"][vendor].append("rename")
        (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("naming")["id"]
    codex = Thread(machine.machine_id, "codex", str(uuid4()))
    machine.store(nexus).register(
        codex, "codex-worker", {"cwd": "/work", "app_server_endpoint": ENDPOINT}, True
    )
    return machine, nexus, Service(machine), codex


@pytest.fixture
def naming(tmp_path, isolated_environment):
    machine, nexus, service, codex = build(tmp_path)
    harness = isolated_environment.harness
    return machine, nexus, service, codex, harness / "control.json", harness / "requests.jsonl"


def requests(journal):
    return (
        [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
    )


def renames(journal):
    return [r for r in requests(journal) if r["operation"] == "rename"]


def refusal(service, operation, arguments, nexus):
    """The Folded refusal reason, or None when the call was accepted."""
    try:
        service.call(operation, arguments, nexus)
    except DeliveryError as exc:
        return exc.reason
    return None


def answer(control, response):
    control.write_text(json.dumps({"response": response}))


def seed(machine, nexus, target):
    """A protected baseline: an accepted message with its pending delivery, and a native attempt."""
    store = machine.store(nexus)
    sender = Coordinator(str(uuid4()))
    store.register(sender, "seed-" + sender.endpoint_id[:8])
    store.accept(Envelope.new(nexus, sender, target, "Already accepted synthetic work."))
    machine.prepare_attempt(nexus, target.as_dict(), str(uuid4()), "Folded delivery\n{}")


def records(machine, nexus, service):
    with sqlite3.connect(machine.nexus(nexus)["path"]) as db:
        nexus_rows = [
            db.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall()
            for t in ("messages", "deliveries", "evidence")
        ]
    with sqlite3.connect(machine.root / "machine.sqlite") as db:
        machine_rows = [
            db.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall()
            for t in ("attempts", "outbox")
        ]
    addresses = [row["address"] for row in machine.store(nexus).participants()]
    return addresses, machine.workers(), service.native.launch_attempts(), nexus_rows, machine_rows


def test_register_and_rename_set_the_native_name_to_the_handle_once(naming):
    machine, nexus, service, codex, control, journal = naming
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.record_worker(claude.as_dict(), {"cwd": "/work"}, "ab12cd34", "100", "created")
    answer(control, SYNCED)
    seed(machine, nexus, codex)
    before = records(machine, nexus, service)
    assert before[3][0] and before[3][1] and before[4][0], "CUSTODY_BASELINE_EMPTY"
    registered = service.call(
        "register",
        {"address": claude.as_dict(), "handle": "claude-worker", "route": {"cwd": "/work"}},
        nexus,
    )
    sent = renames(journal)
    assert registered["handle"] == "claude-worker" and registered["native_name"]["outcome"] == (
        "synchronized"
    ), "REGISTRATION_NOT_SYNCHRONIZED"
    assert len(sent) == 1 and (sent[0]["name"], sent[0]["allow_interactive"]) == (
        "claude-worker",
        True,
    ), "CLAUDE_RENAME_NOT_SENT_ONCE_WITH_HANDLE"
    assert not {"expected_identity", "require_existing_identity"} & set(sent[0]), (
        "STAMP_GUARD_SENT_TO_SHARED_REVIVAL_PATH"
    )
    renamed = service.call("rename", {"address": claude.as_dict(), "handle": "reviewer"}, nexus)
    assert renamed["native_name"]["requested_name"] == "reviewer" and [
        r["name"] for r in renames(journal)
    ] == ["claude-worker", "reviewer"], "HANDLE_RENAME_NOT_SYNCHRONIZED"
    answer(control, {"data": {"rename": {"no_op": True, "association_preserved": True}}})
    synced = service.call("session.name_sync", {"value": "codex-worker"}, nexus)
    codex_sent = renames(journal)[-1]
    assert synced["native_name"]["outcome"] == "synchronized" and synced["handle"] == (
        "codex-worker"
    ), "NO_OP_NOT_SYNCHRONIZED"
    assert {"allow_interactive", "expected_identity"}.isdisjoint(codex_sent) and codex_sent[
        "target"
    ]["endpoint"] == ENDPOINT, "CODEX_RENAME_CARRIED_CLAUDE_FIELDS"
    after = records(machine, nexus, service)
    assert before[1:] == after[1:] and all(a in after[0] for a in before[0]), (
        "NAMING_CHANGED_CUSTODY"
    )


def test_unqualified_rename_commits_the_handle_without_a_harness_call(
    tmp_path, isolated_environment
):
    machine, nexus, service, codex = build(tmp_path, qualified=False)
    journal = isolated_environment.harness / "requests.jsonl"
    result = service.call("rename", {"address": codex.as_dict(), "handle": "renamed"}, nexus)
    assert not renames(journal), "UNQUALIFIED_RENAME_REACHED_HARNESS"
    assert (result["handle"], result["native_name"]["outcome"]) == ("renamed", "unsupported"), (
        "UNQUALIFIED_RENAME_NOT_UNSUPPORTED"
    )
    assert {"address": codex.as_dict(), "handle": "renamed"}.items() <= next(
        (p for p in machine.store(nexus).participants() if p["address"] == codex.as_dict()), {}
    ).items(), "HANDLE_NOT_COMMITTED"


def test_refused_busy_and_uncertain_renames_keep_the_committed_handle(naming, monkeypatch):
    machine, nexus, service, codex, control, journal = naming
    seed(machine, nexus, codex)
    before = records(machine, nexus, service)
    answer(control, {"status": "unavailable", "reason": "native-session-not-loaded"})
    result = service.call("rename", {"address": codex.as_dict(), "handle": "second"}, nexus)
    assert (result["handle"], result["native_name"]["outcome"]) == ("second", "failed"), (
        "REFUSAL_NOT_FAILED"
    )
    answer(control, {"dispatch": "possible", "data": {"rename": {"acknowledged": True}}})
    result = service.call("session.name_sync", {"value": "second"}, nexus)
    assert result["native_name"]["outcome"] == "uncertain", "ACKNOWLEDGMENT_CLAIMED_SYNCHRONIZED"
    monkeypatch.setattr(folded.vendor, "CLEANUP_MARGIN", 0.3)
    control.write_text(json.dumps({"sleep": 2, "response": SYNCED}))
    calls = len(renames(journal))
    result = service.call("session.name_sync", {"value": "second", "timeout_seconds": 0.5}, nexus)
    assert result["native_name"]["outcome"] == "uncertain" and len(renames(journal)) == calls + 1, (
        "TIMED_OUT_RENAME_NOT_UNCERTAIN_ONCE"
    )
    monkeypatch.setattr(folded.vendor, "LOCK_WAIT", 0.2)
    lock = service.native._lock(codex)
    lock.acquire()
    try:
        calls = len(renames(journal))
        result = service.call("rename", {"address": codex.as_dict(), "handle": "third"}, nexus)
    finally:
        lock.release()
    assert (result["handle"], result["native_name"]["result"]["reason"]) == (
        "third",
        "session-busy",
    ) and len(renames(journal)) == calls, "BUSY_SESSION_REACHED_HARNESS"
    monkeypatch.setattr(folded.vendor, "LOCK_WAIT", 10.0)
    monkeypatch.setattr(folded.service, "LOOKUP_WAIT", 0.2)
    original_host_call = service._host_call

    def slow(*args, **kwargs):
        time.sleep(0.4)
        return original_host_call(*args, **kwargs)

    monkeypatch.setattr(service, "_host_call", slow)
    calls = len(renames(journal))
    result = service.call("session.name_sync", {"value": "third"}, nexus)["native_name"]
    assert (result["outcome"], result["result"]["reason"], len(renames(journal))) == (
        "failed",
        "control-deadline",
        calls,
    ), "LATE_LOOKUP_REACHED_HARNESS"
    monkeypatch.setattr(service, "_host_call", original_host_call)
    answer(control, {"dispatch": "possible", "cleanup": "ok", "data": {"rename": "unreadable"}})
    result = service.call("rename", {"address": codex.as_dict(), "handle": "fourth"}, nexus)
    assert (result["handle"], result["native_name"]["outcome"], len(renames(journal))) == (
        "fourth",
        "uncertain",
        calls + 1,
    ), "MALFORMED_RENAME_RESULT_NOT_UNCERTAIN"
    assert before[1:] == records(machine, nexus, service)[1:], "NAMING_FAILURE_CHANGED_CUSTODY"


def test_superseded_handles_never_name_a_stale_value(naming, monkeypatch):
    machine, nexus, service, codex, control, journal = naming
    answer(control, SYNCED)
    stale = service.call(
        "native.rename", {"address": codex.as_dict(), "expected_handle": "older"}, nexus
    )
    assert (stale["outcome"], stale["requested_name"]) == ("superseded", "codex-worker") and not (
        renames(journal)
    ), "STALE_HANDLE_REACHED_HARNESS"
    original = service.native.vendor.control

    def moving(*args, **kwargs):
        machine.store(nexus).rename(codex.as_dict(), "moved")
        return original(*args, **kwargs)

    monkeypatch.setattr(service.native.vendor, "control", moving)
    result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"]
    assert (result["outcome"], result["post_check"], result["result"]["cleanup"]) == (
        "superseded",
        "changed",
        "ok",
    ) and len(renames(journal)) == 1, "MOVED_HANDLE_NOT_SUPERSEDED"


def test_cross_nexus_conflicts_refuse_and_the_check_is_point_in_time(naming, monkeypatch):
    machine, nexus, service, codex, control, journal = naming
    answer(control, SYNCED)
    other = machine.host("other")["id"]
    route = {"cwd": "/work", "app_server_endpoint": ENDPOINT}
    machine.store(other).register(codex, "codex-worker", route, True)
    assert (
        service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"][
            "outcome"
        ]
        == "synchronized"
    ), "SAME_HANDLE_REPORTED_AS_CONFLICT"
    machine.store(other).rename(codex.as_dict(), "elsewhere")
    calls = len(renames(journal))
    result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"]
    assert (result["outcome"], result.get("conflicts")) == (
        "conflict",
        [{"nexus_id": other, "handle": "elsewhere"}],
    ) and len(renames(journal)) == calls, "CONFLICT_NOT_REFUSED_BEFORE_HARNESS"
    original_host_call = service._host_call

    def unreachable(target, *args, **kwargs):
        if target == other:
            raise DeliveryError("unavailable", "host down")
        return original_host_call(target, *args, **kwargs)

    monkeypatch.setattr(service, "_host_call", unreachable)
    result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"]
    assert (result["outcome"], result["result"]["reason"]) == (
        "conflict",
        "name-conflict-unknown",
    ), "UNCHECKABLE_NEXUS_NOT_CONFLICT_UNKNOWN"
    monkeypatch.setattr(service, "_host_call", original_host_call)

    third = Thread(machine.machine_id, "codex", str(uuid4()))
    machine.store(nexus).register(third, "alpha", route, True)
    original = service.native.vendor.control

    def interleaved(*args, **kwargs):
        machine.store(other).register(third, "beta", route, True)
        return original(*args, **kwargs)

    monkeypatch.setattr(service.native.vendor, "control", interleaved)
    calls = len(renames(journal))
    first = service.call("session.name_sync", {"value": "alpha"}, nexus)["native_name"]
    monkeypatch.setattr(service.native.vendor, "control", original)
    second = service.call("session.name_sync", {"value": "beta"}, other)["native_name"]
    assert (first["outcome"], second["outcome"], len(renames(journal))) == (
        "synchronized",
        "conflict",
        calls + 1,
    ), "INTERLEAVED_REGISTRATION_NOT_REPORTED_BY_LATER_SYNC"


def test_unknown_post_check_and_lost_replies_keep_their_meaning(naming, monkeypatch):
    machine, nexus, service, codex, control, journal = naming
    original_host_call = service._host_call
    lookups = []

    def failing_after_call(target, operation, arguments, **kwargs):
        lookups.append(target)
        if len(lookups) > 1:
            raise DeliveryError("unavailable", "host down")
        return original_host_call(target, operation, arguments, **kwargs)

    monkeypatch.setattr(service, "_host_call", failing_after_call)
    answer(control, {"data": {"rename": {"no_op": True, "association_preserved": True}}})
    result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"]
    assert (result["outcome"], result["post_check"]) == ("synchronized", "unknown"), (
        "NO_OP_WITH_UNKNOWN_POST_CHECK_MISREPORTED"
    )
    lookups.clear()
    answer(control, {"status": "uncertain", "dispatch": "possible", "cleanup": "unknown"})
    result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)["native_name"]
    assert (result["outcome"], result["post_check"]) == ("uncertain", "unknown"), (
        "UNCERTAIN_WITH_UNKNOWN_POST_CHECK_MISREPORTED"
    )
    monkeypatch.setattr(service, "_host_call", original_host_call)

    remote = str(uuid4())
    machine.bind_node(nexus, remote, "https://satellite.invalid:8443")
    far = Thread(remote, "codex", str(uuid4()))
    machine.store(nexus).register(
        far, "far-codex", {"cwd": "/work", "app_server_endpoint": ENDPOINT}, True
    )
    answer(control, SYNCED)
    seen = []

    def lost(url, operation, arguments, nexus_id, *, timeout=30):
        seen.append((operation, timeout))
        if operation == "native.rename":
            Service.call(service, operation, {**arguments, "address": codex.as_dict()}, nexus_id)
        elif operation == "session.name_sync":
            Service.call(service, operation, arguments, nexus_id)
        raise RpcUnavailable("reply lost", may_have_sent=True)

    monkeypatch.setattr(folded.service, "rpc", lost)
    calls = len(renames(journal))
    result = service.call(
        "session.name_sync", {"value": "far-codex", "timeout_seconds": 25}, nexus
    )["native_name"]
    assert (result["outcome"], result["result"]["reason"]) == ("uncertain", "rename-reply-lost"), (
        "NODE_REPLY_LOSS_NOT_UNCERTAIN"
    )
    assert seen == [("native.rename", rename_deadline(25) + 5)] and (
        len(renames(journal)) == calls + 1
    ), "NODE_RENAME_REPEATED_OR_SHORT"
    monkeypatch.setattr(folded.client, "rpc", lost)
    seen.clear()
    calls = len(renames(journal))
    result = Client(machine).call(
        "session.name_sync", {"value": "codex-worker", "timeout_seconds": 25}, nexus
    )
    assert len(renames(journal)) == calls + 1, "CLIENT_LOSS_EXECUTION_NOT_SINGLE"
    assert result["native_name"]["outcome"] == "uncertain" and seen == [
        ("session.name_sync", rename_deadline(25) + 10)
    ], "CLIENT_REPLY_LOSS_NOT_UNCERTAIN_OR_SHORT"
    for budget in (0, 25.5):
        reason = refusal(
            service,
            "session.name_sync",
            {"value": "codex-worker", "timeout_seconds": budget},
            nexus,
        )
        assert reason == "invalid-request", "OUT_OF_BOUND_BUDGET_ACCEPTED"
    assert len(renames(journal)) == calls + 1, "REFUSED_BUDGET_REACHED_HARNESS"
    timeouts = []

    def recorder(url, operation, arguments, nexus_id, *, timeout=30):
        timeouts.append((operation, timeout))
        return {}

    monkeypatch.setattr(folded.client, "rpc", recorder)
    client = Client(machine)
    client.call("register", {"address": codex.as_dict(), "handle": "x", "route": {}}, nexus)
    client.call("rename", {"address": codex.as_dict(), "handle": "x"}, nexus)
    naming_rpc = rename_deadline(10) + 5
    assert timeouts == [
        ("register", PROBE_RPC_TIMEOUT + ADOPTION_WAIT + naming_rpc + 10),
        ("rename", naming_rpc + 10),
    ], "CLIENT_REGISTRATION_TIMEOUT_SHORT"


def test_coordinators_unknown_targets_and_controls_never_rename(naming):
    machine, nexus, service, codex, control, journal = naming
    answer(control, SYNCED)
    boss = service.call(
        "coordinator.create", {"handle": "boss", "endpoint_id": str(uuid4())}, nexus
    )
    renamed = service.call("rename", {"address": boss["address"], "handle": "chief"}, nexus)
    assert renamed["native_name"]["outcome"] == "not-applicable", "COORDINATOR_RENAMED_NATIVELY"
    unknown = refusal(service, "session.name_sync", {"value": "nobody"}, nexus)
    control_rename = refusal(
        service, "session.control", {"value": "codex-worker", "operation": "rename"}, nexus
    )
    named = refusal(
        service, "session.name_sync", {"value": "codex-worker", "name": "chosen"}, nexus
    )
    assert (unknown, control_rename, named) == (
        "unknown-destination",
        "invalid-request",
        "invalid-request",
    ) and not renames(journal), "NAMING_ACCEPTED_AN_UNREGISTERED_OR_CALLER_NAMED_TARGET"


def test_session_list_reports_observed_names_beside_handles(naming):
    machine, nexus, service, codex, control, journal = naming
    answer(control, {"data": {"name": "codex-worker", "name_observed": True}})
    row = service.call("session.list", {}, nexus)["sessions"][0]
    assert (row["native"]["name"], row["name_matches_handle"]) == ("codex-worker", True), (
        "OBSERVED_NAME_NOT_PROJECTED"
    )
    answer(control, {"data": {"name": "folded-x"}})
    row = service.call("session.list", {}, nexus)["sessions"][0]
    assert row["name_matches_handle"] is None, "UNOBSERVED_NAME_COMPARED"


def test_synchronized_requires_the_native_association_preserved(naming):
    _machine, nexus, service, _codex, control, _journal = naming
    for label, rename, dispatch, outcome in [
        (
            "lost-not-started",
            {"observed_match": True, "association_preserved": False},
            "not_started",
            "failed",
        ),
        (
            "lost-possible",
            {"observed_match": True, "association_preserved": False},
            "possible",
            "uncertain",
        ),
        (
            "unknown",
            {"observed_match": True, "association_preserved": None},
            "possible",
            "uncertain",
        ),
        ("no-op-lost", {"no_op": True}, "not_started", "failed"),
        (
            "kept",
            {"observed_match": True, "association_preserved": True},
            "possible",
            "synchronized",
        ),
    ]:
        answer(control, {"dispatch": dispatch, "cleanup": "ok", "data": {"rename": rename}})
        result = service.call("session.name_sync", {"value": "codex-worker"}, nexus)
        assert result["native_name"]["outcome"] == outcome, "ASSOCIATION_OUTCOME_WRONG:" + label
