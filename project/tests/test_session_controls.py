"""Existing-session controls on registered participants: exact forwarding, honest uncertainty."""

import json
import sqlite3
import time
from uuid import uuid4

import pytest

import folded.client
import folded.service
import folded.vendor
from folded.client import Client, RpcUnavailable
from folded.machine import Machine
from folded.model import DeliveryError, Envelope, Thread
from folded.service import Service
from folded.vendor import ADOPTION_WAIT, CONTROL_OPERATIONS, HarnessClient, control_deadline

ENDPOINT = "unix:///private/tmp/folded-controls-test.sock"


@pytest.fixture
def controls(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].extend(CONTROL_OPERATIONS)
    (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("controls")["id"]
    store = machine.store(nexus)
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    codex = Thread(machine.machine_id, "codex", str(uuid4()))
    store.register(claude, "claude-worker", {"cwd": "/work"})
    store.register(codex, "codex-worker", {"cwd": "/work", "app_server_endpoint": ENDPOINT}, True)
    service = Service(machine)
    service.call("coordinator.create", {"handle": "boss", "endpoint_id": str(uuid4())}, nexus)
    harness = isolated_environment.harness
    return machine, nexus, service, harness / "control.json", harness / "requests.jsonl"


def requests(journal):
    return (
        [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
    )


def rows(path, tables):
    with sqlite3.connect(path) as db:
        return {t: db.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall() for t in tables}


def custody(machine, nexus, service):
    store = machine.store(nexus)
    nexus_path = machine.nexus(nexus)["path"]
    return (
        store.participants(),
        machine.workers(),
        service.native.launch_attempts(),
        rows(nexus_path, ("messages", "deliveries", "evidence")),
        rows(machine.root / "machine.sqlite", ("attempts", "outbox")),
    )


def test_controls_forward_exactly_and_pass_results_through(controls):
    machine, nexus, service, control, journal = controls
    envelope = service.call(
        "prepare", {"sender": "boss", "to": "claude-worker", "body": "queued work"}, nexus
    )
    message_id = Envelope.from_dict(envelope).id
    service.call("accept", {"envelope": envelope, "message_id": message_id}, nexus)
    before = custody(machine, nexus, service)
    answer = {
        "status": "uncertain",
        "dispatch": "possible",
        "cleanup": "failed",
        "reason": "native-picker-unknown",
        "partial": True,
        "data": {"applied_fields": ["model"], "lifecycle": {"native_picker_may_remain_open": True}},
    }
    control.write_text(json.dumps({"response": answer}))
    result = service.call(
        "session.control",
        {
            "value": "claude-worker",
            "operation": "settings_update",
            "model": "Haiku 5.5",
            "effort": "low",
            "allow_interactive": True,
        },
        nexus,
    )
    sent = requests(journal)[-1]
    assert set(sent) == {
        "protocol",
        "operation",
        "target",
        "correlation",
        "timeout_seconds",
        "max_bytes",
        "allow_interactive",
        "model",
        "effort",
    }, "CONTROL_FORWARDED_UNADMITTED_FIELDS"
    assert (
        sent["operation"],
        sent["timeout_seconds"],
        sent["model"],
        sent["allow_interactive"],
    ) == (
        "settings_update",
        10.0,
        "Haiku 5.5",
        True,
    ), "CONTROL_FIELD_VALUES_CHANGED"
    assert {key: result.get(key) for key in answer} == answer, "CONTROL_RESULT_NOT_PASSED_THROUGH"
    assert (result.get("operation"), result.get("nexus_id")) == ("settings_update", nexus), (
        "CONTROL_RESULT_UNLABELED"
    )

    control.write_text(json.dumps({"response": {"data": {"compaction": {"terminal": "unknown"}}}}))
    status = service.call(
        "session.control",
        {
            "value": "codex-worker",
            "operation": "compact_status",
            "compaction": {"turn_id": "t1", "item_id": "i1"},
        },
        nexus,
    )
    sent = requests(journal)[-1]
    assert sent["target"].get("endpoint") == ENDPOINT, "CODEX_CONTROL_LOST_REGISTERED_ENDPOINT"
    assert "allow_interactive" not in sent and sent.get("compaction") == {
        "turn_id": "t1",
        "item_id": "i1",
    }, "CODEX_CONTROL_FIELDS_CHANGED"
    assert status["data"]["compaction"]["terminal"] == "unknown", "TERMINAL_UNKNOWN_REWRITTEN"

    control.write_text(json.dumps({"response": {}}))
    service.call("session.control", {"value": "claude-worker", "operation": "context_usage"}, nexus)
    assert "allow_interactive" not in requests(journal)[-1], "ALLOW_INTERACTIVE_ADDED_BY_FOLDED"
    assert custody(machine, nexus, service) == before, "CONTROL_CHANGED_CUSTODY_RECORDS"


REFUSALS = [
    ("unknown-target", {"value": "nobody", "operation": "context_usage"}, "unknown-destination"),
    ("coordinator-target", {"value": "boss", "operation": "context_usage"}, "invalid-request"),
    ("unknown-operation", {"value": "claude-worker", "operation": "reset"}, "invalid-request"),
    (
        "unknown-field",
        {"value": "claude-worker", "operation": "context_usage", "prompt": "x"},
        "invalid-request",
    ),
    ("empty-update", {"value": "claude-worker", "operation": "settings_update"}, "invalid-request"),
    (
        "misplaced-model",
        {"value": "claude-worker", "operation": "settings_read", "model": "x"},
        "invalid-request",
    ),
    (
        "missing-compaction",
        {"value": "claude-worker", "operation": "compact_status"},
        "invalid-request",
    ),
    (
        "wrong-compaction-keys",
        {"value": "claude-worker", "operation": "compact_status", "compaction": {"turn_id": "t"}},
        "invalid-request",
    ),
    (
        "codex-interactive",
        {"value": "codex-worker", "operation": "context_usage", "allow_interactive": True},
        "invalid-request",
    ),
    (
        "zero-budget",
        {"value": "codex-worker", "operation": "context_usage", "timeout_seconds": 0},
        "invalid-request",
    ),
    (
        "read-budget",
        {"value": "codex-worker", "operation": "settings_read", "timeout_seconds": 25.5},
        "invalid-request",
    ),
    (
        "compact-budget",
        {"value": "codex-worker", "operation": "compact", "timeout_seconds": 120.5},
        "invalid-request",
    ),
    (
        "small-max-bytes",
        {"value": "codex-worker", "operation": "compact", "max_bytes": 4096},
        "invalid-request",
    ),
]


def test_controls_refuse_malformed_requests_before_any_harness_call(controls):
    _machine, nexus, service, control, journal = controls
    control.write_text(json.dumps({"response": {}}))
    for label, args, reason in REFUSALS:
        try:
            service.call("session.control", args, nexus)
        except DeliveryError as exc:
            assert exc.reason == reason, "CONTROL_REFUSAL_REASON_CHANGED:" + label
        else:
            pytest.fail("CONTROL_NOT_REFUSED:" + label)
        assert requests(journal) == [], "REFUSED_CONTROL_REACHED_HARNESS:" + label


def test_unqualified_control_refuses_without_a_harness_call(controls):
    machine, nexus, service, control, journal = controls
    control.write_text(json.dumps({"response": {}}))
    profile = json.loads((machine.root / "harness.json").read_text())
    profile["qualified_operations"]["codex"].remove("compact")
    (machine.root / "harness.json").write_text(json.dumps(profile))
    result = service.call(
        "session.control", {"value": "codex-worker", "operation": "compact"}, nexus
    )
    assert (result["status"], result["reason"]) == (
        "unavailable",
        "harness-capability-unqualified",
    ), "UNQUALIFIED_CONTROL_NOT_REFUSED"
    assert result["dispatch"] == "not_started", "UNQUALIFIED_CONTROL_CLAIMED_DISPATCH"
    assert requests(journal) == [], "UNQUALIFIED_CONTROL_REACHED_HARNESS"


@pytest.mark.parametrize("transcript_reads", [True, False])
def test_late_replies_after_possible_mutation_stay_uncertain_once(
    controls, monkeypatch, transcript_reads
):
    machine, nexus, service, control, journal = controls
    monkeypatch.setattr(folded.vendor, "CLEANUP_MARGIN", 0.3)
    if transcript_reads:
        profile = json.loads((machine.root / "harness.json").read_text())
        profile["qualified_features"].setdefault("claude", []).append("transcript_reads")
        (machine.root / "harness.json").write_text(json.dumps(profile))
    control.write_text(json.dumps({"sleep": 2, "response": {}}))
    # With a Harness qualified for transcript reads only Claude compact types into the
    # session; without that evidence every Claude control may have written.
    read = ("unavailable", "not_started") if transcript_reads else ("uncertain", "possible")
    cases = [
        ("claude-worker", "settings_read", *read),
        ("claude-worker", "compact", "uncertain", "possible"),
        ("codex-worker", "compact", "uncertain", "possible"),
        ("codex-worker", "context_usage", "unavailable", "not_started"),
    ]
    for value, operation, status, dispatch in cases:
        calls = len(requests(journal))
        result = service.call(
            "session.control",
            {"value": value, "operation": operation, "timeout_seconds": 0.5},
            nexus,
        )
        assert (result["status"], result["dispatch"]) == (status, dispatch), (
            "LATE_CONTROL_MISCLASSIFIED: " + operation
        )
        assert len(requests(journal)) == calls + 1, "CONTROL_REPEATED_AFTER_TIMEOUT"


def test_control_response_shape_and_invalid_refusal_keep_their_meaning(controls):
    _machine, nexus, service, control, _journal = controls
    control.write_text(json.dumps({"response": {"dispatch": "confirmed"}}))
    result = service.call(
        "session.control", {"value": "codex-worker", "operation": "context_usage"}, nexus
    )
    assert result["reason"] == "harness-response-invalid", "CONTROL_CLAIMED_INPUT_RECEIPT"
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "invalid",
                    "reason": "invalid-request",
                    "target": None,
                    "correlation": None,
                    "data": {},
                },
                "exit_after_response": 2,
            }
        )
    )
    result = service.call(
        "session.control",
        {"value": "codex-worker", "operation": "settings_update", "model": "nonexistent"},
        nexus,
    )
    assert result["status"] == "invalid", "HARNESS_VALUE_REFUSAL_MISREPORTED"


def test_node_and_client_reply_loss_is_uncertain_once_with_outlasting_timeouts(
    controls, monkeypatch
):
    machine, nexus, service, control, journal = controls
    remote = str(uuid4())
    machine.bind_node(nexus, remote, "https://satellite.invalid:8443")
    store = machine.store(nexus)
    store.register(Thread(remote, "claude", str(uuid4())), "far-claude", {"cwd": "/work"})
    store.register(
        Thread(remote, "codex", str(uuid4())),
        "far-codex",
        {"cwd": "/work", "app_server_endpoint": ENDPOINT},
        True,
    )
    local = {
        harness: service.call("lookup", {"value": harness + "-worker"}, nexus)["address"]
        for harness in ("claude", "codex")
    }
    control.write_text(json.dumps({"response": {}}))
    seen = []
    sent = True

    def lost(url, operation, arguments, nexus_id, *, timeout=30):
        # The destination really executes (an isolated local stand-in for the remote session),
        # then its reply is lost after a possible send.
        seen.append((operation, timeout))
        if sent and operation == "native.control":
            harness = arguments["address"]["harness"]
            Service.call(service, operation, {**arguments, "address": local[harness]}, nexus_id)
        elif sent:
            Service.call(service, operation, arguments, nexus_id)
        raise RpcUnavailable("reply lost", may_have_sent=sent)

    monkeypatch.setattr(folded.service, "rpc", lost)
    calls = len(requests(journal))
    result = service.call(
        "session.control",
        {"value": "far-claude", "operation": "compact", "timeout_seconds": 120},
        nexus,
    )
    assert (result["status"], result["dispatch"], result["reason"]) == (
        "uncertain",
        "possible",
        "control-reply-lost",
    ), "NODE_REPLY_LOSS_NOT_UNCERTAIN"
    assert seen == [("native.control", control_deadline(120) + 5)] and seen[0][1] >= 145, (
        "NODE_CONTROL_REPEATED_OR_SHORT"
    )
    assert len(requests(journal)) == calls + 1, "NODE_LOSS_EXECUTION_NOT_SINGLE"
    result = service.call(
        "session.control", {"value": "far-codex", "operation": "context_usage"}, nexus
    )
    assert (result["status"], result["dispatch"]) == ("unavailable", "not_started"), (
        "READ_ONLY_NODE_LOSS_REPORTED_AS_POSSIBLE"
    )
    sent = False
    calls, attempts = len(requests(journal)), len(seen)
    result = service.call(
        "session.control", {"value": "far-claude", "operation": "settings_read"}, nexus
    )
    assert (result["status"], result["dispatch"]) == ("unavailable", "not_started"), (
        "CONNECT_FAILURE_REPORTED_AS_POSSIBLE"
    )
    assert (len(seen), len(requests(journal))) == (attempts + 1, calls), (
        "CONNECT_FAILURE_EXECUTED_OR_REPEATED"
    )

    monkeypatch.setattr(folded.client, "rpc", lost)
    client = Client(machine)
    sent = True
    calls, attempts = len(requests(journal)), len(seen)
    result = client.call(
        "session.control",
        {"value": "claude-worker", "operation": "compact", "timeout_seconds": 120},
        nexus,
    )
    assert (result["status"], result["dispatch"], result["reason"]) == (
        "uncertain",
        "possible",
        "control-reply-lost",
    ), "CLIENT_REPLY_LOSS_NOT_UNCERTAIN"
    assert seen[attempts:] == [("session.control", control_deadline(120) + ADOPTION_WAIT + 10)], (
        "CLIENT_TIMEOUT_SHORTER_THAN_HOST"
    )
    assert len(requests(journal)) == calls + 1, "CLIENT_LOSS_EXECUTION_NOT_SINGLE"
    sent = False
    calls, attempts = len(requests(journal)), len(seen)
    try:
        client.call("session.control", {"value": "claude-worker", "operation": "compact"}, nexus)
    except RpcUnavailable:
        pass
    else:
        pytest.fail("CLIENT_CONNECT_FAILURE_HIDDEN")
    assert (len(seen), len(requests(journal))) == (attempts + 1, calls), (
        "CLIENT_CONNECT_FAILURE_EXECUTED_OR_REPEATED"
    )


def test_late_stages_and_busy_sessions_never_start_harness(controls, monkeypatch):
    _machine, nexus, service, control, journal = controls
    # A long lookup allowance must not lengthen the lock wait past LOCK_WAIT.
    monkeypatch.setattr(folded.vendor, "LOOKUP_WAIT", 3.0)
    monkeypatch.setattr(folded.service, "LOOKUP_WAIT", 3.0)
    monkeypatch.setattr(folded.vendor, "LOCK_WAIT", 0.2)
    control.write_text(json.dumps({"response": {}}))
    thread = Thread(**service.call("lookup", {"value": "codex-worker"}, nexus)["address"])
    lock = service.native._lock(thread)
    lock.acquire()
    started = time.monotonic()
    try:
        busy = service.call(
            "session.control", {"value": "codex-worker", "operation": "compact"}, nexus
        )
    finally:
        lock.release()
    assert (busy["reason"], busy["dispatch"]) == ("session-busy", "not_started"), (
        "BUSY_SESSION_NOT_REFUSED"
    )
    assert time.monotonic() - started < 1.5, "LOCK_WAIT_NOT_CAPPED"
    assert requests(journal) == [], "BUSY_SESSION_REACHED_HARNESS"
    # A lookup past its own bound refuses even while the lock allowance still has room.
    monkeypatch.setattr(folded.vendor, "LOOKUP_WAIT", 0.2)
    monkeypatch.setattr(folded.service, "LOOKUP_WAIT", 0.2)
    monkeypatch.setattr(folded.vendor, "LOCK_WAIT", 5.0)

    lookup = service._host_call

    def late_lookup(*args, **kwargs):
        time.sleep(0.6)
        return lookup(*args, **kwargs)

    monkeypatch.setattr(service, "_host_call", late_lookup)
    late = service.call("session.control", {"value": "codex-worker", "operation": "compact"}, nexus)
    monkeypatch.setattr(service, "_host_call", lookup)
    assert late["reason"] == "control-deadline" and requests(journal) == [], (
        "CONTROL_STARTED_AFTER_LATE_LOOKUP"
    )

    monkeypatch.setattr(folded.vendor, "LOCK_WAIT", 0.2)
    preflight = HarnessClient._command

    def late_preflight(self, *args, **kwargs):
        time.sleep(0.6)
        return preflight(self, *args, **kwargs)

    monkeypatch.setattr(HarnessClient, "_command", late_preflight)
    late = service.call("session.control", {"value": "codex-worker", "operation": "compact"}, nexus)
    assert late["reason"] == "control-deadline" and requests(journal) == [], (
        "CONTROL_STARTED_AFTER_LATE_PREFLIGHT"
    )


def test_control_runs_past_the_old_native_budget_inside_its_own(controls, monkeypatch):
    _machine, nexus, service, control, _journal = controls
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.2)
    monkeypatch.setattr("folded.service.NATIVE_BUDGET", 0.2)
    monkeypatch.setattr(folded.vendor, "CLEANUP_MARGIN", 0.2)
    control.write_text(
        json.dumps({"sleep": 0.7, "response": {"data": {"compaction": {"terminal": "completed"}}}})
    )
    result = service.call(
        "session.control",
        {"value": "codex-worker", "operation": "compact", "timeout_seconds": 3},
        nexus,
    )
    assert result["status"] == "ok", "CONTROL_ABANDONED_INSIDE_BUDGET"
