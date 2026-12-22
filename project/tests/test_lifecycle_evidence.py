"""Read-only lifecycle evidence and nonexecuting plans: exact binding, gating, honest bounds."""

import json
import sqlite3
import subprocess
from uuid import uuid4

import pytest

import folded.client
import folded.service
import folded.vendor
from folded.client import Client, RpcUnavailable
from folded.machine import Machine
from folded.model import DeliveryError, Envelope, Thread
from folded.service import Service
from folded.vendor import ADOPTION_WAIT, CONTROL_OPERATIONS, EVIDENCE_OPERATIONS, evidence_deadline

ENDPOINT = "unix:///private/tmp/folded-evidence-test.sock"


@pytest.fixture
def evidence(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].extend(EVIDENCE_OPERATIONS)
    (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("evidence")["id"]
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


def answer(control, **mode):
    control.write_text(json.dumps({"response": {}, **mode}))


def qualify(machine, vendor, operation, present):
    profile = json.loads((machine.root / "harness.json").read_text())
    operations = profile["qualified_operations"][vendor]
    if present and operation not in operations:
        operations.append(operation)
    if not present and operation in operations:
        operations.remove(operation)
    (machine.root / "harness.json").write_text(json.dumps(profile))


def test_activity_and_quiescence_bind_exact_registrations(evidence):
    machine, nexus, service, control, journal = evidence
    answer(control, scope_states=["idle"])
    store = machine.store(nexus)
    claude, codex = (store.lookup(h)["address"] for h in ("claude-worker", "codex-worker"))
    codex_result = service.call("session.activity", {"value": "codex-worker"}, nexus)
    codex_target = requests(journal)[-1]["target"]
    service.call("session.activity", {"value": "claude-worker"}, nexus)
    assert (
        codex_target,
        requests(journal)[-1]["target"],
        codex_result.get("handle"),
        codex_result.get("address"),
    ) == (
        {"vendor": "codex", "session_id": codex["session_id"], "endpoint": ENDPOINT},
        {"vendor": "claude", "session_id": claude["session_id"]},
        "codex-worker",
        codex,
    ), "ACTIVITY_NOT_BOUND_TO_EXACT_REGISTRATION"
    result = service.call(
        "session.quiescence", {"participants": ["codex-worker", "claude-worker"]}, nexus
    )
    sent = requests(journal)[-1]
    assert (
        [t["session_id"] for t in sent["scope"]["targets"]],
        "target" in sent,
        [m["handle"] for m in result.get("members", [])],
        result["data"].get("scope", {}).get("quiescent"),
    ) == (
        [codex["session_id"], claude["session_id"]],
        False,
        ["codex-worker", "claude-worker"],
        True,
    ), "QUIESCENCE_NOT_BOUND_TO_EXACT_MEMBERS"
    store.mark_unmanaged(codex)
    result = service.call("session.quiescence", {"registered": True}, nexus)
    members = {m["handle"]: m.get("managed") for m in result.get("members", [])}
    assert members == {"claude-worker": True, "codex-worker": False}, "REGISTERED_SCOPE_NOT_EXACT"


REFUSALS = [
    ("coordinator", "session.activity", {"value": "boss"}),
    ("unknown", "session.activity", {"value": "nobody"}),
    ("unknown-field", "session.activity", {"value": "claude-worker", "harness": "claude"}),
    ("timeout-zero", "session.activity", {"value": "claude-worker", "timeout_seconds": 0}),
    ("timeout-high", "session.activity", {"value": "claude-worker", "timeout_seconds": 25.5}),
    ("bytes-low", "machine.inventory", {"max_bytes": 8191}),
    ("bytes-high", "machine.inventory", {"max_bytes": 262145}),
    ("limit-high", "machine.inventory", {"limit": 501}),
    ("components-empty", "maintenance.release_check", {"components": []}),
    ("components-duplicate", "maintenance.release_check", {"components": ["cli", "cli"]}),
    ("components-unknown", "maintenance.release_check", {"components": ["agent"]}),
    ("no-scope", "session.quiescence", {}),
    ("empty-scope", "session.quiescence", {"participants": []}),
    ("duplicate", "session.quiescence", {"participants": ["claude-worker", "claude-worker"]}),
    ("coordinator-member", "session.quiescence", {"participants": ["boss"]}),
    ("both-scopes", "session.quiescence", {"participants": ["claude-worker"], "registered": True}),
    (
        "filter-contradiction",
        "maintenance.plan",
        {"harness": "claude", "participants": ["codex-worker"]},
    ),
    ("tiny-cap", "session.quiescence", {"registered": True, "max_bytes": 8192}),
]


def refused(service, operation, args, nexus):
    try:
        service.call(operation, args, nexus)
    except DeliveryError as exc:
        return exc.detail
    return None


def test_evidence_refuses_before_any_harness_call(evidence):
    machine, nexus, service, control, journal = evidence
    answer(control, scope_states=["idle"])
    for label, operation, args in REFUSALS:
        detail = refused(service, operation, args, nexus)
        assert (detail is not None, requests(journal)) == (True, []), (
            "REFUSED_EVIDENCE_REACHED_HARNESS:" + label
        )
    store = machine.store(nexus)
    for index in range(51):
        store.register(
            Thread(machine.machine_id, "claude", str(uuid4())), f"w{index}", {"cwd": "/w"}
        )
    store.register(Thread(str(uuid4()), "claude", str(uuid4())), "far-claude", {"cwd": "/work"})
    many = [f"w{i}" for i in range(51)]
    details = (
        refused(service, "session.quiescence", {"registered": True}, nexus),
        refused(service, "session.quiescence", {"participants": many}, nexus),
        refused(
            service, "session.quiescence", {"participants": ["claude-worker", "far-claude"]}, nexus
        ),
    )
    assert (
        all(detail is not None for detail in details),
        "one machine" in (details[2] or ""),
        requests(journal),
    ) == (True, True, []), "OVERSIZE_OR_MIXED_SCOPE_NOT_REFUSED"


def test_evidence_gates_every_required_vendor_operation(evidence):
    machine, nexus, service, control, journal = evidence
    answer(control)
    qualify(machine, "codex", "release_check", False)
    for label, operation, args in [
        ("vendorless-release", "maintenance.release_check", {}),
        ("vendorless-plan", "maintenance.plan", {}),
        ("codex-plan-cli", "maintenance.plan", {"harness": "codex"}),
    ]:
        result = service.call(operation, args, nexus)
        assert (result["reason"], requests(journal)) == ("harness-capability-unqualified", []), (
            "UNGATED:" + label
        )
    plans = [
        service.call("maintenance.plan", {"harness": "claude"}, nexus)["reason"],
        service.call("maintenance.plan", {"harness": "codex", "components": ["daemon"]}, nexus)[
            "reason"
        ],
    ]
    service.call("machine.inventory", {}, nexus)
    sent = requests(journal)
    assert (plans, [r["operation"] for r in sent], "target" in sent[-1]) == (
        ["observed", "observed"],
        ["maintenance_plan", "maintenance_plan", "inventory"],
        False,
    ), "QUALIFIED_EVIDENCE_NOT_RUN_EXACTLY"
    qualify(machine, "codex", "quiescence", False)
    result = service.call("session.quiescence", {"participants": ["codex-worker"]}, nexus)
    assert (result["reason"], len(requests(journal))) == ("harness-capability-unqualified", 3), (
        "MEMBER_VENDOR_UNGATED"
    )
    result = service.call(
        "maintenance.plan",
        {"harness": "codex", "components": ["daemon"], "participants": ["codex-worker"]},
        nexus,
    )
    assert (result["reason"], len(requests(journal))) == ("harness-capability-unqualified", 3), (
        "SCOPED_PLAN_MEMBER_UNGATED"
    )


def test_scope_reply_must_match_sent_targets(evidence):
    machine, nexus, service, control, journal = evidence
    scope = {"participants": ["codex-worker", "claude-worker"]}
    for label, mode in [
        ("swapped", {"swap_members": True}),
        ("digest", {"bad_digest": True}),
        ("short", {"short_members": True}),
        ("false-positive", {"scope_states": ["idle", "unknown"], "quiescent": True}),
    ]:
        answer(control, **{"scope_states": ["idle"], **mode})
        result = service.call("session.quiescence", scope, nexus)
        assert (result["status"], result["reason"]) == (
            "unavailable",
            "harness-response-invalid",
        ), "SCOPE_REPLY_NOT_BOUND:" + label
    answer(control, scope_states=["idle"], limit_summary=True)
    summary = service.call("session.quiescence", scope, nexus)
    # A plan keeps its sampled idle scope while its release part is legitimately partial.
    answer(
        control,
        scope_states=["idle"],
        response={"status": "unavailable", "partial": True, "reason": "release-incomplete"},
    )
    plan = service.call("maintenance.plan", scope, nexus)
    quiescence = service.call("session.quiescence", scope, nexus)
    assert (
        summary["data"].get("scope", {}).get("quiescent", "absent"),
        plan["status"],
        plan["data"].get("scope", {}).get("quiescent"),
        quiescence["reason"],
    ) == (None, "unavailable", True, "harness-response-invalid"), (
        "SCOPE_POSITIVE_NOT_BOUND_PER_OPERATION"
    )


def test_evidence_bounds_the_whole_returned_wrapper(evidence):
    machine, nexus, service, control, journal = evidence
    answer(control, scope_states=["idle"], pad_data=True)
    result = service.call("session.quiescence", {"registered": True, "max_bytes": 12000}, nexus)
    assert (
        len(json.dumps(result, separators=(",", ":")).encode()) <= 12000,
        requests(journal)[-1]["max_bytes"] < 12000,
        result["reason"],
    ) == (True, True, "observed"), "WRAPPER_NOT_BOUNDED"
    answer(control, scope_states=["idle"], ignore_max_bytes=True, pad_data=True)
    result = service.call("session.quiescence", {"registered": True, "max_bytes": 12000}, nexus)
    assert (result["reason"], result["data"], "members" in result) == (
        "folded-response-limit",
        {},
        False,
    ), "OVERSIZE_REPLY_NOT_REPLACED"


def test_remote_evidence_routes_with_outlasting_timeouts(evidence, monkeypatch):
    machine, nexus, service, control, journal = evidence
    answer(control, scope_states=["idle"])
    remote = str(uuid4())
    machine.bind_node(nexus, remote, "https://satellite.invalid:8443")
    store = machine.store(nexus)
    store.register(Thread(remote, "claude", str(uuid4())), "far-claude", {"cwd": "/work"})
    far = store.lookup("far-claude")["address"]
    seen = []

    def node(url, operation, arguments, nexus_id, *, timeout=30):
        seen.append((operation, arguments.get("members"), timeout))
        raise RpcUnavailable("satellite offline", may_have_sent=False)

    monkeypatch.setattr(folded.service, "rpc", node)
    for args in (
        {"participants": ["far-claude"], "timeout_seconds": 25},
        {"registered": True, "machine_id": remote, "timeout_seconds": 25},
    ):
        with pytest.raises(RpcUnavailable):
            service.call("session.quiescence", args, nexus)
    assert seen == [("native.quiescence", [far], evidence_deadline(25) + 5)] * 2, (
        "NODE_ROUTE_OR_TIMEOUT_WRONG"
    )
    calls = []

    def client_rpc(url, operation, arguments, nexus_id, *, timeout=30):
        calls.append((arguments.get("machine_id"), timeout))
        return {}

    monkeypatch.setattr(folded.client, "rpc", client_rpc)
    client = Client(machine)
    client.call("session.quiescence", {"registered": True, "timeout_seconds": 25}, nexus)
    client.call("session.quiescence", {"participants": ["far-claude"]}, nexus)
    client.call("session.activity", {"value": "far-claude"}, nexus)
    assert (calls, requests(journal)) == (
        [
            (machine.machine_id, evidence_deadline(25) + 10),
            (None, evidence_deadline(10) + 10),
            (None, evidence_deadline(10) + ADOPTION_WAIT + 10),
        ],
        [],
    ), "CLIENT_DEFAULTS_OR_TIMEOUT_WRONG"


def rows(path, tables):
    with sqlite3.connect(path) as db:
        return {t: db.execute(f'SELECT * FROM "{t}" ORDER BY rowid').fetchall() for t in tables}


def test_evidence_leaves_delivery_state_and_other_paths_untouched(evidence):
    machine, nexus, service, control, journal = evidence
    envelope = service.call(
        "prepare", {"sender": "boss", "to": "claude-worker", "body": "queued work"}, nexus
    )
    service.call(
        "accept", {"envelope": envelope, "message_id": Envelope.from_dict(envelope).id}, nexus
    )
    nexus_path = machine.nexus(nexus)["path"]

    def state():
        return (
            machine.store(nexus).participants(),
            machine.workers(),
            rows(nexus_path, ("messages", "deliveries", "evidence")),
            rows(machine.root / "machine.sqlite", ("attempts", "outbox")),
        )

    before = state()
    answer(control, scope_states=["idle"])
    service.call("session.activity", {"value": "claude-worker"}, nexus)
    service.call("session.quiescence", {"registered": True}, nexus)
    service.call("machine.inventory", {}, nexus)
    service.call("maintenance.plan", {"harness": "claude", "components": ["cli"]}, nexus)
    assert (state() == before, [r["operation"] for r in requests(journal)]) == (
        True,
        ["activity", "quiescence", "inventory", "maintenance_plan"],
    ), "EVIDENCE_CHANGED_STATE_OR_ISSUED_ANOTHER_OPERATION"


def test_harness_argv_is_rpc_only(evidence, monkeypatch):
    machine, nexus, service, control, journal = evidence
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].extend([*CONTROL_OPERATIONS, "sessions", "rename"])
        profile["qualified_features"].setdefault(vendor, []).append("keyset_sessions")
    (machine.root / "harness.json").write_text(json.dumps(profile))
    answer(control, scope_states=["idle"])
    spawned = []
    real = subprocess.Popen

    def record(command, *args, **kwargs):
        spawned.append([str(part) for part in command])
        return real(command, *args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", record)
    from pathlib import Path

    from folded.vendor import HARNESS_CALL_PATH

    harness_parts = {profile["python"], profile["root"], str(HARNESS_CALL_PATH)}
    child_only = [
        profile["python"],
        "-I",
        str(HARNESS_CALL_PATH),
        str(Path(profile["root"]).resolve()),
    ]
    for operation, args in [
        ("session.activity", {"value": "codex-worker"}),
        ("session.quiescence", {"registered": True}),
        ("machine.inventory", {}),
        ("maintenance.release_check", {"harness": "claude"}),
        ("maintenance.plan", {"harness": "claude"}),
        ("session.control", {"value": "codex-worker", "operation": "context_usage"}),
        ("session.trace", {"value": "codex-worker"}),
        ("session.snapshot", {"value": "codex-worker"}),
        ("session.list", {}),
        ("session.discover", {"harness": "claude", "all": True}),
        ("session.name_sync", {"value": "codex-worker"}),
    ]:
        before = len(spawned)
        service.call(operation, args, nexus)
        commands = spawned[before:]
        harness = [c for c in commands if harness_parts & set(c)]
        others = [c for c in commands if not harness_parts & set(c)]
        assert (
            bool(harness),
            all(c == child_only for c in harness),
            all(c[0].endswith("claude") for c in others),
        ) == (True, True, True), "ARGV_NOT_LIBRARY_CHILD_ONLY:" + operation


def test_destination_rebinds_members_and_requires_an_exact_echo(evidence, monkeypatch):
    machine, nexus, service, control, journal = evidence
    answer(control, echo_target=True)
    result = service.call("machine.inventory", {}, nexus)
    assert (result["reason"], len(requests(journal))) == ("harness-response-invalid", 1), (
        "VENDORLESS_ECHO_NOT_EXACT"
    )
    real = Service._host_call

    def changed(self, nexus_id, operation, arguments, *, deadline=None):
        value = real(self, nexus_id, operation, arguments, deadline=deadline)
        if operation == "participants":
            value = {
                "participants": [p for p in value["participants"] if p["handle"] != "codex-worker"]
            }
        return value

    monkeypatch.setattr(Service, "_host_call", changed)
    answer(control, scope_states=["idle"])
    detail = refused(
        service, "session.quiescence", {"participants": ["claude-worker", "codex-worker"]}, nexus
    )
    assert ("no longer registered" in (detail or ""), len(requests(journal))) == (True, 1), (
        "CHANGED_MEMBER_NOT_REFUSED_AT_DESTINATION"
    )


def test_failed_evidence_keeps_process_evidence(evidence, monkeypatch):
    machine, nexus, service, control, journal = evidence
    monkeypatch.setattr(folded.vendor, "CLEANUP_MARGIN", 0.3)
    answer(control, sleep=3)
    late = service.call(
        "session.activity", {"value": "claude-worker", "timeout_seconds": 0.2}, nexus
    )
    qualify(machine, "claude", "activity", False)
    early = service.call("session.activity", {"value": "claude-worker"}, nexus)
    assert (
        late["reason"],
        late["cleanup"] != "not_needed",
        late["consumer_process"] is not None,
        early["reason"],
        early["cleanup"],
        early["consumer_process"],
    ) == (
        "harness-deadline",
        True,
        True,
        "harness-capability-unqualified",
        "not_needed",
        None,
    ), "FAILED_EVIDENCE_LOST_PROCESS_EVIDENCE"
