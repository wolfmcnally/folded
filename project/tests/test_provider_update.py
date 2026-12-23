"""Provider CLI updates: CLI only, an explicit dry run, a pinned executable, one attempt."""

import json
import threading
from uuid import uuid4

import pytest

import folded.client
import folded.service
import folded.vendor
from folded import contracts
from folded.client import Client, RpcUnavailable
from folded.machine import Machine
from folded.model import DeliveryError, canonical
from folded.service import Service
from folded.vendor import update_deadline

CLAUDE = "/opt/claude/bin/claude"


def dry_reply(argv0=CLAUDE, outcome="planned"):
    """The 35cdf742 dry-run shape: one CLI row, nothing attempted."""
    return {
        "status": "ok",
        "dispatch": "not_started",
        "cleanup": "not_needed",
        "reason": "ok",
        "data": {
            "update": {
                "vendor": "claude",
                "components": ["cli"],
                "dry_run": True,
                "rows": [
                    {
                        "component": "cli",
                        "attempted": False,
                        "route": {"argv": [argv0, "update"], "readiness": "help-observed"},
                        "before": {
                            "installed_version": "2.1.325 (Claude Code)",
                            "running_version": None,
                            "source": "installed-cli--version",
                            "executable": argv0,
                        },
                        "after": None,
                        "outcome": outcome,
                        "version_change": "unknown",
                        "restoration": "not-observed",
                        "reason": None,
                    }
                ],
            }
        },
    }


def real_reply(**row):
    """The d938aa8 completed-updater shape: dispatch possible and standardized cleanup ok."""
    base = {
        "component": "cli",
        "attempted": True,
        "route": {"argv": [CLAUDE, "update"]},
        "before": {"installed_version": "2.1.325 (Claude Code)", "running_version": None},
        "after": {"installed_version": "2.1.326 (Claude Code)", "running_version": None},
        "outcome": "native-updater-completed",
        "version_change": "changed",
        "restoration": "not-observed",
        "reason": None,
        **row,
    }
    return {
        "status": "ok",
        "dispatch": "possible",
        "cleanup": "ok",
        "reason": "ok",
        "data": {
            "update": {"vendor": "claude", "components": ["cli"], "dry_run": False, "rows": [base]}
        },
    }


@pytest.fixture
def updates(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].append("update")
    (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("updates")["id"]
    service = Service(machine)
    harness = isolated_environment.harness
    return machine, nexus, service, harness / "control.json", harness / "requests.jsonl"


def sent(journal):
    rows = (
        [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
    )
    return [row for row in rows if row["operation"] == "update"]


def mode(control, dry=None, real=None, **extra):
    control.write_text(
        json.dumps({"update": {"dry": dry or dry_reply(), "real": real or real_reply(), **extra}})
    )


def call(service, machine, nexus, **fields):
    return service.call(
        "maintenance.update",
        {"machine_id": machine.machine_id, "harness": "claude", **fields},
        nexus,
    )


REFUSALS = [
    ("daemon", {"dry_run": True, "components": ["daemon"]}, "component-unqualified"),
    ("desktop", {"dry_run": True, "components": ["desktop"]}, "component-unqualified"),
    ("mixed", {"dry_run": True, "components": ["cli", "daemon"]}, "component-unqualified"),
    ("all", {"dry_run": True, "components": ["all"]}, "component-unqualified"),
    ("no-dry-run", {}, "invalid-request"),
    ("string-dry-run", {"dry_run": "false"}, "invalid-request"),
    ("real-no-pin", {"dry_run": False}, "invalid-request"),
    ("relative-pin", {"dry_run": False, "expected_executable": "bin/claude"}, "invalid-request"),
    ("dry-timeout", {"dry_run": True, "timeout_seconds": 26}, "invalid-request"),
    (
        "real-timeout",
        {"dry_run": False, "expected_executable": CLAUDE, "timeout_seconds": 601},
        "invalid-request",
    ),
    ("unknown-field", {"dry_run": True, "force": True}, "invalid-request"),
]


@pytest.mark.parametrize("fields,reason", [r[1:] for r in REFUSALS], ids=[r[0] for r in REFUSALS])
def test_refusals_precede_any_harness_process(updates, fields, reason):
    machine, nexus, service, control, journal = updates
    mode(control)
    with pytest.raises(DeliveryError) as refused:
        call(service, machine, nexus, **fields)
    assert (refused.value.reason, sent(journal)) == (reason, []), "UPDATE_REFUSAL_REACHED_HARNESS"


def test_missing_harness_and_machine_refuse(updates):
    machine, nexus, service, control, journal = updates
    mode(control)
    reasons = []
    for arguments in (
        {"machine_id": machine.machine_id, "dry_run": True},
        {"harness": "claude", "dry_run": True},
    ):
        with pytest.raises(DeliveryError) as refused:
            service.call("maintenance.update", arguments, nexus)
        reasons.append(refused.value.reason)
    assert (reasons, sent(journal)) == (["invalid-request"] * 2, []), "UPDATE_TARGET_NOT_EXPLICIT"


def test_gate_and_one_dry_run_call(updates):
    machine, nexus, service, control, journal = updates
    mode(control)
    profile = json.loads((machine.root / "harness.json").read_text())
    profile["qualified_operations"]["codex"].remove("update")
    (machine.root / "harness.json").write_text(json.dumps(profile))
    ungated = service.call(
        "maintenance.update",
        {"machine_id": machine.machine_id, "harness": "codex", "dry_run": True},
        nexus,
    )
    assert (ungated["status"], ungated["dispatch"], sent(journal)) == (
        "unavailable",
        "not_started",
        [],
    ), "UNGATED_UPDATE_REACHED_HARNESS"
    result = call(service, machine, nexus, dry_run=True)
    requests = sent(journal)
    assert (
        len(requests),
        requests[0]["dry_run"],
        requests[0]["components"],
        requests[0]["target"],
        result["status"],
        result["data"]["update"]["rows"][0]["route"]["argv"][0],
    ) == (1, True, ["cli"], {"vendor": "claude"}, "ok", CLAUDE), "DRY_RUN_NOT_ONE_CLI_CALL"
    contracts.ProviderUpdate.model_validate(result)


def test_pinned_executable_mismatch_refuses_before_the_updater(updates):
    machine, nexus, service, control, journal = updates
    mode(control, dry=dry_reply(argv0="/usr/local/bin/claude"))
    result = call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    requests = sent(journal)
    assert (
        [r["dry_run"] for r in requests],
        result["status"],
        result["dispatch"],
        result["reason"],
        result["preflight"]["rows"][0]["argv"][0],
    ) == (
        [True],
        "unavailable",
        "not_started",
        "executable-mismatch",
        "/usr/local/bin/claude",
    ), "MISMATCHED_EXECUTABLE_REACHED_THE_UPDATER"
    contracts.ProviderUpdate.model_validate(result)


def test_unplanned_preflight_refuses_before_the_updater(updates):
    machine, nexus, service, control, journal = updates
    mode(control, dry=dry_reply(outcome="unavailable"))
    result = call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    assert ([r["dry_run"] for r in sent(journal)], result["reason"]) == (
        [True],
        "update-unplanned",
    ), "UNPLANNED_PREFLIGHT_REACHED_THE_UPDATER"


def test_matching_route_runs_exactly_one_real_update(updates):
    machine, nexus, service, control, journal = updates
    mode(control)
    result = call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    requests = sent(journal)
    # Read defensively, so a rejected reply fails the named assertion below.
    row = (((result.get("data") or {}).get("update") or {}).get("rows") or [{}])[0]
    pre = ((result.get("preflight") or {}).get("rows") or [{}])[0]
    assert (
        [r["dry_run"] for r in requests],
        result["status"],
        result["dispatch"],
        result["cleanup"],
        row.get("outcome"),
        (row.get("after") or {}).get("installed_version"),
        pre.get("installed_version"),
    ) == (
        [True, False],
        "ok",
        "possible",
        "ok",
        "native-updater-completed",
        "2.1.326 (Claude Code)",
        "2.1.325 (Claude Code)",
    ), "PRODUCER_UPDATE_RESULT_NOT_PASSED_THROUGH"
    contracts.ProviderUpdate.model_validate(result)
    mode(control, real={**real_reply(), "cleanup": "success"})
    legacy = call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    assert (legacy["status"], legacy["reason"]) == (
        "uncertain",
        "harness-response-invalid",
    ), "LEGACY_UPDATE_CLEANUP_ACCEPTED"


def test_a_stalled_real_update_is_uncertain_and_never_repeated(updates, monkeypatch):
    machine, nexus, service, control, journal = updates
    monkeypatch.setattr(folded.vendor, "CLEANUP_MARGIN", 0.3)
    monkeypatch.setattr(folded.service, "CLEANUP_MARGIN", 0.3)
    # The real call stalls past its budget plus the cleanup margin, so Folded ends it.
    mode(control, real_sleep=2.0)
    result = call(
        service, machine, nexus, dry_run=False, expected_executable=CLAUDE, timeout_seconds=0.5
    )
    assert (
        [r["dry_run"] for r in sent(journal)],
        result["status"],
        result["dispatch"],
    ) == ([True, False], "uncertain", "possible"), "STALLED_UPDATE_NOT_UNCERTAIN_ONCE"
    contracts.ProviderUpdate.model_validate(result)


def test_lost_replies_after_a_possible_update_stay_uncertain(updates, monkeypatch):
    machine, nexus, service, control, journal = updates
    other = str(uuid4())
    calls = []

    def lost(url, operation, arguments, nexus_id, *, timeout):
        calls.append((operation, arguments["dry_run"], timeout))
        raise RpcUnavailable("lost", may_have_sent=True)

    monkeypatch.setattr(machine, "node", lambda nexus_id, machine_id: "https://node.invalid")
    monkeypatch.setattr(folded.service, "rpc", lost)
    real = service.call(
        "maintenance.update",
        {"machine_id": other, "harness": "claude", "dry_run": False, "expected_executable": CLAUDE},
        nexus,
    )
    with pytest.raises(RpcUnavailable):
        service.call(
            "maintenance.update",
            {"machine_id": other, "harness": "claude", "dry_run": True},
            nexus,
        )
    assert (
        real["status"],
        real["dispatch"],
        real["reason"],
        real["machine_id"],
        calls,
    ) == (
        "uncertain",
        "possible",
        "update-reply-lost",
        other,
        [
            ("native.update", False, update_deadline(600.0) + 15),
            ("native.update", True, update_deadline(25.0) + 15),
        ],
    ), "HOST_LOST_REPLY_NOT_UNCERTAIN_ONCE"
    contracts.ProviderUpdate.model_validate(real)

    outer = []

    def lost_outer(url, operation, arguments, nexus_id, *, timeout):
        outer.append(timeout)
        raise RpcUnavailable("lost", may_have_sent=True)

    monkeypatch.setattr(folded.client, "rpc", lost_outer)
    arguments = {
        "machine_id": other,
        "harness": "claude",
        "dry_run": False,
        "expected_executable": CLAUDE,
    }
    client_result = Client._update("https://host.invalid", arguments, nexus)
    with pytest.raises(RpcUnavailable):
        Client._update("https://host.invalid", {**arguments, "dry_run": True}, nexus)
    assert (client_result["reason"], client_result["dispatch"], outer[0]) == (
        "update-reply-lost",
        "possible",
        update_deadline(600.0) + 30,
    ), "CLIENT_LOST_REPLY_NOT_UNCERTAIN"


def test_cut_replies_stay_within_max_bytes_and_keep_the_attempt(updates):
    machine, nexus, service, control, journal = updates
    big = "x" * 40000
    control.write_text(
        json.dumps(
            {
                "ignore_max_bytes": True,
                "update": {
                    "dry": dry_reply(),
                    "real": real_reply(route={"argv": [CLAUDE, "update"], "notes": big}),
                },
            }
        )
    )
    result = call(
        service, machine, nexus, dry_run=False, expected_executable=CLAUDE, max_bytes=8192
    )
    assert (
        len(canonical(result).encode()) <= 8192,
        result.get("reason"),
        result.get("status"),
        result.get("attempted_any"),
        ((((result.get("data") or {}).get("update") or {}).get("rows") or [{}])[0]).get(
            "attempted"
        ),
    ) == (True, "folded-response-limit", "uncertain", True, True), "CUT_UPDATE_REPLY_MISREPORTED"
    contracts.ProviderUpdate.model_validate(result)


def test_a_second_concurrent_update_refuses_busy(updates):
    machine, nexus, service, control, journal = updates
    mode(control)
    held = service.native.update_busy("claude")
    try:
        with pytest.raises(DeliveryError) as refused:
            call(service, machine, nexus, dry_run=True)
    finally:
        held.release()
    assert (refused.value.reason, sent(journal)) == ("update-busy", []), (
        "CONCURRENT_UPDATE_ADMITTED"
    )
    assert isinstance(held, type(threading.Lock())), "UPDATE_LOCK_NOT_A_LOCK"


def test_dispatch_never_runs_an_update(updates):
    machine, nexus, service, control, journal = updates
    mode(control)
    service.tick()
    assert sent(journal) == [], "DISPATCHER_RAN_AN_UPDATE"


def test_published_tool_is_destructive_open_world(updates):
    import asyncio

    from folded.mcp import create_mcp

    machine, nexus, service, control, journal = updates
    server = create_mcp(Client(machine))
    tools = {tool.name: tool for tool in asyncio.run(server.list_tools())}
    tool = tools["provider_update"]
    hints = tool.annotations.model_dump(by_alias=True)
    assert (
        hints["readOnlyHint"],
        hints["destructiveHint"],
        hints["idempotentHint"],
        hints["openWorldHint"],
        set(tool.input_schema["required"]) >= {"nexus_id", "machine_id", "harness", "dry_run"},
    ) == (False, True, False, True, True), "UPDATE_TOOL_ANNOTATIONS_WRONG"


@pytest.mark.parametrize("dry_run", [True, False], ids=["dry", "real"])
def test_the_minimum_cap_keeps_every_harness_request_valid(updates, dry_run):
    machine, nexus, service, control, journal = updates
    mode(control)
    fields = {"dry_run": dry_run, "max_bytes": 8192}
    if not dry_run:
        fields["expected_executable"] = CLAUDE
    result = call(service, machine, nexus, **fields)
    assert (
        all(r["max_bytes"] >= 8192 for r in sent(journal)),
        result["status"],
        len(canonical(result).encode()) <= 8192,
    ) == (True, "ok", True), "UPDATE_REQUEST_BELOW_PRODUCER_MINIMUM"


@pytest.mark.parametrize("value", ["false", 0], ids=["string", "zero"])
def test_mcp_dry_run_must_be_a_real_boolean(updates, value):
    import asyncio

    from folded.mcp import create_mcp

    machine, nexus, service, control, journal = updates
    mode(control)
    server = create_mcp(Client(machine))
    arguments = {
        "nexus_id": nexus,
        "machine_id": machine.machine_id,
        "harness": "claude",
        "dry_run": value,
        "expected_executable": CLAUDE,
    }
    outcome = asyncio.run(server.call_tool("provider_update", arguments))
    text = " ".join(getattr(item, "text", "") for item in outcome.content)
    refused = outcome.is_error and "valid boolean" in text
    assert (bool(refused), sent(journal)) == (True, []), "NON_BOOLEAN_DRY_RUN_ADMITTED"


def test_a_failed_preflight_keeps_each_row_reason(updates):
    machine, nexus, service, control, journal = updates
    failed = dry_reply(outcome="unavailable")
    failed.update(status="unavailable", reason="update-selection-unavailable")
    failed["data"]["update"]["rows"][0]["reason"] = "installation-method-unsupported"
    mode(control, dry=failed)
    result = call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    row = ((result.get("preflight") or {}).get("rows") or [{}])[0]
    assert (
        [r["dry_run"] for r in sent(journal)],
        result.get("reason"),
        row.get("reason"),
    ) == (
        [True],
        "update-selection-unavailable",
        "installation-method-unsupported",
    ), "PREFLIGHT_ROW_REASON_LOST"
    contracts.ProviderUpdate.model_validate(result)


def test_the_real_call_budget_leaves_its_lookup_and_cleanup_margin(updates, monkeypatch):
    from folded.vendor import CLEANUP_MARGIN, LOOKUP_WAIT

    machine, nexus, service, control, journal = updates
    clock = {"now": 1000.0}

    class FakeTime:
        @staticmethod
        def monotonic():
            return clock["now"]

    monkeypatch.setattr(folded.service, "time", FakeTime)
    calls = []

    def native_update(harness, dry_run, max_bytes, *, timeout, end):
        calls.append({"dry_run": dry_run, "timeout": timeout, "end": end, "now": clock["now"]})
        if dry_run:
            clock["now"] += 33.0  # a slow preflight that used most of its own budget
            return dry_reply()
        return real_reply()

    monkeypatch.setattr(service.native, "update", native_update)
    call(service, machine, nexus, dry_run=False, expected_executable=CLAUDE)
    real = [c for c in calls if not c["dry_run"]]
    assert len(real) == 1 and (
        real[0]["timeout"] + CLEANUP_MARGIN + LOOKUP_WAIT <= real[0]["end"] - real[0]["now"]
    ), "REAL_UPDATE_BUDGET_OVERRUNS_ITS_DEADLINE"


def test_a_cut_reply_with_oversized_metadata_still_fits(updates):
    machine, nexus, service, control, journal = updates
    real = real_reply()
    real["observed_at"] = "2026-11-16T00:00:00Z" + "x" * 9000
    control.write_text(
        json.dumps({"ignore_max_bytes": True, "update": {"dry": dry_reply(), "real": real}})
    )
    result = call(
        service, machine, nexus, dry_run=False, expected_executable=CLAUDE, max_bytes=8192
    )
    assert (
        len(canonical(result).encode()) <= 8192,
        result.get("reason"),
        result.get("attempted_any"),
    ) == (True, "folded-response-limit", True), "CUT_UPDATE_METADATA_OVERFLOWS"
