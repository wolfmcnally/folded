"""Codex launch readiness and first-party posture attestation."""

import json

import pytest

from folded.machine import Machine
from folded.model import DeliveryError
from folded.native import Native, NotStarted

REVIEWER = {
    "model": "gpt-6.1-sol",
    "effort": "high",
    "sandbox": "read-only",
    "approval_policy": "never",
}


def starts(fake_codex):
    return [f for f in fake_codex.frames if f.get("method") == "thread/start"]


@pytest.mark.parametrize("ensure_status", ["ok", "unavailable", "malformed", "unqualified"])
def test_cold_codex_launch_uses_pinned_harness_before_thread_start(
    tmp_path, isolated_environment, fake_codex, monkeypatch, ensure_status
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    # A short missing socket route becomes reachable only after the test peer
    # has answered the real pinned Harness subprocess call.
    cold = fake_codex.path.with_name("cold.sock")
    endpoint = "unix://" + str(cold)
    profile_path = machine.root / "harness.json"
    profile = json.loads(profile_path.read_text())
    if ensure_status != "unqualified":
        profile["qualified_operations"]["codex"].append("daemon_ensure")
        profile_path.write_text(json.dumps(profile))
    response = {
        "status": "unavailable" if ensure_status == "unavailable" else "ok",
        "reason": "daemon-endpoint-unqualified"
        if ensure_status == "unavailable"
        else "daemon-started",
        "data": {"status": "running", "started": True} if ensure_status == "ok" else {},
    }
    artifact = isolated_environment.harness
    (artifact / "control.json").write_text(
        json.dumps({"by_operation": {"daemon_ensure": response}})
    )
    run = native.vendor._run

    def publish_after_rpc(*args, **kwargs):
        assert not cold.exists() and not starts(fake_codex)
        result = run(*args, **kwargs)
        if ensure_status == "ok":
            cold.symlink_to(fake_codex.path)
        return result

    monkeypatch.setattr(native.vendor, "_run", publish_after_rpc)
    route = {"app_server_endpoint": endpoint}
    if ensure_status == "ok":
        result = native.start("codex", str(tmp_path), route, "hello", REVIEWER)
        assert result["state"] == "created" and result["route"]["app_server_endpoint"] == endpoint
        assert len(starts(fake_codex)) == 1 and len(fake_codex.queues) == 1
    else:
        with pytest.raises(NotStarted) as refusal:
            native.start("codex", str(tmp_path), route, "hello", REVIEWER)
        expected = {
            "unavailable": "daemon-endpoint-unqualified",
            "malformed": "harness-response-invalid",
            "unqualified": "harness-capability-unqualified",
        }
        assert expected[ensure_status] in refusal.value.detail, "COLD_LAUNCH_REFUSAL_REASON"
        assert not starts(fake_codex) and not fake_codex.queues and not machine.workers()
    journal = artifact / "requests.jsonl"
    if ensure_status == "unqualified":
        assert not journal.exists()
    else:
        (request,) = map(json.loads, journal.read_text().splitlines())
        assert request["operation"] == "daemon_ensure"
        assert request["target"] == {"vendor": "codex", "endpoint": endpoint}
        assert 0 < request["timeout_seconds"] < 10


def test_matching_codex_posture_is_forwarded_and_attested(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    route = {"app_server_endpoint": fake_codex.endpoint}
    created = native.start("codex", str(tmp_path), route, "review", REVIEWER)
    assert starts(fake_codex)[-1]["params"] == {
        "cwd": str(tmp_path),
        "ephemeral": False,
        "model": "gpt-6.1-sol",
        "sandbox": "read-only",
        "approvalPolicy": "never",
        "config": {"model_reasoning_effort": "high"},
    }, "REQUESTED_POSTURE_DID_NOT_REACH_THREAD_START"
    launch = created["launch"]
    assert launch["state"] == "created" and launch["mismatches"] == []
    assert launch["effective"]["model"] == "gpt-6.1-sol"
    assert launch["effective"]["effort"] == "high"
    assert launch["effective"]["sandbox"] == "readOnly"
    assert launch["effective"]["approval_policy"] == "never"
    assert [q["input"][0]["text"] for q in fake_codex.queues] == ["review"]
    (record,) = native.launch_attempts()
    assert record["state"] == "created" and record["requested"] == REVIEWER
    assert record["diagnostic"]["effective"] == launch["effective"], (
        "ATTESTED_LAUNCH_RECORD_NOT_DURABLE"
    )


@pytest.mark.parametrize(
    "override",
    [
        {"model": "gpt-6-luna"},
        {"reasoningEffort": None},
        {"sandbox": {"type": "workspaceWrite", "networkAccess": False}},
        {"approvalPolicy": "on-request"},
    ],
)
def test_effective_posture_mismatch_refuses_and_stops_before_input(tmp_path, fake_codex, override):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    fake_codex.effective_override = override
    route = {"app_server_endpoint": fake_codex.endpoint}
    with pytest.raises(DeliveryError, match="effective launch posture differs") as refused:
        native.start("codex", str(tmp_path), route, "review", REVIEWER)
    assert refused.value.reason == "invalid-state"
    methods = [f.get("method") for f in fake_codex.frames]
    assert "thread/unsubscribe" in methods, "MISMATCHED_THREAD_WAS_NOT_STOPPED"
    assert "thread/queue/add" not in methods and "thread/name/set" not in methods, (
        "MISMATCHED_THREAD_RECEIVED_INPUT_OR_PERSISTENCE"
    )
    (worker,) = machine.workers()
    assert worker["state"] == "refused"
    (record,) = native.launch_attempts()
    assert record["state"] == "refused"
    assert record["diagnostic"]["stop"]["outcome"] == "confirmed"
    assert record["diagnostic"]["mismatches"], "REFUSAL_LOST_ITS_MISMATCH_EVIDENCE"


@pytest.mark.parametrize(
    ("harness", "posture", "detail"),
    [
        ("claude", None, "requires an explicit model and effort"),
        ("codex", None, "requires an explicit model and effort"),
        ("claude", {"model": "opus"}, "requires an explicit effort"),
        ("codex", {"effort": "high"}, "requires an explicit model"),
        ("codex", {"model": "", "effort": "high"}, "plain value"),
        ("claude", {"model": " opus", "effort": "high"}, "plain value"),
        ("claude", {"model": "opus", "effort": 3}, "plain value"),
        ("claude", {"model": "opus", "effort": "extreme"}, "Claude effort is one of"),
        ("claude", {"model": "opus", "effort": "high", "sandbox": "read-only"}, "Codex-only"),
        ("codex", {**REVIEWER, "sandbox": "workspace-write"}, "narrow the Codex sandbox"),
        ("codex", {**REVIEWER, "sandbox": "danger-full-access"}, "narrow the Codex sandbox"),
        ("codex", {**REVIEWER, "approval_policy": "granular"}, "approval_policy"),
        ("codex", {**REVIEWER, "temperature": "1"}, "settings are"),
    ],
)
def test_missing_or_unsupported_settings_refuse_before_any_launch(
    tmp_path, fake_codex, harness, posture, detail
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    route = {"app_server_endpoint": fake_codex.endpoint} if harness == "codex" else {}
    calls = []
    native._claude = lambda *args: calls.append(args)
    with pytest.raises(DeliveryError, match=detail) as refused:
        native.start(harness, str(tmp_path), route, "review", posture)
    assert refused.value.reason == "invalid-request"
    assert not starts(fake_codex) and not calls, "LAUNCH_RAN_WITHOUT_EXPLICIT_VALID_SETTINGS"
    assert not machine.workers() and not native.launch_attempts(), (
        "REFUSED_SETTINGS_LEFT_A_WORKER_OR_JOURNAL_RECORD"
    )


def test_codex_launch_always_forwards_and_attests_model_and_effort(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    route = {"app_server_endpoint": fake_codex.endpoint}
    settings = {"model": "gpt-6.1-sol", "effort": "high"}
    created = native.start("codex", str(tmp_path), route, "", settings)
    assert starts(fake_codex)[-1]["params"] == {
        "cwd": str(tmp_path),
        "ephemeral": False,
        "model": "gpt-6.1-sol",
        "config": {"model_reasoning_effort": "high"},
    }, "CODEX_START_TOOK_A_DEFAULT"
    launch = created["launch"]
    assert launch["requested"] == settings, "REQUESTED_SETTINGS_NOT_RECORDED"
    assert launch["effective_source"] == "codex-thread-start", "EFFECTIVE_SOURCE_NOT_ATTESTED"
    assert created["launch_attempt_id"] == launch["launch_attempt_id"]
    (record,) = native.launch_attempts()
    assert record["requested"] == settings and record["state"] == "created"


def test_worker_start_never_registers_a_nexus_participant(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    store = machine.store(machine.host("reviewers")["id"])
    before = store.participants()
    created = Native(machine).start(
        "codex", str(tmp_path), {"app_server_endpoint": fake_codex.endpoint}, "", REVIEWER
    )
    assert created["launch"]["state"] == "created"
    assert store.participants() == before, "WORKER_START_REGISTERED_A_PARTICIPANT"


@pytest.mark.parametrize(
    ("harness", "effort", "detail"),
    [
        ("codex", "1high", "Codex effort must match"),
        ("codex", "hi gh", "Codex effort must match"),
        ("codex", "high\x07", "plain value"),
        ("claude", "high\x00", "plain value"),
    ],
)
def test_effort_shape_and_control_characters_refuse_before_any_launch(
    tmp_path, fake_codex, harness, effort, detail
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    route = {"app_server_endpoint": fake_codex.endpoint} if harness == "codex" else {}
    model = "gpt-6.1-sol" if harness == "codex" else "opus"
    with pytest.raises(DeliveryError, match=detail):
        native.start(harness, str(tmp_path), route, "", {"model": model, "effort": effort})
    assert not starts(fake_codex) and not native.launch_attempts(), "MALFORMED_EFFORT_LAUNCHED"


def test_codex_accepts_open_effort_names_and_refuses_unknown_route_fields(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    route = {"app_server_endpoint": fake_codex.endpoint}
    created = native.start(
        "codex", str(tmp_path), route, "", {"model": "gpt-6.1-sol", "effort": "x_high-2"}
    )
    assert created["launch"]["requested"]["effort"] == "x_high-2", "SUPPORTED_EFFORT_REFUSED"
    with pytest.raises(DeliveryError, match="route fields are cwd and app_server_endpoint"):
        native.start(
            "codex", str(tmp_path), {**route, "label": "x"}, "", {"model": "m", "effort": "high"}
        )
    assert len(starts(fake_codex)) == 1 and len(machine.workers()) == 1, (
        "UNKNOWN_ROUTE_FIELD_CREATED_A_WORKER"
    )
