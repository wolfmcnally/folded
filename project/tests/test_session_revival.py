"""Exact-session delivery: an extant session is handed to Harness's shared revival path."""

import json
from uuid import uuid4

import pytest

from folded.client import Client
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import DeliveryError, Thread
from folded.native import Native
from folded.vendor import HarnessFailure

DELIVERED = {
    "status": "ok",
    "dispatch": "confirmed",
    "reason": "native-input-observed",
    "data": {"revived": True},
}


def owned_finished_worker(tmp_path, monkeypatch, *, owned=True):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    route = {"cwd": str(tmp_path)}
    if owned:
        machine.record_worker(thread.as_dict(), route, thread.session_id[:8], "100", "created")
    # A finished job: Claude now reports the job stamp, which differs from the recorded one.
    observed = {"status": "ok", "reason": "ok", "data": {"exists": True, "start_identity": "99"}}
    monkeypatch.setattr(native, "_observation", lambda *args: observed)
    return machine, native, thread, route, observed


def transport(sent, response):
    def call(operation, target, attempt, **options):
        sent.append({"operation": operation, "target": target, **options})
        receipt = {
            "kind": "user-input",
            "source": "vendor-transcript",
            "session_id": target["session_id"],
            "fingerprint": "a" * 64,
        }
        return {"target": target, "evidence": [receipt], **response}

    return call


@pytest.mark.parametrize("owned", [True, False], ids=["created", "registered"])
def test_extant_finished_session_is_ready_and_delivered_without_identity_guard(
    tmp_path, monkeypatch, owned
):
    machine, native, thread, route, _ = owned_finished_worker(tmp_path, monkeypatch, owned=owned)
    before = machine.workers()
    assert native.probe(thread, route).outcome == "ready", "EXTANT_FINISHED_SESSION_WAS_HELD"
    sent = []
    monkeypatch.setattr(native.vendor, "call", transport(sent, DELIVERED))
    result = native.deliver(str(uuid4()), thread, route, str(uuid4()), [])
    assert result.outcome == "delivered", "SHARED_REVIVAL_DELIVERY_WAS_NOT_RECORDED"
    assert [set(s) - {"operation", "target", "deadline"} for s in sent] == [{"prompt"}], (
        "FOLDED_SENT_ITS_OWN_IDENTITY_GUARD"
    )
    assert machine.workers() == before, "REVIVAL_REWROTE_SESSION_RECORD"


def test_unknown_session_stays_pending_without_delivery(tmp_path, monkeypatch):
    machine, native, thread, route, observed = owned_finished_worker(tmp_path, monkeypatch)
    observed.update(status="unavailable", reason="unknown-session", data={"exists": False})
    result = native.probe(thread, route)
    assert (result.outcome, result.detail) == ("pending", "unknown-session"), (
        "UNKNOWN_SESSION_WAS_TREATED_AS_DELIVERABLE"
    )


def test_shared_path_refusal_and_uncertainty_are_never_replayed(tmp_path, monkeypatch):
    machine, native, thread, route, _ = owned_finished_worker(tmp_path, monkeypatch)
    before = machine.workers()
    sent = []
    uncertain = {"status": "uncertain", "dispatch": "possible", "reason": "x", "data": {}}
    monkeypatch.setattr(native.vendor, "call", transport(sent, uncertain))
    nexus, attempt = str(uuid4()), str(uuid4())
    first = native.deliver(nexus, thread, route, attempt, [])
    again = native.deliver(nexus, thread, route, attempt, [])
    assert first.outcome == again.outcome == "uncertain" and len(sent) == 1, (
        "UNCERTAIN_INPUT_WAS_REPLAYED"
    )
    refused = {"status": "unavailable", "dispatch": "not_started", "reason": "native-copy"}
    monkeypatch.setattr(native.vendor, "call", transport(sent, {**refused, "data": {}}))
    result = native.deliver(nexus, thread, route, str(uuid4()), [])
    assert result.outcome == "pending" and machine.workers() == before, (
        "SHARED_PATH_REFUSAL_CHANGED_CUSTODY"
    )


def test_profile_without_shared_revival_refuses_before_any_harness_call(
    tmp_path, isolated_environment
):
    machine = Machine.create(tmp_path / "machine")
    profile = machine.root / "harness.json"
    data = json.loads(profile.read_text())
    data["qualified_features"] = {"claude": [], "codex": []}
    profile.write_text(json.dumps(data))
    native = Native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    journal = isolated_environment.harness / "requests.jsonl"
    result = native.deliver(str(uuid4()), thread, {"cwd": str(tmp_path)}, str(uuid4()), [])
    refusal = native.rename_qualified("claude")
    assert result.outcome == "pending" and isinstance(refusal, HarnessFailure), (
        "OPERATION_RAN_WITHOUT_SHARED_REVIVAL_CAPABILITY"
    )
    assert not journal.exists() or not journal.read_text(), "HARNESS_CALLED_WITHOUT_CAPABILITY"


def test_stop_without_a_live_process_never_revives_or_controls(tmp_path, fake_claude):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.record_worker(thread.as_dict(), fake.route(), thread.session_id[:8], "1", "created")
    assert native.stop(thread)["state"] == "stopped"
    assert not any(c[:1] in (["stop"], ["respawn"], ["--bg"]) for c in fake.calls()), (
        "STOP_REVIVED_OR_CONTROLLED_A_SESSION_WITH_NO_PROCESS"
    )
    with pytest.raises(DeliveryError, match="recorded Folded-created"):
        native.stop(Thread(machine.machine_id, "claude", str(uuid4())))


def test_served_instructions_are_mcp_first_and_state_automatic_revival(tmp_path):
    server = create_mcp(Client(Machine.create(tmp_path / "machine")))
    text = server.instructions
    assert "never reach Folded with curl" in text, "MCP_FIRST_ACCESS_NOT_SERVED"
    assert "revive it through Harness when necessary" in text and "snapshot needs a running" in (
        text
    ), "AUTOMATIC_REVIVAL_NOT_SERVED"
    assert "never proof that the session cannot be revived" in text, (
        "REFUSAL_STILL_READS_AS_SESSION_FACT"
    )


@pytest.mark.parametrize(
    "response, outcome",
    [
        (
            {"status": "unavailable", "data": {"lifecycle": {"setup": {"attempted": True}}}},
            "pending",
        ),
        ({"status": "unavailable", "data": {"revived": True}}, "pending"),
        (
            {
                "status": "uncertain",
                "data": {
                    "revived": True,
                    "lifecycle": {
                        "wake": {"attempted": True, "outcome": "confirmed"},
                        "attach": {"attempted": True, "outcome": "identity_changed"},
                    },
                },
            },
            "uncertain",
        ),
        ({"status": "uncertain", "reason": "response-limit", "data": {}}, "uncertain"),
        ({"status": "invalid", "data": {}}, "uncertain"),
    ],
    ids=["clean", "woken-unsent", "woken-attach-changed", "limit", "invalid"],
)
def test_refused_revival_is_reconcile_only_and_never_redispatched(
    tmp_path, monkeypatch, response, outcome
):
    machine, native, thread, route, _ = owned_finished_worker(tmp_path, monkeypatch)
    sent = []
    reply = {"dispatch": "not_started", "reason": "refused", **response}
    monkeypatch.setattr(native.vendor, "call", transport(sent, reply))
    result = native.deliver(str(uuid4()), thread, route, str(uuid4()), [])
    assert result.outcome == outcome, "REFUSED_REVIVAL_WOULD_BE_REDISPATCHED"


def test_stop_refuses_ambiguous_or_interactive_rows_without_native_control(tmp_path, fake_claude):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.record_worker(thread.as_dict(), fake.route(), thread.session_id[:8], "1", "created")
    row = {"sessionId": thread.session_id, "id": "abcd1234", "pid": 4242, "cwd": "/w"}
    for rows in ([{**row, "kind": "interactive"}], [{**row, "kind": "background"}] * 2):
        with fake.state() as data:
            data["agents"] = rows
        with pytest.raises(DeliveryError, match="no stop was attempted"):
            native.stop(thread)
    assert not any(c[:1] == ["stop"] for c in fake.calls()), "STOP_HIT_A_NON_BACKGROUND_SESSION"


def test_guide_tool_and_guide_say_agents_use_the_mcp_tools(tmp_path):
    from pathlib import Path

    import folded.mcp as mcp

    server = create_mcp(Client(Machine.create(tmp_path / "machine")))
    tool = next(t for t in server._tool_manager.list_tools() if t.name == "guide")
    guide = (Path(mcp.__file__).with_name("guide.md")).read_text()
    assert "never raw HTTP" in tool.description and "equivalent JSON RPC" not in (
        tool.description
    ), "GUIDE_TOOL_STILL_OFFERS_RAW_RPC"
    assert "three equivalent interfaces" not in guide and "use them for all Folded access" in (
        guide
    ), "GUIDE_STILL_PRESENTS_RAW_HTTP_AS_AN_AGENT_CHOICE"


def test_stop_waits_for_the_exiting_process_within_its_deadline(tmp_path, fake_claude, monkeypatch):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    worker = native.start(
        "claude", fake.route()["cwd"], {}, "", {"model": "opus", "effort": "medium"}
    )
    thread = Thread(**worker["address"])
    with fake.state() as data:
        data["stop_linger_reads"] = 3
    assert native.stop(thread)["state"] == "stopped", "EXITING_PROCESS_READ_AS_UNVERIFIED_STOP"
    assert len([c for c in fake.calls() if c[:1] == ["stop"]]) == 1, "STOP_COMMAND_WAS_REPEATED"
    second = native.start(
        "claude", fake.route()["cwd"], {}, "", {"model": "opus", "effort": "medium"}
    )
    with fake.state() as data:
        data["stop_linger_reads"] = 1000
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 1.5)
    with pytest.raises(DeliveryError, match="stopped custody is unverified"):
        native.stop(Thread(**second["address"]))
    assert len([c for c in fake.calls() if c[:1] == ["stop"]]) == 2, "STOP_COMMAND_WAS_REPEATED"
