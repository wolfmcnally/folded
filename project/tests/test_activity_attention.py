"""Harness's verified Needs Input reaches session_activity unchanged and changes no delivery."""

import json
from uuid import uuid4

import pytest

import folded.native
from folded.machine import Machine
from folded.model import Coordinator, Envelope, Thread
from folded.service import Service
from folded.vendor import EVIDENCE_OPERATIONS

PERMISSION = {"dispatch": "not_started", "status": "unavailable", "reason": "permission-prompt"}


@pytest.fixture
def sessions(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].extend(EVIDENCE_OPERATIONS)
    (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("attention")["id"]
    store = machine.store(nexus)
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    codex = Thread(machine.machine_id, "codex", str(uuid4()))
    store.register(claude, "claude-worker", {"cwd": "/work"})
    endpoint = "unix:///private/tmp/folded-attention-test.sock"
    store.register(codex, "codex-worker", {"cwd": "/work", "app_server_endpoint": endpoint}, True)
    return Service(machine), nexus, claude, isolated_environment.harness / "control.json"


def reply(control, **response):
    control.write_text(json.dumps({"response": response}))


def sample(service, nexus, handle):
    return service.call("session.activity", {"value": handle}, nexus)["data"]["activity"]


def test_needs_input_passes_through_with_every_state(sessions):
    service, nexus, _, control = sessions
    for state in ("idle", "executing", "unknown"):
        activity = {"state": state, "native_status": "blocked", "attention": "needs_input"}
        reply(control, data={"activity": activity})
        assert sample(service, nexus, "claude-worker") == activity, "ATTENTION_NOT_PASSED_THROUGH"
        reply(control, data={"activity": {"state": state}})
        assert "attention" not in sample(service, nexus, "codex-worker"), "ATTENTION_SYNTHESIZED"


def test_needs_input_changes_no_delivery_outcome(sessions, monkeypatch):
    service, nexus, claude, control = sessions
    route = {"cwd": "/work"}

    def deliver():
        envelope = Envelope.new(nexus, Coordinator(str(uuid4())), claude, "hello")
        messages = [{"message_id": envelope.id, "envelope": envelope.as_dict()}]
        reply(control, **PERMISSION)
        refused = service.native.deliver(nexus, claude, route, str(uuid4()), messages)
        lock = service.native._lock(claude)
        lock.acquire()
        try:
            with monkeypatch.context() as short:
                short.setattr(folded.native, "NATIVE_BUDGET", 0.3)
                busy = service.native.deliver(nexus, claude, route, str(uuid4()), messages)
        finally:
            lock.release()
        return [(r.outcome, r.detail) for r in (refused, busy)]

    before = deliver()
    reply(control, data={"activity": {"state": "idle", "attention": "needs_input"}})
    assert sample(service, nexus, "claude-worker")["attention"] == "needs_input"
    assert before == [
        ("pending", "permission-prompt"),
        ("pending", "Another nexus is delivering to this exact native session"),
    ], before
    assert deliver() == before, "NEEDS_INPUT_CHANGED_DELIVERY"
