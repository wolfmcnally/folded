"""Native evidence and replay boundaries through real isolated protocol endpoints."""

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from folded.machine import Machine
from folded.model import Coordinator, DeliveryError, Envelope, Thread
from folded.native import Native

CLAUDE = {"model": "opus", "effort": "medium"}
CODEX = {"model": "gpt-6.1-sol", "effort": "high"}


def message(nexus_id, recipient, body="hello native"):
    envelope = Envelope.new(nexus_id, Coordinator(str(uuid4())), recipient, body)
    return [{"message_id": envelope.id, "envelope": envelope.as_dict()}]


def until(check, predicate, seconds=1):
    deadline = time.monotonic() + seconds
    value = check()
    while not predicate(value) and time.monotonic() < deadline:
        time.sleep(0.01)
        value = check()
    return value


def test_codex_management_admission_reconciliation_and_native_approval_boundaries(
    tmp_path, fake_codex
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
    route = {"app_server_endpoint": fake_codex.endpoint, "cwd": str(tmp_path)}
    assert native.probe(thread, route).outcome == "ready", "POSITIVE NATIVE MANAGEMENT WAS LOST"
    fake_codex.loaded.clear()
    # An existing unloaded thread is deliverable: Harness's shared path loads it, never the probe.
    assert native.probe(thread, route).outcome == "ready", "EXISTING UNLOADED THREAD WAS HELD"
    assert not any(f.get("method") == "thread/resume" for f in fake_codex.frames), (
        "PROBE REVIVED A SESSION"
    )
    fake_codex.loaded.add(thread.session_id)
    fake_codex.confirm = False
    nexus, attempt = str(uuid4()), str(uuid4())
    messages = message(nexus, thread)
    result = native.deliver(nexus, thread, route, attempt, messages)
    assert result.outcome == "uncertain", "QUEUE ADMISSION WAS MISTAKEN FOR DELIVERY"
    assert native.deliver(nexus, thread, route, attempt, messages).outcome == "uncertain"
    assert len(fake_codex.queues) == 1, "UNCERTAIN NATIVE INPUT WAS REPLAYED"
    queued = fake_codex.queues[0]
    assert set(queued) == {"threadId", "clientUserMessageId", "input"}
    assert queued["threadId"] == thread.session_id and queued["clientUserMessageId"] == attempt
    payload = queued["input"][0]["text"]
    rendered = json.loads(payload.split("\n", 1)[1])
    assert rendered["messages"] == messages and rendered["attempt"] == attempt
    fake_codex.items[thread.session_id] = [
        {
            "turnId": "unrelated-turn",
            "item": {"id": "assistant-item", "type": "agentMessage", "text": payload},
        }
    ]
    assert native.reconcile(nexus, thread, route, attempt).outcome == "uncertain", (
        "ASSISTANT OUTPUT BECAME USER DELIVERY EVIDENCE"
    )
    fake_codex.user_item(thread.session_id, payload)
    fake_codex.page_size = 1
    reconciled = native.reconcile(nexus, thread, route, attempt)
    assert reconciled.outcome == "delivered", "EXACT NATIVE USER INPUT DID NOT RECONCILE"
    assert reconciled.evidence["native_item_id"] != "assistant-item"
    assert len(fake_codex.queues) == 1
    methods = [f.get("method") for f in fake_codex.frames]
    assert (
        "thread/items/list" in methods
        and "turn/steer" not in methods
        and "turn/start" not in methods
    )
    assert all("includeTurns" not in f.get("params", {}) for f in fake_codex.frames)
    fake_codex.approval = True
    attempt = str(uuid4())
    result = native.deliver(
        nexus, thread, route, attempt, message(nexus, thread, "native approval")
    )
    assert result.outcome == "uncertain", "NATIVE APPROVAL WAS SILENTLY ANSWERED"
    assert not any(f.get("id") == "native-approval" for f in fake_codex.frames)
    assert (
        native.probe(thread, {"app_server_endpoint": "unix://", "cwd": str(tmp_path)}).outcome
        == "pending"
    )


def test_executor_absence_fence_prevents_delayed_input_across_restart(tmp_path, fake_codex):
    machine = Machine.create(tmp_path / "machine")
    thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
    route = {"app_server_endpoint": fake_codex.endpoint, "cwd": str(tmp_path)}
    nexus, old_attempt = str(uuid4()), str(uuid4())
    messages = message(nexus, thread)
    fenced = Native(machine).reconcile(nexus, thread, route, old_attempt)
    assert fenced.outcome == "pending" and fenced.evidence.get("fenced"), (
        "ABSENT ATTEMPT WAS NOT DURABLY FENCED"
    )
    reopened = Native(Machine.open(machine.root))
    delayed = reopened.deliver(nexus, thread, route, old_attempt, messages)
    assert delayed.outcome == "pending" and fake_codex.queues == [], (
        "DELAYED EXECUTOR REQUEST CROSSED ITS TOMBSTONE"
    )
    current = reopened.deliver(nexus, thread, route, str(uuid4()), messages)
    assert current.outcome == "delivered" and len(fake_codex.queues) == 1, (
        "OLD ATTEMPT FENCE POISONED A NEW SAFE ATTEMPT"
    )


def test_concurrent_same_attempt_cannot_report_a_sending_attempt_safe_to_retry(
    tmp_path, fake_codex, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
    route = {"app_server_endpoint": fake_codex.endpoint, "cwd": str(tmp_path)}
    nexus, attempt = str(uuid4()), str(uuid4())
    messages = message(nexus, thread)
    original = machine.prepare_attempt
    prepared = threading.Barrier(2)

    def simultaneous_preparation(*args):
        row = original(*args)
        assert row["phase"] == "prepared", "RACE DID NOT REACH THE PRECLAIM WINDOW"
        prepared.wait(timeout=2)
        return row

    monkeypatch.setattr(machine, "prepare_attempt", simultaneous_preparation)
    fake_codex.confirm = False
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(native.deliver, nexus, thread, route, attempt, messages) for _ in range(2)
        ]
        outcomes = [future.result(timeout=3).outcome for future in futures]
    assert outcomes == ["uncertain", "uncertain"] and len(fake_codex.queues) == 1, (
        "CONCURRENT DUPLICATE FALSELY AUTHORIZED AN UNCERTAIN RETRY"
    )


def test_claude_exact_live_input_holds_unknown_liveness_and_copy_refusal(tmp_path, fake_claude):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.live(thread.session_id)
    nexus, attempt = str(uuid4()), str(uuid4())
    messages = message(nexus, thread)
    native.deliver(nexus, thread, fake.route(), attempt, messages)
    result = until(
        lambda: native.reconcile(nexus, thread, fake.route(), attempt),
        lambda value: value.outcome == "delivered",
    )
    assert result.outcome == "delivered", "EXACT CLAUDE INPUT DID NOT RECONCILE"
    assert len(fake.frames) == 1 and fake.frames[0]["type"] == "user"
    assert not any("--resume" in call or "--bg" in call for call in fake.calls()), (
        "LIVE CLAUDE SESSION WAS DUPLICATED"
    )
    held = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.live(held.session_id, hold=True)
    attempt = str(uuid4())
    held_messages = message(nexus, held, "held by native policy")
    native.deliver(nexus, held, fake.route(), attempt, held_messages)
    until(lambda: len(fake.frames), lambda count: count == 2)
    payload = fake.frames[-1]["message"]["content"]
    fake.record(held.session_id, payload, kind="assistant")
    assert native.reconcile(nexus, held, fake.route(), attempt).outcome == "uncertain", (
        "NATIVE HOLD OR ASSISTANT OUTPUT WAS REPORTED DELIVERED"
    )
    native.deliver(nexus, held, fake.route(), attempt, held_messages)
    assert len(fake.frames) == 2, "HELD CLAUDE INPUT WAS REPLAYED"
    fake.record(held.session_id, payload)
    assert native.reconcile(nexus, held, fake.route(), attempt).outcome == "delivered"
    cold = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.saved(cold.session_id)
    with fake.state() as state:
        state["agents_error"] = True
    unknown = native.deliver(nexus, cold, fake.route(), str(uuid4()), message(nexus, cold))
    assert unknown.outcome == "pending", "UNKNOWN LIVENESS WAS COLD-RESUMED"
    with fake.state() as state:
        state["agents_error"] = False
        state["copy_resume"] = True
    cold_result = native.deliver(nexus, cold, fake.route(), str(uuid4()), message(nexus, cold))
    assert cold_result.outcome == "pending", "SAVED SESSION WITHOUT EXACT BG ID WAS COPIED"
    assert not any("--resume" in call for call in fake.calls()), "NATIVE COPY RISK WAS TAKEN"


def test_owned_worker_stop_refuses_substitution_and_preserves_permissions(
    tmp_path, fake_claude, fake_codex, isolated_environment, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    with fake.state() as state:
        state.update(delayed_launch_pid=True, delayed_launch_stamp=True)
    started = native.start("claude", fake.route()["cwd"], {}, "Wait for a new message.", CLAUDE)
    thread = Thread(**started["address"])
    worker = machine.worker(thread.as_dict())
    with fake.state() as state:
        live = next(r for r in state["agents"] if r["id"] == worker["native_id"])
        assert live["pid"] and worker["start_identity"] == str(live["startedAt"]), (
            "CREATION_RECORDED_JOB_STAMP_BEFORE_LIVE_PROCESS"
        )
    substituted = fake_claude()
    with substituted.state() as state:
        state.update(delayed_launch_pid=True, substitute_launch_session=True)
    substituted_machine = Machine.create(tmp_path / "substituted-launch")
    with pytest.raises(DeliveryError, match="identity is unconfirmed"):
        substituted.native(substituted_machine).start(
            "claude", substituted.route()["cwd"], {}, "", CLAUDE
        )
    assert substituted_machine.workers() == [], "LAUNCH_WAIT_ADOPTED_A_SUBSTITUTED_SESSION"
    for label, pid in [("zero", 0), ("text", "not-a-process")]:
        invalid = fake_claude()
        with invalid.state() as state:
            state["launch_pid"] = pid
        invalid_machine = Machine.create(tmp_path / ("invalid-pid-" + label))
        with monkeypatch.context() as patch:
            patch.setattr("folded.native.NATIVE_BUDGET", 0.5)
            with pytest.raises(DeliveryError, match="identity is unconfirmed"):
                invalid.native(invalid_machine).start(
                    "claude", invalid.route()["cwd"], {}, "", CLAUDE
                )
        assert invalid_machine.workers() == [], "INVALID_LAUNCH_PID_BECAME_OWNED"
        # One roster snapshot before the launch, one attestation read after it.
        assert len([c for c in invalid.calls() if c[:1] == ["agents"]]) == 2, (
            "INVALID_LAUNCH_PID_WAS_POLLED"
        )
    late = fake_claude()
    with late.state() as state:
        state["launch_pid"] = None
    late_machine = Machine.create(tmp_path / "late-process")
    before = time.monotonic()
    with monkeypatch.context() as patch:
        patch.setattr("folded.native.NATIVE_BUDGET", 0.5)
        with pytest.raises(DeliveryError, match="did not settle before deadline"):
            late.native(late_machine).start("claude", late.route()["cwd"], {}, "", CLAUDE)
    assert not late_machine.workers(), "DEADLINE_BOUND_A_JOB_WITHOUT_LIVE_PROCESS"
    assert late.native(late_machine).launch_attempts()[0]["state"] == "unconfirmed"
    assert (
        time.monotonic() - before < 2
        and 1 <= len([c for c in late.calls() if c[:1] == ["agents"]]) <= 10
    ), "LAUNCH_PROCESS_WAIT_IGNORED_DEADLINE"
    assert len([c for c in late.calls() if c[:1] == ["--bg"]]) == 1, "SLOW_LAUNCH_WAS_REPLAYED"
    with fake.state() as state:
        row = next(r for r in state["agents"] if r["id"] == worker["native_id"])
        original = row["sessionId"]
        row["sessionId"] = str(uuid4())
    # The job now belongs to another session: there is no live process of this session to stop.
    assert native.stop(thread)["state"] == "stopped"
    assert not any(call[:1] == ["stop"] for call in fake.calls()), (
        "SUBSTITUTED NATIVE WORKER WAS STOPPED"
    )
    with fake.state() as state:
        next(r for r in state["agents"] if r["id"] == worker["native_id"])["sessionId"] = original
    assert native.stop(thread)["state"] == "stopped"
    assert [call for call in fake.calls() if call[:1] == ["stop"]] == [
        ["stop", worker["native_id"]]
    ]
    with pytest.raises(DeliveryError, match="recorded Folded-created"):
        native.stop(Thread(machine.machine_id, "claude", str(uuid4())))
    assert all(
        not any(flag.startswith(("--permission", "--dangerously")) or flag == "-p" for flag in call)
        for call in fake.calls()
    ), "LAUNCHER OVERRAN NATIVE PERMISSIONS"
    route = {"app_server_endpoint": fake_codex.endpoint}
    codex = native.start("codex", str(tmp_path), route, "", CODEX)
    created = Thread(**codex["address"])
    assert created.session_id in fake_codex.persisted and not fake_codex.queues, (
        "EMPTY_OWNED_CODEX_SESSION_DISAPPEARED_BEFORE_FIRST_DELIVERY"
    )
    fake_codex.loaded.discard(created.session_id)
    assert native.probe(created, {**route, "cwd": str(tmp_path)}).outcome == "ready", (
        "EXACT_OWNED_CREATED_ROUTE_COULD_NOT_REGISTER_AFTER_NATIVE_UNLOAD"
    )
    control = isolated_environment.harness / "control.json"
    for storage in ({"storage_exists": False}, {}):
        control.write_text(
            json.dumps(
                {
                    "response": {
                        "status": "unavailable",
                        "reason": "native-session-not-loaded",
                        "data": storage,
                    }
                }
            )
        )
        assert native.probe(created, {**route, "cwd": str(tmp_path)}).outcome == "pending", (
            "LOST_OWNED_CODEX_UUID_WITHOUT_STORAGE_BECAME_READY"
        )
    control.write_text("{}")
    assert native.stop(created)["state"] == "stopped"
    assert native.probe(created, {**route, "cwd": str(tmp_path)}).outcome == "ready", (
        "STOPPED_EXISTING_CODEX_SESSION_LOST_SHARED_REVIVAL"
    )
    start = next(f for f in fake_codex.frames if f.get("method") == "thread/start")
    assert start["params"] == {
        "cwd": str(tmp_path),
        "ephemeral": False,
        "model": "gpt-6.1-sol",
        "config": {"model_reasoning_effort": "high"},
    }, "CODEX START OVERRAN NATIVE SETTINGS OR CREATED EPHEMERAL HISTORY"
    interrupt = next(f for f in fake_codex.frames if f.get("method") == "turn/interrupt")
    assert interrupt["params"] == {"threadId": created.session_id, "turnId": "exact-active-turn"}


def test_native_deadline_and_cross_nexus_lock_prevent_duplicate_wakes(
    tmp_path, fake_codex, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
    route = {"app_server_endpoint": fake_codex.endpoint, "cwd": str(tmp_path)}
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.15)
    # This is a Folded pre-spawn deadline check; vendor starvation is peer qualification.
    started = time.monotonic()
    assert native.probe(thread, route).outcome == "pending"
    assert time.monotonic() - started < 1, "PRESPAWN_DEADLINE_WAS_NOT_BOUNDED"
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 5)
    fake_codex.queue_gate = threading.Event()
    ready = threading.Barrier(2)

    def send():
        nexus = str(uuid4())
        ready.wait(timeout=1)
        return native.deliver(nexus, thread, route, str(uuid4()), message(nexus, thread))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(send) for _ in range(2)]
        assert fake_codex.queue_entered.wait(timeout=1)
        time.sleep(0.1)
        fake_codex.queue_gate.set()
        results = [f.result(timeout=8) for f in futures]
    assert [r.outcome for r in results] == ["delivered", "delivered"]
    assert fake_codex.maximum_queues == 1, "TWO NEXUSES WOKE THE SAME SESSION CONCURRENTLY"


def test_native_preinput_failures_are_durable_pending_and_can_retry(tmp_path, isolated_environment):
    # Vendor-internal readiness cases belong to harness. The caller must preserve a
    # proven not-started refusal durably and permit one deliberate fresh attempt.
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    nexus, attempt = str(uuid4()), str(uuid4())
    control = isolated_environment.harness / "control.json"
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "unavailable",
                    "dispatch": "not_started",
                    "reason": "native-identity-mismatch",
                }
            }
        )
    )
    copies = message(nexus, thread)
    result = native.deliver(nexus, thread, {}, attempt, copies)
    assert (
        result.outcome == "pending"
        and machine.attempt(nexus, thread.as_dict(), attempt)["result"]["outcome"] == "pending"
    ), "PREINPUT_FAILURE_STRANDED_SAFE_RETRY"
    control.write_text(
        json.dumps(
            {
                "response": {
                    "dispatch": "confirmed",
                    "evidence": [
                        {
                            "kind": "user-input",
                            "source": "vendor-transcript",
                            "session_id": thread.session_id,
                            "fingerprint": "a" * 64,
                        }
                    ],
                }
            }
        )
    )
    assert native.reconcile(nexus, thread, {}, attempt).outcome == "pending", (
        "PROVEN_UNSENT_ATTEMPT_WAS_REINTERPRETED"
    )
    assert native.deliver(nexus, thread, {}, str(uuid4()), copies).outcome == "delivered", (
        "FRESH_SAFE_ATTEMPT_WAS_POISONED"
    )


def test_cold_owned_claude_wake_is_payload_free_fenced_and_delivers_later(
    tmp_path, fake_claude, isolated_environment, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    started = native.start("claude", fake.route()["cwd"], {}, "Wait for mail.", CLAUDE)
    thread = Thread(**started["address"])
    prior = machine.worker(thread.as_dict())
    with fake.state() as state:
        state["stop_job_stamp"] = int(prior["start_identity"]) - 1000
    native.stop(thread)
    owned = machine.worker(thread.as_dict())
    assert {k: owned[k] for k in ("native_id", "start_identity", "route")} == {
        k: prior[k] for k in ("native_id", "start_identity", "route")
    } and owned["state"] == "stopped", "STOP_REWROTE_SESSION_EVIDENCE"
    nexus = str(uuid4())
    assert native.probe(thread, fake.route()).outcome == "ready", (
        "STOPPED_EXISTING_SESSION_WAS_HELD"
    )
    control = isolated_environment.harness / "control.json"
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "unavailable",
                    "dispatch": "not_started",
                    "reason": "native-copy-refused",
                    "data": {"native_identity": {"native_id": "copy", "start_identity": 99}},
                }
            }
        )
    )
    refused = native.deliver(nexus, thread, fake.route(), str(uuid4()), message(nexus, thread))
    assert refused.outcome == "pending" and machine.worker(thread.as_dict()) == owned, (
        "SHARED_PATH_REFUSAL_CHANGED_CUSTODY"
    )
    # Model the shared path's payload-free revival with no input yet.
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "unavailable",
                    "dispatch": "not_started",
                    "data": {
                        "native_identity": {"native_id": owned["native_id"], "start_identity": 42},
                        "revived": True,
                    },
                }
            }
        )
    )
    result = native.deliver(nexus, thread, fake.route(), str(uuid4()), message(nexus, thread))
    sent = json.loads(
        (isolated_environment.harness / "requests.jsonl").read_text().splitlines()[-1]
    )
    assert not {"expected_identity", "require_existing_identity"} & set(sent), (
        "STAMP_GUARD_SENT_TO_SHARED_REVIVAL_PATH"
    )
    assert result.outcome == "pending" and not fake.frames, "COLD_WAKE_WAS_MISTAKEN_FOR_INPUT"
    assert machine.worker(thread.as_dict()) == owned, "REVIVAL_EVIDENCE_REWROTE_CUSTODY"
    control.write_text("{}")
    fake.live(thread.session_id)
    attempt = str(uuid4())
    native.deliver(nexus, thread, fake.route(), attempt, message(nexus, thread))
    result = until(
        lambda: native.reconcile(nexus, thread, fake.route(), attempt),
        lambda value: value.outcome == "delivered",
    )
    assert result.outcome == "delivered" and len(fake.frames) == 1, (
        "WOKEN_SESSION_LOST_RETAINED_MAIL"
    )

    # A successful stop command does not authorize adopting a substituted job.
    # Only a still-live process, an ambiguous pair of rows or an unreadable listing leaves the
    # stop unverified; cwd, job id and stamps are context, never identity.
    for changed in (
        {"pid": 999999},
        {"duplicate": True},
        {"listing_failure": True},
    ):
        stopped_fake = fake_claude()
        stopped_native = stopped_fake.native(machine)
        created = stopped_native.start("claude", stopped_fake.route()["cwd"], {}, "Wait.", CLAUDE)
        candidate = Thread(**created["address"])
        custody = machine.worker(candidate.as_dict())
        with stopped_fake.state() as data:
            if changed.get("duplicate"):
                data["duplicate_stop_row"] = True
            elif changed.get("listing_failure"):
                data["agents_error_after_stop"] = True
            else:
                data["post_stop"] = changed
        with monkeypatch.context() as mp:
            mp.setattr("folded.native.NATIVE_BUDGET", 0.5)
            try:
                stopped_native.stop(candidate)
            except DeliveryError as error:
                assert "stopped custody is unverified" in error.detail, (
                    "ACKNOWLEDGED_STOP_FAILURE_WAS_MISREPORTED_AS_CREATION"
                )
            else:
                raise AssertionError("POST_STOP_SUBSTITUTION_OR_LIVE_JOB_WAS_ATTESTED")
        assert machine.worker(candidate.as_dict()) == custody, (
            "UNVERIFIED_STOP_OBSERVATION_REPLACED_CUSTODY"
        )


@pytest.mark.parametrize("post_cwd", [None, "different"])
def test_worktree_stop_keeps_launch_route_and_checks_current_workspace(
    tmp_path, fake_claude, post_cwd
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    worker = native.start("claude", fake.route()["cwd"], {}, "", CLAUDE)
    thread = Thread(**worker["address"])
    owned = machine.worker(thread.as_dict())
    current = str(tmp_path / "current-worktree")
    with fake.state() as data:
        row = next(r for r in data["agents"] if r["sessionId"] == thread.session_id)
        row["cwd"] = current
        if post_cwd is not None:
            data["post_stop"] = {"cwd": str(tmp_path / post_cwd)}
    # The latest native cwd is context, not identity: a moved workspace still stops.
    assert native.stop(thread)["state"] == "stopped"
    assert machine.worker(thread.as_dict())["route"] == owned["route"]
    assert [c for c in fake.calls() if c[:1] == ["stop"]] == [["stop", owned["native_id"]]]


def test_real_helper_worktree_recovery_refuses_wrong_response_identity(
    tmp_path, fake_claude, isolated_environment
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    worker = native.start("claude", fake.route()["cwd"], {}, "", CLAUDE)
    thread = Thread(**worker["address"])
    owned = machine.worker(thread.as_dict())
    with fake.state() as data:
        row = next(r for r in data["agents"] if r["sessionId"] == thread.session_id)
        row.update(cwd=str(tmp_path / "current-worktree"), name="mutable-label")
        row["startedAt"] += 1000
    control = isolated_environment.harness / "control.json"
    for mode in ({"wrong_target": True}, {"response": {"target": {}}}):
        control.write_text(json.dumps(mode))
        result = native.probe(thread, fake.route())
        assert result.outcome == "pending" and result.detail == "harness-response-invalid"
        assert machine.worker(thread.as_dict()) == owned
    control.write_text("{}")
    assert native.probe(thread, fake.route()).outcome == "ready"
    updated = machine.worker(thread.as_dict())
    assert updated["route"] == owned["route"]
    assert updated == owned, "OBSERVATION_REWROTE_OWNED_RECORD"
    assert not fake.frames, "OBSERVATION_SENT_NATIVE_INPUT"


def test_lock_timeout_on_sending_attempt_reports_uncertain_never_pending(tmp_path, monkeypatch):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    nexus_id = str(uuid4())
    thread = Thread(machine.machine_id, "codex", str(uuid4()))
    route = {"cwd": str(tmp_path), "app_server_endpoint": "unix:///tmp/unused.sock"}
    attempt = str(uuid4())
    lock = native._lock(thread)
    lock.acquire()
    # Simulates Call 1 advancing the exact attempt to sending while holding the lock.
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.05)
    real_prepare = machine.prepare_attempt

    def prepare_then_claim(*args, **kwargs):
        prepared = real_prepare(*args, **kwargs)
        machine.claim_attempt(prepared["key"])
        return prepared

    monkeypatch.setattr(machine, "prepare_attempt", prepare_then_claim)
    try:
        result = native.deliver(nexus_id, thread, route, attempt, [])
    finally:
        lock.release()
    assert result.outcome == "uncertain", "SENDING_LOCK_TIMEOUT_RETURNED_PENDING"


def test_codex_stop_waits_for_session_lock_and_raises_declared_session_busy(tmp_path, monkeypatch):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "codex", str(uuid4()))
    route = {"cwd": str(tmp_path), "app_server_endpoint": "unix:///tmp/unused.sock"}
    machine.record_worker(thread.as_dict(), route, None, None, "created")
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.05)
    lock = native._lock(thread)
    lock.acquire()
    try:
        try:
            native.stop(thread)
            got = ("ok", None)
        except DeliveryError as exc:
            got = ("DeliveryError", exc.reason)
        except ValueError as exc:
            got = ("ValueError", str(exc))
    finally:
        lock.release()
    assert got == ("DeliveryError", "session-busy"), "CODEX_STOP_BYPASSED_LOCK_OR_UNDECLARED_REASON"
