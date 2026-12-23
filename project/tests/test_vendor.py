"""Real synthetic helper processes falsify identity, output and no-replay boundaries."""

import json
import time
from uuid import uuid4

import pytest

from folded.machine import Machine
from folded.model import Thread
from folded.native import Native
from folded.vendor import HarnessClient, HarnessFailure


def test_process_contract_refuses_misattribution_limits_and_pinned_artifact_drift(
    tmp_path, isolated_environment
):
    machine = Machine.create(tmp_path / "machine")
    client = HarnessClient(machine.root)
    target = {"vendor": "claude", "session_id": str(uuid4())}
    control = isolated_environment.harness / "control.json"
    for mode, reason in [
        ({"wrong_target": True}, "harness-response-invalid"),
        ({"wrong_correlation": True, "response": {}}, "harness-response-invalid"),
        ({"wrong_endpoint": True, "response": {}}, "harness-response-invalid"),
        ({"invalid": True}, "harness-response-invalid"),
        ({"stdout_bytes": 300000}, "harness-response-limit"),
        ({"exit": 2}, "harness-process-failed"),
        ({"sleep": 3}, "harness-deadline"),
    ]:
        selected_target = (
            {
                "vendor": "codex",
                "session_id": target["session_id"],
                "endpoint": "unix:///synthetic.sock",
            }
            if mode.get("wrong_endpoint")
            else target
        )
        control.write_text(json.dumps(mode))
        started = time.monotonic()
        try:
            client.call(
                "deliver",
                selected_target,
                str(uuid4()),
                deadline=started + 1.4,
                prompt="Synthetic input",
            )
        except HarnessFailure as caught:
            error = caught
        else:
            raise AssertionError("HELPER_FAILURE_AUTHORIZED_REPLAY_OR_WRONG_IDENTITY")
        assert (error.reason, error.possible) == (reason, True), (
            "HELPER_FAILURE_AUTHORIZED_REPLAY_OR_WRONG_IDENTITY"
        )
        assert time.monotonic() - started < 2, "CHATTER_OR_SLEEP_EVADED_HELPER_DEADLINE"
    control.write_text("{}")
    entry = isolated_environment.harness / "harness"
    entry.write_text(entry.read_text() + "\n# drift\n")
    with pytest.raises(HarnessFailure) as error:
        client.call("observe", target, "pin", deadline=time.monotonic() + 2)
    assert (error.value.reason, error.value.possible) == ("harness-profile-unavailable", False), (
        "UNQUALIFIED_ARTIFACT_WAS_INVOKED"
    )


def test_native_receipts_queue_cleanup_and_restart_do_not_replay(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    route = {"cwd": str(tmp_path)}
    nexus, attempt = str(uuid4()), str(uuid4())
    control = isolated_environment.harness / "control.json"
    queued = {"status": "ok", "dispatch": "queued", "reason": "queued"}
    control.write_text(json.dumps({"response": queued}))
    first = native.deliver(nexus, thread, route, attempt, [])
    assert first.outcome == "uncertain", "QUEUE_WAS_REPORTED_AS_USER_INPUT"
    native.reconcile(nexus, thread, route, attempt)
    assert machine.attempt(nexus, thread.as_dict(), attempt)["result"] == first.as_dict(), (
        "RECONCILIATION_ERASED_FIRST_ATTEMPT_EVIDENCE"
    )
    positive = {
        "status": "ok",
        "dispatch": "confirmed",
        "cleanup": "failed",
        "evidence": [
            {
                "kind": "user-input",
                "source": "vendor-transcript",
                "session_id": thread.session_id,
                "fingerprint": "a" * 64,
                "native_item_id": "consumed",
            }
        ],
    }
    control.write_text(json.dumps({"response": positive}))
    reopened = Native(Machine.open(machine.root))
    assert reopened.deliver(nexus, thread, route, attempt, []).outcome == "uncertain", (
        "RESTART_REPLAYED_UNCERTAIN_INPUT"
    )
    final = reopened.reconcile(nexus, thread, route, attempt)
    assert final.outcome == "delivered" and final.evidence["harness"]["cleanup"] == "failed", (
        "CLEANUP_FAILURE_ERASED_CONFIRMED_INPUT"
    )
    assert machine.attempt(nexus, thread.as_dict(), attempt)["result"]["outcome"] == "delivered"
    # A valid confirmed label without a user receipt is not evidence.
    control.write_text(json.dumps({"response": {**positive, "evidence": []}}))
    other = reopened.deliver(nexus, thread, route, str(uuid4()), [])
    assert other.outcome == "uncertain", "LABEL_WITHOUT_RECEIPT_BECAME_DELIVERY"

    compact = {
        **positive,
        "evidence": [
            {"kind": "user-input", "source": "vendor-transcript", "fingerprint": "a" * 64}
        ],
    }
    control.write_text(json.dumps({"response": compact}))
    assert reopened.deliver(nexus, thread, route, str(uuid4()), []).outcome == "uncertain", (
        "COMPACT_RECEIPT_WITHOUT_SESSION_BECAME_DELIVERY"
    )

    # Transport completion without a new native input record is possible input,
    # never a retry authorization or proof that the recipient consumed the task.
    mechanical = {
        "status": "uncertain",
        "dispatch": "possible",
        "reason": "input-evidence-unresolved",
        "data": {"mechanical": {"operation_completed": True, "stages": {}, "errors": []}},
    }
    control.write_text(json.dumps({"response": mechanical}))
    mechanical_attempt = str(uuid4())
    result = reopened.deliver(nexus, thread, route, mechanical_attempt, [])
    assert result.outcome == "uncertain", "MECHANICAL_COMPLETION_BECAME_INPUT_EVIDENCE"
    assert result.evidence["harness"]["data"] == mechanical["data"], (
        "MECHANICAL_COMPLETION_EVIDENCE_WAS_LOST"
    )
    journal = isolated_environment.harness / "requests.jsonl"
    before = journal.read_text()
    reopened = Native(Machine.open(machine.root))
    assert (
        reopened.deliver(nexus, thread, route, mechanical_attempt, []).as_dict() == result.as_dict()
    )
    assert journal.read_text() == before, "MECHANICALLY_COMPLETED_INPUT_WAS_REPLAYED"


def test_byte_bounded_reservation_skips_oversized_without_changing_mail(tmp_path):
    from folded.model import Coordinator, Envelope, canonical

    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("budget")["id"]
    store = machine.store(nexus)
    sender, recipient = (
        Coordinator(str(uuid4())),
        Thread(machine.machine_id, "claude", str(uuid4())),
    )
    store.register(sender, "sender")
    store.register(recipient, "recipient", {"cwd": str(tmp_path)})
    messages = [
        Envelope.new(nexus, sender, recipient, body)
        for body in ("large" * 1000, "small one", "small two")
    ]
    for envelope in messages:
        store.accept(envelope)
    tranche = store.reserve(recipient, max_bytes=2048)
    assert tranche is not None, "OVERSIZED_HEAD_BLOCKED_OR_DROPPED_FITTING_MAIL"
    assert len(canonical(tranche["messages"]).encode()) <= 2048, (
        "RESERVATION_EXCEEDED_TRANSPORT_LIMIT"
    )
    assert {row["message_id"] for row in tranche["messages"]} == {
        envelope.id for envelope in messages[1:]
    }, "OVERSIZED_HEAD_BLOCKED_OR_DROPPED_FITTING_MAIL"
    oversized = store.status(messages[0].id)
    assert (
        oversized["envelope"] == messages[0].as_dict()
        and oversized["deliveries"][0]["state"] == "pending"
    ), "LIMIT_REWROTE_OR_DISCARDED_ACCEPTED_ENVELOPE"
    before = oversized["deliveries"][0]["reason"]
    store.note_pending(recipient, "Temporarily unavailable")
    assert store.status(messages[0].id)["deliveries"][0]["reason"] == before, (
        "READINESS_ERASED_TRANSPORT_LIMIT_REASON"
    )


@pytest.mark.parametrize("mode", ["exit", "stderr", "held-pipe"])
def test_positive_receipt_survives_helper_process_cleanup_fault(
    tmp_path, isolated_environment, monkeypatch, mode
):
    machine = Machine.create(tmp_path / "machine")
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    response = {
        "status": "ok",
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
    fault = {
        "exit": {"exit_after_response": 1},
        "stderr": {"stderr_after_response": True},
        "held-pipe": {"hold_after_response": 3},
    }[mode]
    (isolated_environment.harness / "control.json").write_text(
        json.dumps({"response": response, **fault})
    )
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 1.5)
    result = Native(machine).deliver(str(uuid4()), thread, {}, str(uuid4()), [])
    assert result.outcome == "delivered", "COMPLETE_RECEIPT_WAS_ERASED_BY_PROCESS_CLEANUP"
    metadata = result.evidence["harness"]["consumer_process"]
    assert metadata["reason"] is not None and "SYNTHETIC-PRIVATE-OUTPUT" not in json.dumps(
        result.as_dict()
    ), "PROCESS_DIAGNOSTICS_LEAKED_OR_LOST_FAILURE"


@pytest.mark.parametrize(
    "case", ["invalid-endpoint", "unqualified-operation", "unqualified-identity", "expired-budget"]
)
def test_local_pre_spawn_refusal_is_durable_pending_without_helper(
    tmp_path, isolated_environment, monkeypatch, case
):
    from folded.model import DeliveryError
    from folded.service import Service

    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("preflight")["id"]
    vendor = "claude" if case == "unqualified-identity" else "codex"
    thread = Thread(machine.machine_id, vendor, str(uuid4()))
    route = {"cwd": str(tmp_path), "app_server_endpoint": "unix:///synthetic.sock"}
    profile = json.loads((machine.root / "harness.json").read_text())
    altered = json.loads(json.dumps(profile))
    if case == "invalid-endpoint":
        route["app_server_endpoint"] = "unix://"
    elif case == "unqualified-operation":
        altered["qualified_operations"]["codex"] = []
    elif case == "unqualified-identity":
        altered["qualified_features"]["claude"] = []
    else:
        monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.5)
    (machine.root / "harness.json").write_text(json.dumps(altered))
    native = Native(machine)
    if case == "unqualified-operation":
        with pytest.raises(DeliveryError) as refused:
            Service(machine, native).call(
                "register",
                {"address": thread.as_dict(), "handle": "disabled", "route": route},
                nexus,
            )
        assert refused.value.reason == "management-unverified", (
            "UNQUALIFIED_CAPABILITY_ALLOWED_REGISTRATION"
        )
    attempt = str(uuid4())
    result = native.deliver(nexus, thread, route, attempt, [])
    assert (
        result.outcome == "pending"
        and machine.attempt(nexus, thread.as_dict(), attempt)["result"]["outcome"] == "pending"
    ), "LOCAL_PRESEND_REFUSAL_BECAME_UNCERTAIN"
    journal = isolated_environment.harness / "requests.jsonl"
    assert not journal.exists(), "PRESPAWN_REFUSAL_STARTED_HELPER"
    (machine.root / "harness.json").write_text(json.dumps(profile))
    monkeypatch.setattr("folded.native.NATIVE_BUDGET", 10)
    route["app_server_endpoint"] = "unix:///synthetic.sock"
    (isolated_environment.harness / "control.json").write_text(
        json.dumps(
            {
                "response": {
                    "dispatch": "confirmed",
                    "evidence": [
                        {
                            "kind": "user-input",
                            "source": "vendor-transcript",
                            "session_id": thread.session_id,
                            "fingerprint": "b" * 64,
                        }
                    ],
                }
            }
        )
    )
    fresh = native.deliver(nexus, thread, route, str(uuid4()), [])
    assert fresh.outcome == "delivered", "LOCAL_REFUSAL_POISONED_FRESH_ATTEMPT"


def test_exit_two_invalid_refusal_preserves_cleanup_and_malformed_update_keeps_process_info(
    tmp_path, isolated_environment
):
    from folded.vendor import HarnessClient, HarnessFailure

    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    profile["qualified_operations"]["claude"].extend(["settings_update", "update"])
    (machine.root / "harness.json").write_text(json.dumps(profile))
    vendor = HarnessClient(machine.root)
    control = isolated_environment.harness / "control.json"
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "invalid",
                    "reason": "invalid-request",
                    "cleanup": "not_needed",
                    "target": None,
                    "correlation": None,
                    "data": {},
                },
                "exit_after_response": 2,
            }
        )
    )
    refusal = vendor.control(
        "settings_update",
        {"vendor": "claude", "session_id": str(uuid4())},
        {"model": "unknown"},
        timeout=5,
        end=1e12,
    )
    assert (refusal["status"], refusal["cleanup"]) == (
        "invalid",
        "not_needed",
    ), "EXIT_TWO_CLEANUP_CORRUPTED"
    control.write_text(json.dumps({"invalid": True}))
    details = None
    try:
        vendor.update("claude", True, 32768, timeout=5, end=1e12)
    except HarnessFailure as exc:
        details = exc.details
    assert details and details.get("returncode") == 0, "MALFORMED_UPDATE_DROPPED_PROCESS_INFO"


def test_multi_gate_evidence_verifies_harness_profile_once(
    tmp_path, isolated_environment, monkeypatch
):
    from folded.vendor import HarnessClient

    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for provider in ("claude", "codex"):
        profile["qualified_operations"][provider].extend(["maintenance_plan", "release_check"])
    (machine.root / "harness.json").write_text(json.dumps(profile))
    vendor = HarnessClient(machine.root)
    calls = 0
    real_verify = vendor._verify_profile

    def counting_verify(vendors):
        nonlocal calls
        calls += 1
        return real_verify(vendors)

    monkeypatch.setattr(vendor, "_verify_profile", counting_verify)
    (isolated_environment.harness / "control.json").write_text(
        json.dumps(
            {"response": {"data": {"providers": [{"vendor": "claude"}, {"vendor": "codex"}]}}}
        )
    )
    result = vendor.evidence(
        "maintenance_plan",
        {
            ("claude", "maintenance_plan"),
            ("codex", "maintenance_plan"),
            ("claude", "release_check"),
            ("codex", "release_check"),
        },
        {},
        timeout=5,
        end=1e12,
    )
    assert (result["status"], calls) == ("ok", 1), "MULTI_GATE_EVIDENCE_REHASHED_PROFILE"


def test_harness_call_child_ast_imports_only_stdlib_and_execute():
    import ast
    import sys

    from folded.vendor import HARNESS_CALL_PATH

    tree = ast.parse(HARNESS_CALL_PATH.read_text(encoding="utf-8"))
    stdlib = sys.stdlib_module_names | {"__future__"}
    lib_aliases: set[str] = set()
    imported_execute = False
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".", 1)[0]
                if top == "harness_library":
                    lib_aliases.add(alias.asname or top)
                else:
                    assert top in stdlib, f"NON_STDLIB_CHILD_IMPORT:{alias.name}"
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, "RELATIVE_CHILD_IMPORT"
            top = (node.module or "").split(".", 1)[0]
            if top == "harness_library":
                assert node.module == "harness_library", f"SUBMODULE_CHILD_IMPORT:{node.module}"
                for alias in node.names:
                    assert alias.name == "execute", f"FORBIDDEN_HARNESS_MEMBER:{alias.name}"
                    imported_execute = True
            else:
                assert top in stdlib, f"NON_STDLIB_CHILD_IMPORT:{node.module}"
        elif isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            if node.value.id in lib_aliases:
                assert node.attr == "execute", f"FORBIDDEN_HARNESS_ATTR:{node.attr}"
                imported_execute = True
    assert imported_execute, "CHILD_DID_NOT_IMPORT_EXECUTE"


def test_direct_library_import_pins_origin_venv_and_blocks_cli_and_decoys(tmp_path, monkeypatch):
    import hashlib
    import subprocess
    import sys
    from pathlib import Path

    from folded.vendor import CORE_ARTIFACT_FILES, HARNESS_CALL_PATH

    artifact = tmp_path / "pinned-harness"
    artifact.mkdir()
    trap_marker = tmp_path / "cli-trap.marker"
    decoy_marker = tmp_path / "decoy.marker"
    origin_log = tmp_path / "origin.json"
    (artifact / "harness").write_text(
        "#!/usr/bin/env python3\n"
        f"open({str(trap_marker)!r}, 'w').write('CLI_EXECUTED')\n"
        "raise SystemExit(99)\n",
        encoding="utf-8",
    )
    library_source = (
        "import hashlib, json, sys\n"
        "from pathlib import Path\n"
        "__all__ = ('execute',)\n"
        "def execute(request):\n"
        f"    Path({str(origin_log)!r}).write_text(json.dumps({{\n"
        "        'origin': str(Path(__file__).resolve()),\n"
        "        'sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),\n"
        "        'executable': sys.executable,\n"
        "        'prefix': sys.prefix,\n"
        "    }))\n"
        "    return {\n"
        "        'protocol': 'harness.v1',\n"
        "        'operation': request.get('operation'),\n"
        "        'target': request.get('target'),\n"
        "        'correlation': request.get('correlation'),\n"
        "        'status': 'ok',\n"
        "        'dispatch': 'not_started',\n"
        "        'evidence': [],\n"
        "        'cleanup': 'not_needed',\n"
        "        'reason': 'ok',\n"
        "        'observed_at': '2026-12-10T00:00:00Z',\n"
        "        'data': {\n"
        "            'name': request.get('name') or 'pinned-worker',\n"
        "            'source': 'explicit',\n"
        "            'prefix': None,\n"
        "            'canonical_cwd': request['cwd'],\n"
        "        },\n"
        "        'partial': False,\n"
        "        'truncated': False,\n"
        "    }\n"
    )
    (artifact / "harness_library.py").write_text(library_source, encoding="utf-8")
    for filename in CORE_ARTIFACT_FILES - {"harness_library.py"}:
        (artifact / filename).write_text("", encoding="utf-8")

    # Plant same-name decoys in cwd and PYTHONPATH.
    decoy_cwd = tmp_path / "cwd"
    decoy_pypath = tmp_path / "pypath"
    decoy_cwd.mkdir()
    decoy_pypath.mkdir()
    for decoy_dir in (decoy_cwd, decoy_pypath):
        (decoy_dir / "harness_library.py").write_text(
            f"open({str(decoy_marker)!r}, 'w').write('DECOY_LOADED')\n"
            "raise RuntimeError('decoy must not load')\n",
            encoding="utf-8",
        )
    monkeypatch.chdir(decoy_cwd)
    monkeypatch.setenv("PYTHONPATH", str(decoy_pypath))

    def make_profile(hashes: dict[str, str], *, python_sha256: str | None = None, ops=None):
        return {
            "protocol": "harness.v1",
            "python": sys.executable,
            "python_sha256": python_sha256
            or hashlib.sha256(Path(sys.executable).read_bytes()).hexdigest(),
            "root": str(artifact),
            "entrypoint": str(artifact / "harness"),
            "sha256": hashes,
            "qualified_operations": ops
            if ops is not None
            else {"claude": ["worker_name", "observe", "deliver"]},
            "qualified_features": {"claude": ["shared_revival"]},
        }

    hashes = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in artifact.iterdir()
        if p.is_file()
    }
    machine = Machine.create(tmp_path / "machine")
    (machine.root / "harness.json").write_text(json.dumps(make_profile(hashes)), encoding="utf-8")

    spawned: list[list[str]] = []
    real_popen = subprocess.Popen

    def spy_popen(command, *args, **kwargs):
        spawned.append([str(part) for part in command])
        return real_popen(command, *args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", spy_popen)

    client = HarnessClient(machine.root)
    work = tmp_path / "work"
    work.mkdir()
    result = client.worker_name(
        "claude", str(work), None, "pinned-worker", timeout=5, end=time.monotonic() + 20
    )
    assert result["status"] == "ok" and result["data"]["name"] == "pinned-worker"
    assert spawned == [[sys.executable, "-I", str(HARNESS_CALL_PATH), str(artifact.resolve())]], (
        "SPAWN_ARGV_MISMATCH"
    )
    assert not trap_marker.exists(), "CLI_POISON_TRAP_EXECUTED"
    assert not decoy_marker.exists(), "AMBIENT_DECOY_EXECUTED"
    observed = json.loads(origin_log.read_text(encoding="utf-8"))
    assert observed == {
        "origin": str((artifact / "harness_library.py").resolve()),
        "sha256": hashes["harness_library.py"],
        "executable": sys.executable,
        "prefix": sys.prefix,
    }

    # Pre-spawn refusals: missing module, wrong digest, wrong python hash, or unqualified op.
    origin_log.unlink()
    spawned.clear()
    for bad_profile, expected_reason in (
        (
            make_profile({k: v for k, v in hashes.items() if k != "harness_library.py"}),
            "harness-profile-unavailable",
        ),
        (
            make_profile({k: v for k, v in hashes.items() if k != "harness_runtime.py"}),
            "harness-profile-unavailable",
        ),
        (make_profile({**hashes, "harness_library.py": "0" * 64}), "harness-profile-unavailable"),
        (make_profile(hashes, python_sha256="0" * 64), "harness-profile-unavailable"),
        (make_profile(hashes, ops={"claude": []}), "harness-capability-unqualified"),
    ):
        (machine.root / "harness.json").write_text(json.dumps(bad_profile), encoding="utf-8")
        with pytest.raises(HarnessFailure) as exc:
            client.worker_name(
                "claude", str(work), None, "pinned-worker", timeout=5, end=time.monotonic() + 20
            )
        assert (exc.value.reason, exc.value.possible) == (expected_reason, False)
    assert spawned == [] and not origin_log.exists() and not trap_marker.exists()

    # Post-spawn import failure stays harness-process-failed (possible on deliver, not observe).
    (artifact / "harness_library.py").write_text("raise ImportError('broken')\n", encoding="utf-8")
    broken_hashes = {
        **hashes,
        "harness_library.py": hashlib.sha256(
            (artifact / "harness_library.py").read_bytes()
        ).hexdigest(),
    }
    (machine.root / "harness.json").write_text(
        json.dumps(make_profile(broken_hashes)), encoding="utf-8"
    )
    target = {"vendor": "claude", "session_id": str(uuid4())}
    for op, expected_possible in (("observe", False), ("deliver", True)):
        with pytest.raises(HarnessFailure) as exc:
            client.call(
                op,
                target,
                str(uuid4()),
                deadline=time.monotonic() + 5,
                **({"prompt": "hi"} if op == "deliver" else {}),
            )
        assert (exc.value.reason, exc.value.possible) == (
            "harness-process-failed",
            expected_possible,
        )
        assert (exc.value.details or {}).get("returncode") == 1


def test_compact_transport_evidence_dedups_changing_observed_at_and_drops_initial_result(
    tmp_path, isolated_environment
):
    from folded.model import Coordinator, canonical

    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("compact")["id"]
    store = machine.store(nexus)
    sender = Coordinator(str(uuid4()))
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    store.register(sender, "sender")
    store.register(thread, "worker", {"cwd": str(tmp_path)})

    env = store.prepare(sender, thread, "short task")
    store.accept(env)
    tranche = store.reserve(thread)
    store.begin_transmission(tranche["attempt"])

    control = isolated_environment.harness / "control.json"
    native = Native(machine)
    route = {"cwd": str(tmp_path)}
    attempt = tranche["attempt"]
    raw_blob = {"transcript_tail": "x" * 20000}

    # Initial uncertain deliver with a 20 KB Harness data blob and normal consumer_process.
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "uncertain",
                    "dispatch": "possible",
                    "cleanup": "ok",
                    "reason": "input-evidence-unresolved",
                    "observed_at": "2026-12-13T00:00:00Z",
                    "data": raw_blob,
                }
            }
        )
    )
    initial = native.deliver(nexus, thread, route, attempt, tranche["messages"])
    store.report(
        env.id,
        thread,
        attempt,
        initial.outcome,
        {
            **initial.evidence,
            "message_id": env.id,
            "recipient": thread.as_dict(),
            "source": "native-executor",
            "detail": initial.detail,
        },
    )

    # 5 repeated uncertain reconciliations with changing observed_at and 20 KB data blobs.
    for sec in range(1, 6):
        control.write_text(
            json.dumps(
                {
                    "response": {
                        "status": "uncertain",
                        "dispatch": "possible",
                        "cleanup": "ok",
                        "reason": "input-evidence-unresolved",
                        "observed_at": f"2026-12-13T00:00:0{sec}Z",
                        "data": raw_blob,
                    }
                }
            )
        )
        rec = native.reconcile(nexus, thread, route, attempt)
        store.report(
            env.id,
            thread,
            attempt,
            rec.outcome,
            {
                **rec.evidence,
                "message_id": env.id,
                "recipient": thread.as_dict(),
                "source": "native-executor",
                "detail": rec.detail,
            },
        )

    mid_evidence = store.status(env.id)["deliveries"][0]["evidence"]
    # Initial deliver (1) + 1 deduplicated reconcile row across all 5 changing observed_at polls.
    assert len(mid_evidence) == 2, "CHANGING_OBSERVED_AT_BROKE_RECONCILE_DEDUP"

    # Confirmed reconciliation preserves exact receipt identity, drops initial_result and raw blobs.
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "ok",
                    "dispatch": "confirmed",
                    "cleanup": "ok",
                    "observed_at": "2026-12-13T00:01:00Z",
                    "data": raw_blob,
                    "evidence": [
                        {
                            "kind": "user-input",
                            "source": "vendor-transcript",
                            "session_id": thread.session_id,
                            "fingerprint": "b" * 64,
                            "native_item_id": "item-42",
                            "observed_at": "2026-12-13T00:01:00Z",
                        }
                    ],
                }
            }
        )
    )
    final = native.reconcile(nexus, thread, route, attempt)
    store.report(
        env.id,
        thread,
        attempt,
        final.outcome,
        {
            **final.evidence,
            "message_id": env.id,
            "recipient": thread.as_dict(),
            "source": "native-executor",
            "detail": final.detail,
        },
    )
    all_evidence = store.status(env.id)["deliveries"][0]["evidence"]
    confirmed = all_evidence[-1]
    assert (
        confirmed.get("native_item_id") == "item-42"
        and confirmed.get("fingerprint") == "b" * 64
        and "initial_result" not in confirmed
        and "observed_at" not in confirmed.get("harness", {})
        and "data" not in confirmed.get("harness", {})
        and len(canonical(all_evidence).encode("utf-8")) < 2048
    ), "EVIDENCE_COMPACTION_FAILED_OR_KEPT_BLOAT"

    # Repeated pending retries across fresh attempt UUIDs deduplicate to 1 evidence row.
    pending_msg = store.prepare(sender, thread, "retry pending")
    store.accept(pending_msg)
    for _ in range(4):
        tr = store.reserve(thread)
        store.report(
            pending_msg.id,
            thread,
            tr["attempt"],
            "pending",
            {
                "harness": {
                    "operation": "deliver",
                    "status": "unavailable",
                    "dispatch": "not_started",
                    "reason": "busy",
                },
                "message_id": pending_msg.id,
                "recipient": thread.as_dict(),
                "source": "native-executor",
                "detail": "busy",
            },
        )
    assert len(store.status(pending_msg.id)["deliveries"][0]["evidence"]) == 1, (
        "REPEATED_PENDING_RETRIES_BLOATED_EVIDENCE"
    )
