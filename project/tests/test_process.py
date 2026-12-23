"""Actual owned-process recovery, runnable coordinator example and wheel resource proofs."""

import io
import json
import os
import runpy
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

import pytest

from folded.client import Client
from folded.machine import Machine
from folded.model import Thread

EXAMPLE = Path(__file__).resolve().parents[1] / "examples" / "coordinator_demo.py"


class DemoProcess:
    """Own the walkthrough's whole foreground group, including exception-path cleanup."""

    def __init__(self, directory, *, interactive=False, enter=False, script=EXAMPLE):
        self.directory = directory / uuid4().hex
        self.directory.mkdir()
        self.stdout_path = self.directory / "stdout.log"
        self.stderr_path = self.directory / "stderr.log"
        self.stdout = self.stdout_path.open("w")
        self.stderr = self.stderr_path.open("w")
        self.process = subprocess.Popen(
            [sys.executable, str(script), *(["--interactive"] if interactive else [])],
            cwd=directory,
            stdin=subprocess.PIPE,
            stdout=self.stdout,
            stderr=self.stderr,
            text=True,
            start_new_session=True,
        )
        self.group = self.process.pid
        self.terminal = False
        self.interrupted = False
        if enter:
            self.process.stdin.write("\n")
            self.process.stdin.flush()
            self.process.stdin.close()

    def output(self):
        return self.stdout_path.read_text()

    def diagnostics(self):
        return self.stderr_path.read_text()

    def metadata(self):
        for line in self.diagnostics().splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict) and "owned_server" in value:
                return value["owned_server"]
        return None

    def wait(self, timeout):
        return self.process.wait(timeout=timeout)

    def group_alive(self):
        if self.terminal:
            return False
        try:
            os.killpg(self.group, 0)
            return True
        except ProcessLookupError:
            if self.process.poll() is not None:
                self.terminal = True
            return False

    def signal(self, sig):
        if self.terminal:
            return
        if sig == signal.SIGINT:
            self.interrupted = True
        try:
            os.killpg(self.group, sig)
        except ProcessLookupError:
            pass

    def _terminate_owned_group(self):
        if self.group_alive():
            self.signal(signal.SIGTERM if self.interrupted else signal.SIGINT)
        try:
            self.process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            self.signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.signal(signal.SIGKILL)
                self.process.wait(timeout=5)
        for sig in [signal.SIGTERM, signal.SIGKILL]:
            if not self.group_alive():
                break
            self.signal(sig)
            until = time.monotonic() + 3
            while self.group_alive() and time.monotonic() < until:
                time.sleep(0.02)
        assert not self.group_alive(), "OWNED DEMO GROUP DID NOT TERMINATE"

    def _cleanup_owned_state(self):
        metadata = self.metadata()
        if metadata:
            state = Path(metadata["state_directory"])
            parent = state.parent
            if parent.exists():
                assert parent.name.startswith(("folded-coordinator-", "folded-diagnostics-"))
                assert parent.is_relative_to(Path(tempfile.gettempdir()).resolve())
                assert Machine.open(state).machine_id == metadata["machine_id"]
                shutil.rmtree(parent)

    def close(self):
        try:
            self._terminate_owned_group()
            self._cleanup_owned_state()
        finally:
            if not self.process.stdin.closed:
                self.process.stdin.close()
            self.stdout.close()
            self.stderr.close()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


def test_process_crash_after_possible_input_recovers_without_sender_or_native_replay(
    tmp_path, fake_codex
):
    owned_server = runpy.run_path(str(EXAMPLE))["OwnedServer"]
    machine = Machine.create(tmp_path / "machine")
    fake_codex.queue_gate = threading.Event()
    try:
        with owned_server(machine) as server:
            client = Client(machine)
            nexus = client.call("nexus.create", {"name": "recovery"})["nexus_id"]
            sender = client.call("coordinator.create", {"handle": "clu"}, nexus)["address"]
            recipient = Thread(machine.machine_id, "codex", fake_codex.session_id)
            client.call(
                "register",
                dict(
                    address=recipient.as_dict(),
                    handle="native",
                    route=dict(cwd=str(tmp_path), app_server_endpoint=fake_codex.endpoint),
                ),
                nexus,
            )
            envelope = client.prepare(nexus, sender, recipient.as_dict(), "Crash-window input")
            client.submit(envelope)
            assert fake_codex.queue_entered.wait(timeout=5), "NATIVE INPUT WINDOW WAS NOT REACHED"
            before = machine.store(nexus).status(envelope.id)
            copy = before["deliveries"][0]
            journal = machine.attempt(nexus, recipient.as_dict(), copy["attempt"])
            assert (copy["state"], copy["transmitting"], journal["phase"], journal["result"]) == (
                "in_flight",
                True,
                "sending",
                None,
            ), "CRASH DID NOT CROSS DURABLE TRANSMISSION BOUNDARIES"
            server.process.kill()
            assert (server.process.wait(timeout=5), server.process.poll()) == (
                -signal.SIGKILL,
                -signal.SIGKILL,
            ), "OWNED SERVER CRASH WAS NOT OBSERVED"
            assert not fake_codex.items.get(recipient.session_id), "NATIVE EVIDENCE PRECEDED CRASH"
            fake_codex.queue_gate.set()
            until = time.monotonic() + 3
            while not fake_codex.items.get(recipient.session_id) and time.monotonic() < until:
                time.sleep(0.01)
            assert fake_codex.items.get(recipient.session_id), "NATIVE PEER DID NOT RECORD INPUT"
            persisted = Machine.open(machine.root)
            assert (
                persisted.store(nexus).status(envelope.id)["deliveries"][0]["state"] == "in_flight"
            )
            server.start()
            until = time.monotonic() + 5
            while time.monotonic() < until:
                after = client.call("status", {"message_id": envelope.id}, nexus)
                if after["deliveries"][0]["state"] == "delivered":
                    break
                time.sleep(0.02)
            final = after["deliveries"][0]
            recovered = [e for e in final["evidence"] if e.get("source") == "startup-recovery"]
            assert (
                persisted.machine_id,
                after["nexus_id"],
                after["message_id"],
                after["envelope"],
                after["accepted_at"],
                final["attempt"],
                final["state"],
                [(e["state"], e["transmission_begun"]) for e in recovered],
                len(fake_codex.queues),
                len(fake_codex.items[recipient.session_id]),
            ) == (
                machine.machine_id,
                nexus,
                envelope.id,
                envelope.as_dict(),
                before["accepted_at"],
                copy["attempt"],
                "delivered",
                [("uncertain", True)],
                1,
                1,
            ), "PROCESS RESTART LOST EXACT EVIDENCE OR REPLAYED NATIVE INPUT"
            native_item = fake_codex.items[recipient.session_id][0]["item"]
            recorded = machine.attempt(nexus, recipient.as_dict(), copy["attempt"])
            positive = [e for e in final["evidence"] if e.get("native_item_id")]
            durable_result = recorded["result"] or {}
            assert (
                fake_codex.queues[0]["clientUserMessageId"],
                recorded["phase"],
                durable_result.get("outcome"),
                durable_result.get("evidence", {}).get("native_item_id"),
                [e["native_item_id"] for e in positive],
                native_item["content"][0]["text"],
            ) == (
                copy["attempt"],
                "sending",
                "delivered",
                native_item["id"],
                [native_item["id"]],
                journal["payload"],
            ), "RESTART CONFIRMATION DID NOT MATCH THE ORIGINAL NATIVE ATTEMPT"
            assert client.machine.envelope(envelope.id) == envelope.as_dict()
        assert (server.process.returncode, server.graceful_stop) == (-signal.SIGTERM, True), (
            "RESTARTED SERVER DID NOT DRAIN NORMALLY"
        )
    finally:
        fake_codex.queue_gate.set()


def test_standalone_coordinator_walkthrough_uses_retained_inboxes_and_exact_domains(tmp_path):
    with DemoProcess(tmp_path) as observed:
        assert observed.wait(30) == 0, observed.output() + observed.diagnostics()
        value = json.loads(observed.output())
    assert (
        value["accepted_id"],
        value["retry_id"],
        value["inbox_ids"],
        value["state_after_read"],
        value["state_after_acknowledge"],
        value["reply_to"],
        value["reply_inbox_ids"],
        value["room_recipients"],
        value["room_history_ids"],
        value["second_nexus_inbox"],
        value["server_stopped"],
        value["temporary_state_removed"],
    ) == (
        value["message_id"],
        value["message_id"],
        [value["message_id"]],
        "pending",
        "delivered",
        value["message_id"],
        [value["reply_id"]],
        [value["recipient"]],
        [value["room_message_id"]],
        [],
        True,
        True,
    ), "STANDALONE COORDINATOR CONTRACT WAS NOT DEMONSTRATED"
    assert value["coordinator"] != value["recipient"]
    assert value["nexus_id"] != value["second_nexus_id"], "EXPLICIT NEXUS DOMAINS WERE MERGED"
    with DemoProcess(tmp_path, interactive=True, enter=True) as interactive:
        assert interactive.wait(30) == 0, interactive.output() + interactive.diagnostics()
        output = interactive.output()
        final = json.loads(output[output.rfind("\n{") + 1 :])
        assert (
            "Service is running." in output,
            final["server_stopped"],
            final["temporary_state_removed"],
        ) == (True, True, True), "INTERACTIVE ENTER DID NOT FINISH ITS TEMPORARY SERVICE"


def test_wheel_exports_complete_plugin_resources_away_from_the_source(tmp_path):
    package = Path(__file__).resolve().parents[1]
    output = tmp_path / "wheel"
    built = subprocess.run(
        [
            "uv",
            "build",
            "--offline",
            "--wheel",
            "--no-build-isolation",
            "--python",
            sys.executable,
            "--no-create-gitignore",
            "--out-dir",
            str(output),
            str(package),
        ],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert built.returncode == 0, "WHEEL BUILD FAILED: " + built.stdout + built.stderr
    wheels = list(output.glob("*.whl"))
    assert len(wheels) == 1, "WHEEL ARTIFACT IS MISSING OR AMBIGUOUS"
    script = """
import json,sys
from pathlib import Path
from zipfile import ZipFile
wheel=Path(sys.argv[1]);sys.path.insert(0,str(wheel))
import folded,folded.cli
assert str(folded.__file__).startswith(str(wheel)), 'SOURCE IMPORT HID A BROKEN WHEEL'
assert str(folded.cli.__file__).startswith(str(wheel)), 'SOURCE CLI HID A BROKEN WHEEL'
with ZipFile(wheel) as archive:
    entry=next(n for n in archive.namelist() if n.endswith('.dist-info/entry_points.txt'))
    assert 'folded = folded.cli:main' in archive.read(entry).decode(), (
        'MISSING INSTALLED ENTRYPOINT')
    record=next(n for n in archive.namelist() if n.endswith('.dist-info/RECORD'))
    entries={line.split(',')[0] for line in archive.read(record).decode().splitlines()}
    resources={'folded/plugin_assets/'+n for n in ['plugin.json','mcp.json','README.md']}
    assert resources <= entries, 'WHEEL RECORD OMITTED PLUGIN RESOURCES'
args=['plugin','--output',str(Path.cwd()/'FoldedSpace'),'--url','https://folded.example']
assert folded.cli.main(args)==0, 'WHEEL PLUGIN EXPORT FAILED'
root=Path.cwd()/'FoldedSpace';before={p.name:p.read_bytes() for p in root.iterdir()}
manifest=json.loads(before['plugin.json']);mcp=json.loads(before['mcp.json'])
assert set(before)=={'plugin.json','mcp.json','README.md'}, 'WHEEL OMITTED PLUGIN RESOURCES'
assert manifest['extensions']['com.openai']['interface']['displayName']=='FoldedSpace'
assert set(mcp['mcpServers'])=={'folded-space'}
assert mcp['mcpServers']['folded-space']['url']=='https://folded.example/mcp'
assert b'FoldedSpace' in before['README.md'], 'WHEEL README IS MISSING'
assert folded.cli.main(args)==1, 'WHEEL EXPORT OVERWROTE EXISTING CONTENT'
assert before=={p.name:p.read_bytes() for p in root.iterdir()}, (
    'WHEEL EXPORT MUTATED EXISTING CONTENT')
print('WHEEL_RESOURCE_BOUNDARY_OK')
"""
    exported = subprocess.run(
        [sys.executable, "-I", "-S", "-c", script, str(wheels[0])],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": ""},
        text=True,
        capture_output=True,
        timeout=15,
    )
    assert exported.returncode == 0 and "WHEEL_RESOURCE_BOUNDARY_OK" in exported.stdout, (
        "BUILT WHEEL DID NOT PRESERVE THE RESOURCE BOUNDARY: " + exported.stdout + exported.stderr
    )


def test_interactive_walkthrough_interrupt_reaps_child_and_removes_its_state(tmp_path):
    with DemoProcess(tmp_path, interactive=True) as observed:
        until = time.monotonic() + 10
        while time.monotonic() < until:
            text = observed.output()
            if "Press Enter here" in text:
                break
            assert observed.process.poll() is None, observed.diagnostics()
            time.sleep(0.02)
        assert "Press Enter here" in text, "INTERACTIVE SERVICE NEVER BECAME AVAILABLE"
        values, _ = json.JSONDecoder().raw_decode(text)
        commands = [shlex.split(line) for line in text.splitlines() if " --state " in line]
        command = commands[0]
        state_path = Path(command[command.index("--state") + 1])
        assert state_path.is_dir()
        metadata = observed.metadata()
        assert metadata["machine_id"] == values["machine_id"]
        assert os.getpgid(metadata["pid"]) == observed.group, "SERVER ESCAPED OWNED DEMO GROUP"
        with urlopen(values["server_url"] + "/health", timeout=0.5) as response:
            assert json.load(response)["machine_id"] == values["machine_id"]
        invoked = [
            subprocess.run(command, cwd=tmp_path, text=True, capture_output=True, timeout=10)
            for command in commands
        ]
        assert len(invoked) == 5 and all(r.returncode == 0 for r in invoked), (
            "PRINTED COMMANDS DID NOT OPERATE THE LIVE DEMO: "
            + repr([(r.returncode, r.stdout, r.stderr) for r in invoked])
        )
        results = [json.loads(r.stdout) for r in invoked]
        assert (
            results[0]["messages"][0]["message_id"],
            results[1]["deliveries"][0]["state"],
            results[2]["envelope"]["reply_to"],
            results[2]["envelope"]["to"],
            results[3]["messages"][0]["message_id"],
            results[4]["messages"],
        ) == (
            values["room_message_id"],
            "delivered",
            values["room_message_id"],
            values["coordinator"],
            values["room_message_id"],
            [],
        ), "PRINTED COMMANDS CHANGED INBOX OR NEXUS SEMANTICS"
        observed.signal(signal.SIGINT)
        assert observed.wait(20) == 130, (
            "INTERRUPT OUTCOME WAS NOT PRESERVED: " + observed.diagnostics()
        )
        health_open = False
        try:
            with urlopen(values["server_url"] + "/health", timeout=0.2):
                health_open = True
        except (URLError, OSError):
            pass
        assert (state_path.parent.exists(), health_open, observed.group_alive()) == (
            False,
            False,
            False,
        ), "INTERRUPT DID NOT CLEAN ITS STATE AND SERVICE"


def test_demo_timeout_guard_cleans_its_owned_process_group(tmp_path, monkeypatch):
    observed = DemoProcess(tmp_path, interactive=True)
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            with observed:
                until = time.monotonic() + 10
                while "Press Enter here" not in observed.output() and time.monotonic() < until:
                    assert observed.process.poll() is None, observed.diagnostics()
                    time.sleep(0.02)
                assert "Press Enter here" in observed.output(), "TIMEOUT SETUP DID NOT REACH INPUT"
                observed.wait(0.05)
        assert not observed.group_alive(), "TIMEOUT LEFT AN OWNED DEMO PROCESS GROUP"
        assert observed.process.returncode == 130, "TIMEOUT CLEANUP DID NOT FORWARD INTERRUPTION"
        calls = []
        with monkeypatch.context() as stale_number:
            stale_number.setattr(os, "killpg", lambda group, sig: calls.append((group, sig)))
            alive = observed.group_alive()
            observed.signal(signal.SIGTERM)
        assert (alive, calls) == (False, []), "TERMINAL GROUP WAS REPROBED OR RESIGNALLED"
    finally:
        # Independent safety readback still runs if the controller itself is faulted.
        if observed.group_alive():
            observed._terminate_owned_group()
        observed._cleanup_owned_state()
        for stream in [observed.process.stdin, observed.stdout, observed.stderr]:
            if not stream.closed:
                stream.close()


def test_owned_start_failure_retains_identity_and_cleanup_context(tmp_path, monkeypatch):
    owned_server = runpy.run_path(str(EXAMPLE))["OwnedServer"]
    machine = Machine.create(tmp_path / "machine")
    server = owned_server(machine)
    ticks = iter([0, 0, 100])
    monkeypatch.setitem(
        owned_server.start.__globals__,
        "time",
        SimpleNamespace(
            monotonic=lambda: next(ticks),
            sleep=lambda delay: None,
        ),
    )
    monkeypatch.setitem(
        owned_server.start.__globals__,
        "urlopen",
        lambda *args, **kwargs: io.StringIO('{"unrelated":"health"}'),
    )
    original_stop = server.stop

    def cleanup_with_diagnostic():
        original_stop()
        raise RuntimeError("synthetic cleanup diagnostic")

    monkeypatch.setattr(server, "stop", cleanup_with_diagnostic)
    error = None
    try:
        with server:
            raise AssertionError("NONMATCHING HEALTH WAS ACCEPTED")
    except (RuntimeError, KeyError) as observed:
        error = observed
    finally:
        if server.process is not None and server.process.poll() is None:
            server.process.kill()
            server.process.wait(timeout=5)
        server.log.close()
    assert (
        isinstance(error, RuntimeError),
        machine.machine_id in str(error),
        "did not become healthy" in str(error),
        "Cleanup:" in str(error),
        server.process.poll() is not None,
    ) == (True, True, True, True, True), "STARTUP FAILURE LOST IDENTITY OR CLEANUP CONTEXT"


def test_disposable_diagnostics_demo_has_partial_unavailable_and_owned_cleanup(tmp_path):
    script = EXAMPLE.with_name("diagnostics_demo.py")
    with DemoProcess(tmp_path, script=script) as observed:
        assert observed.wait(30) == 0, observed.output() + observed.diagnostics()
        result = json.loads(observed.output())
    assert (
        result["synthetic_only"]
        and len(result["sessions"]["sessions"]) == 2
        and result["trace"]["partial"]
        and result["partial_snapshot"]["partial"]
        and result["unavailable_snapshot"]["status"] == "unavailable"
    ), "DIAGNOSTIC_DEMO_DID_NOT_EXPOSE_PARTIAL_AND_UNAVAILABLE_EVIDENCE"
    assert result["server_stopped"] and result["temporary_state_removed"], (
        "DIAGNOSTIC_DEMO_LEFT_OWNED_RESOURCES"
    )


def test_bounded_daemon_logs_rotate_by_size_and_age_across_sustained_writes_and_restart(tmp_path):
    import socket
    from datetime import UTC, datetime, timedelta

    from folded.cli import main
    from folded.logs import BoundedLogManager

    now = [datetime(2026, 6, 1, 12, 0, tzinfo=UTC)]
    log_dir = tmp_path / "unit-logs"
    log_dir.mkdir()
    last_archive = log_dir / "stdout.20260501T000000Z.999999.log"
    last_archive.touch()
    os.utime(last_archive, (now[0].timestamp(), now[0].timestamp()))
    manager = BoundedLogManager(
        log_dir,
        max_bytes=8192,
        max_age_days=7,
        rotate_bytes=2048,
        wall_clock=lambda: now[0],
    )
    try:
        for index in range(60):
            manager.stdout.write(f"stdout-line-{index:03d} " + ("a" * 300) + "\n")
            manager.stderr.write(f"stderr-line-{index:03d} " + ("b" * 300) + "\n")
        # Single chunk larger than rotate_bytes must still keep aggregate bytes bounded.
        manager.stderr.write("burst-" + ("x" * 5000) + "\n")
        unit_status = manager.status()
        disk_total = sum(p.stat().st_size for p in log_dir.iterdir() if p.is_file())
        assert (
            unit_status["total_bytes"] == disk_total,
            unit_status["total_bytes"] <= 8192,
            unit_status["archive_count"] >= 1,
            (log_dir / "stdout.log").exists(),
            (log_dir / "stderr.log").exists(),
        ) == (True, True, True, True, True), "LOG_MANAGER_EXCEEDED_AGGREGATE_BYTE_LIMIT"
    finally:
        manager.close()

    # Age-prune expired archives and preserve monotonic archive naming across restart.
    stale_archive = log_dir / "stderr.20260501T000000Z.000001.log"
    stale_archive.write_bytes(b"stale" * 100)
    old_ts = (now[0] - timedelta(days=10)).timestamp()
    os.utime(stale_archive, (old_ts, old_ts))
    now[0] = now[0] + timedelta(days=8)
    reopened = BoundedLogManager(
        log_dir,
        max_bytes=8192,
        max_age_days=7,
        rotate_bytes=2048,
        wall_clock=lambda: now[0],
    )
    try:
        pruned = reopened.prune()
        assert not stale_archive.exists(), "EXPIRED_LOG_ARCHIVE_SURVIVED_RESTART_PRUNE"
        assert pruned["total_bytes"] == 0, "EXPIRED_ACTIVE_AND_ARCHIVE_LOGS_NOT_PRUNED"
        # A slow trickle must not refresh a segment's age across appends and rotation.
        reopened.stdout.write("old")
        now[0] += timedelta(hours=12)
        reopened.stdout.write("also old")
        now[0] += timedelta(days=7)
        reopened.stdout.write("recent")
        assert [p.read_text() for p in log_dir.iterdir()] == ["recent"], (
            "APPEND_EXTENDED_ACTIVE_LOG_LIFETIME"
        )
        for index in range(20):
            reopened.stdout.write(f"after-restart-{index:02d} " + ("c" * 300) + "\n")
        after_restart = reopened.status()
        assert after_restart["total_bytes"] <= 8192 and after_restart["archive_count"] >= 1, (
            "REOPENED_LOG_MANAGER_DID_NOT_ROTATE_WITHIN_BUDGET"
        )
    finally:
        reopened.close()

    machine = Machine.create(tmp_path / "machine")
    assert main(["serve", "--state", str(machine.root), "--log-max-bytes", "8192"]) == 1, (
        "LOG_FLAGS_WITHOUT_LOG_DIR_WERE_NOT_REFUSED"
    )

    # Real `folded serve --log-dir` startup pruning, live rotation, machine.storage.logs, restart.
    serve_logs = tmp_path / "serve-logs"
    serve_logs.mkdir()
    expired_serve_log = serve_logs / "stdout.20260101T000000Z.000001.log"
    expired_serve_log.write_bytes(b"expired-archive\n" * 100)
    expired_ts = time.time() - (45 * 86400)
    os.utime(expired_serve_log, (expired_ts, expired_ts))
    oversized_active = serve_logs / "stdout.log"
    oversized_active.write_bytes(b"legacy-unbounded-stdout\n" * 1000)

    def start_serve(port: int) -> subprocess.Popen[str]:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "folded.cli",
                "serve",
                "--state",
                str(machine.root),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-dir",
                str(serve_logs),
                "--log-max-bytes",
                "16384",
                "--log-max-age-days",
                "30",
                "--log-rotate-bytes",
                "4096",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        until = time.monotonic() + 15
        while time.monotonic() < until:
            assert proc.poll() is None, proc.stderr.read() if proc.stderr else "SERVE_EXITED"
            try:
                with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as resp:
                    if json.loads(resp.read())["machine_id"] == machine.machine_id:
                        return proc
            except (URLError, OSError, ValueError):
                time.sleep(0.05)
        stop_serve(proc)
        raise AssertionError("BOUNDED_LOG_SERVER_DID_NOT_BECOME_HEALTHY")

    def stop_serve(proc: subprocess.Popen[str]) -> None:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        for stream in (proc.stdout, proc.stderr):
            if stream is not None and not stream.closed:
                stream.close()

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    proc = start_serve(port)
    try:
        assert not expired_serve_log.exists(), "SERVE_STARTUP_DID_NOT_PRUNE_EXPIRED_ARCHIVE"
        client = Client(Machine.open(machine.root))
        for _ in range(80):
            with urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                resp.read()
        storage1 = client.call("machine.storage", {})
        logs1 = storage1["logs"]
        disk1 = sum(p.stat().st_size for p in serve_logs.iterdir() if p.is_file())
        assert (
            logs1 is not None,
            logs1["directory"] == str(serve_logs),
            logs1["max_bytes"] == 16384,
            logs1["max_age_days"] == 30,
            logs1["rotate_bytes"] == 4096,
            0 < logs1["total_bytes"] <= 16384,
            disk1 <= 16384,
            logs1["archive_count"] >= 1,
        ) == (True, True, True, True, True, True, True, True), (
            "SERVE_BOUNDED_LOGS_DID_NOT_ROTATE_AND_REPORT_WITHIN_LIMIT"
        )
    finally:
        stop_serve(proc)

    proc2 = start_serve(port)
    try:
        client = Client(Machine.open(machine.root))
        for _ in range(40):
            with urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                resp.read()
        storage2 = client.call("machine.storage", {})
        logs2 = storage2["logs"]
        disk2 = sum(p.stat().st_size for p in serve_logs.iterdir() if p.is_file())
        assert logs2 is not None and 0 < logs2["total_bytes"] <= 16384 and disk2 <= 16384, (
            "RESTARTED_SERVE_EXCEEDED_LOG_BUDGET"
        )
    finally:
        stop_serve(proc2)
