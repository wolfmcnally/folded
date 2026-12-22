"""Isolated synthetic CLI contracts; never run an installed harness or live machine."""

import json
import stat
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest

from folded.client import Client
from folded.machine import Machine
from folded.model import DeliveryError, Thread
from folded.native import Native

CLAUDE = {"model": "opus", "effort": "medium"}


def roster_first(cli):
    """Answer the pre-launch roster read with an empty roster, then hand every call to cli.
    The launch reads the roster once after its fence and before --bg; cli sees the rest."""
    launched = []

    def wrapped(args, cwd, deadline):
        if not launched and args == ["agents", "--json", "--all"]:
            return subprocess.CompletedProcess(args, 0, "[]", "")
        launched.append(True)
        return cli(args, cwd, deadline)

    return wrapped


CODEX = {"model": "gpt-6.1-sol", "effort": "high"}


def test_vendor_generated_identity_is_bound_and_receipts_survive_reopen(tmp_path, fake_claude):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    native = fake.native(machine)
    result = native.start("claude", fake.route()["cwd"], {}, "synthetic no-op", CLAUDE)
    assert result["address"]["session_id"] != result["launch_attempt_id"], (
        "ATTEMPT_TOKEN_BECAME_NATIVE_ID"
    )
    directory = machine.root / "launch-attempts" / result["launch_attempt_id"]
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700, "JOURNAL_DIRECTORY_PRIVACY_LOST"
    assert all(stat.S_IMODE(p.stat().st_mode) == 0o600 for p in directory.iterdir()), (
        "JOURNAL_FILE_PRIVACY_LOST"
    )
    launch = native.launch_attempts()[0]
    assert launch["state"] == "created", "VERIFIED_BINDING_RECEIPT_LOST"
    worker = machine.worker(result["address"])
    assert worker["native_id"] == launch["native_id"] and launch["state"] == "created"
    launches = [call for call in fake.calls() if call[0] == "--bg"]
    assert fake.calls()[0] == ["agents", "--json", "--all"], "ROSTER_SNAPSHOT_NOT_FIRST"
    assert launches[0] == [
        "--bg",
        "--name",
        launch["correlation_name"],
        "--model",
        "opus",
        "--effort",
        "medium",
        "synthetic no-op",
    ], "LAUNCH_ARGUMENT_CONTRACT_CHANGED"
    assert launch["requested"] == CLAUDE and launch["effective"] is None
    assert launch["effective_source"] == "not-observed-at-launch"
    assert result["launch"] == {
        "requested": CLAUDE,
        "effective": None,
        "effective_source": "not-observed-at-launch",
        "mismatches": None,
    }, "CLAUDE_LAUNCH_CLAIMED_UNOBSERVED_EFFECTIVE_SETTINGS"
    before = fake.calls()
    reopened = Native(Machine.open(machine.root))
    assert reopened.launch_attempts() == [launch] and fake.calls() == before
    with pytest.raises(FileExistsError):
        native.launches.write(result["launch_attempt_id"], "started", {"replace": True})
    assert native.launch_attempts() == [launch]


@pytest.mark.parametrize(
    "substitute", ["name", "cwd", "kind", "sessionId", "startedAt", "id", "duplicate"]
)
def test_wrong_or_ambiguous_native_identity_never_adopts_a_user_session(tmp_path, substitute):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    actual = str(uuid4())
    calls = []
    row = {}

    def cli(args, cwd, deadline):
        calls.append(args)
        if args[0] == "--bg":
            row.update(
                id="abcdef12",
                sessionId=actual,
                cwd=cwd,
                kind="background",
                startedAt=123,
                pid=100001,
                name=args[2],
            )
            return subprocess.CompletedProcess(args, 0, "backgrounded · abcdef12 · " + args[2], "")
        assert args == ["agents", "--json", "--all"]
        if substitute == "duplicate":
            rows = [row, row]
        else:
            row[substitute] = {"sessionId": "invalid-uuid", "startedAt": True}.get(
                substitute, "not-ours"
            )
            rows = [row]
        rows.append(
            {
                "id": "5a51e5e3",
                "sessionId": str(uuid4()),
                "cwd": cwd,
                "kind": "background",
                "startedAt": 999999,
                "name": "user-owned",
            }
        )
        return subprocess.CompletedProcess(args, 0, json.dumps(rows), "")

    native._claude = roster_first(cli)
    with pytest.raises(DeliveryError, match="identity is unconfirmed"):
        native.start("claude", str(tmp_path), {}, "Wait for messages.", CLAUDE)
    assert machine.workers() == [] and native.launch_attempts()[0]["state"] == "unconfirmed"
    assert len(calls) == 2 and all("--session-id" not in call for call in calls)
    attempt = native.launch_attempts()[0]["launch_attempt_id"]
    with pytest.raises(DeliveryError, match="recorded Folded-created"):
        native.stop(Thread(machine.machine_id, "claude", attempt))
    assert len(calls) == 2


@pytest.mark.parametrize(
    "stdout", ["", "backgrounded · nothex", "backgrounded · abcdef12\nbackgrounded · 123456ab"]
)
def test_missing_or_ambiguous_returned_id_stays_unconfirmed_without_listing_adoption(
    tmp_path, stdout
):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    calls = []

    def cli(args, cwd, deadline):
        calls.append(args)
        return subprocess.CompletedProcess(args, 0, stdout, "")

    native._claude = roster_first(cli)
    with pytest.raises(DeliveryError, match="unconfirmed"):
        native.start("claude", str(tmp_path), {}, "Wait for messages.", CLAUDE)
    assert len(calls) == 1 and machine.workers() == [], "MISSING_RETURNED_ID_TRIGGERED_ADOPTION"
    assert Native(Machine.open(machine.root)).launch_attempts()[0]["state"] == "unconfirmed"


def test_real_synthetic_executable_failure_is_redacted_through_service(
    tmp_path, isolated_environment, running_service
):
    command = isolated_environment.command
    command.write_text(
        command.read_text().split("import fcntl", 1)[0]
        + "import sys\nif sys.argv[1:] == ['agents', '--json', '--all']:\n"
        + "    print('[]')\n    raise SystemExit(0)\nprint(sys.argv[-1])\n"
        + "print(\"error: unknown option '--bg'\",file=sys.stderr)\nraise SystemExit(64)\n"
    )
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine, Native(machine, claude_command=str(command))):
        with pytest.raises(DeliveryError) as error:
            Client(machine).call(
                "worker.start",
                {
                    "harness": "claude",
                    "cwd": str(tmp_path),
                    "route": {},
                    "prompt": "PRIVATE-PROMPT",
                    **CLAUDE,
                },
            )
        listed = Client(machine).call("worker.list")
    launch = listed["launch_attempts"][0]
    assert listed["workers"] == [] and launch["diagnostic"]["returncode"] == 64
    assert "exit 64" in error.value.detail and "option --bg" in error.value.detail
    assert "PRIVATE-PROMPT" not in error.value.detail + json.dumps(launch), (
        "SECRET_NATIVE_OUTPUT_RETAINED"
    )


@pytest.mark.parametrize("failure", ["nonzero", "timeout", "subprocess", "missing"])
def test_failure_diagnostics_never_echo_secrets_or_replay(tmp_path, failure):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    calls = []
    secret = "SECRET-OPAQUE-PROMPT-AND-CREDENTIAL"

    def cli(args, cwd, deadline):
        calls.append(args)
        if failure == "timeout":
            raise subprocess.TimeoutExpired(args, 10, output=secret.encode(), stderr=b"not a tty")
        if failure == "subprocess":
            raise subprocess.SubprocessError(secret)
        if failure == "missing":
            raise FileNotFoundError(2, secret, secret)
        return subprocess.CompletedProcess(
            args, 2, secret, "invalid settings\n" + secret + "x" * 25000
        )

    native._claude = roster_first(cli)
    with pytest.raises(DeliveryError) as error:
        native.start("claude", str(tmp_path), {}, secret, CLAUDE)
    launch = native.launch_attempts()[0]
    assert len(calls) == 1 and secret not in json.dumps(launch) + error.value.detail, (
        "SECRET_NATIVE_OUTPUT_RETAINED"
    )
    assert machine.workers() == []
    assert launch["state"] == ("refused" if failure == "missing" else "unconfirmed"), (
        "LAUNCH_UNCERTAINTY_MISCLASSIFIED"
    )
    if failure == "nonzero":
        assert launch["diagnostic"]["stderr"]["truncated"]
    if failure == "missing":
        assert launch["diagnostic"]["errno"] == 2, "SPAWN_ERRNO_LOST"
    assert len(json.dumps(launch)) < 4096, "DIAGNOSTIC_RETENTION_UNBOUNDED"


def test_unsafe_journal_cannot_start_a_native_process_or_follow_symlinks(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    outside = tmp_path / "outside"
    outside.mkdir(mode=0o700)
    (machine.root / "launch-attempts").symlink_to(outside, target_is_directory=True)
    native = Native(machine)
    calls = []

    def cli(args, cwd, deadline):
        calls.append(args)
        return subprocess.CompletedProcess(args, 9, "", "")

    native._claude = roster_first(cli)
    with pytest.raises(DeliveryError) as error:
        native.start("claude", str(tmp_path), {}, "Wait for messages.", CLAUDE)
    assert calls == [] and list(outside.iterdir()) == [] and machine.workers() == [], (
        "UNSAFE_JOURNAL_REACHED_NATIVE"
    )
    assert "no launch attempted" in error.value.detail


def test_result_retention_failure_keeps_exit_status_and_the_initial_fence(tmp_path, monkeypatch):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    original = native.launches.write

    def fail_result(attempt_id, event, value):
        if event == "result":
            raise PermissionError("SECRET-DIAGNOSTIC-EXCEPTION")
        return original(attempt_id, event, value)

    monkeypatch.setattr(native.launches, "write", fail_result)
    native._claude = roster_first(
        lambda args, cwd, deadline: subprocess.CompletedProcess(args, 7, "", "")
    )
    with pytest.raises(DeliveryError) as error:
        native.start("claude", str(tmp_path), {}, "Wait for messages.", CLAUDE)
    assert "exit 7" in error.value.detail and "retention unavailable" in error.value.detail, (
        "NATIVE_EXIT_STATUS_LOST"
    )
    assert "SECRET" not in error.value.detail and machine.workers() == []
    assert Native(Machine.open(machine.root)).launch_attempts()[0]["state"] == "unconfirmed"


def test_concurrent_native_identity_collision_preserves_the_first_owner(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    actual_uuid = str(uuid4())
    ready = threading.Barrier(2)

    def start(short_id):
        native = Native(machine)
        row = {}

        def cli(args, cwd, deadline):
            if args[0] == "--bg":
                row.update(
                    id=short_id,
                    sessionId=actual_uuid,
                    cwd=cwd,
                    kind="background",
                    startedAt=time.time_ns() // 1_000_000,
                    pid=100001,
                    name=args[2],
                )
                return subprocess.CompletedProcess(args, 0, "backgrounded · " + short_id, "")
            ready.wait(timeout=2)
            return subprocess.CompletedProcess(args, 0, json.dumps([row]), "")

        native._claude = roster_first(cli)
        try:
            return native.start("claude", str(tmp_path), {}, "Wait for messages.", CLAUDE)
        except DeliveryError as error:
            return error.detail

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(start, ["11111111", "22222222"]))
    successes = [r for r in results if isinstance(r, dict)]
    assert len(successes) == 1 and len(machine.workers()) == 1, "OWNERSHIP_COLLISION_REPLACED_OWNER"
    owned = machine.workers()[0]
    assert owned["address"] == successes[0]["address"]
    attempts = Native(machine).launch_attempts()
    assert sorted(a["state"] for a in attempts) == ["created", "unconfirmed"]
    assert any("ownership preserved" in r for r in results if isinstance(r, str))


def test_partial_receipt_after_crash_stays_unconfirmed_without_overwrite_or_relaunch(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    attempt = native.launches.begin(str(tmp_path), CLAUDE)
    partial = machine.root / "launch-attempts" / attempt["launch_attempt_id"] / "result.json"
    partial.write_text('{"partial":')
    partial.chmod(0o600)
    reopened = Native(Machine.open(machine.root))
    calls = []
    reopened._claude = lambda *args: calls.append(args)
    listed = reopened.launch_attempts()
    assert listed[0]["state"] == "unconfirmed" and "journal_error" in listed[0], (
        "PARTIAL_RECEIPT_PROMOTED_TO_CREATED"
    )
    assert partial.read_text() == '{"partial":' and calls == []


def test_unknown_model_route_override_is_refused_before_launch(tmp_path):
    native = Native(Machine.create(tmp_path / "machine"))
    calls = []

    def cli(args, cwd, deadline):
        calls.append(args)
        return subprocess.CompletedProcess(args, 9, "", "")

    native._claude = roster_first(cli)
    with pytest.raises(DeliveryError) as error:
        native.start("claude", str(tmp_path), {"model": "opus", "effort": "high"}, "x", CLAUDE)
    assert calls == [] and native.launch_attempts() == [], "ROUTE_OVERRIDE_IGNORED"
    assert "cwd only" in error.value.detail


@pytest.mark.parametrize("configuration", ["default", "inherited", "argument"])
def test_native_global_configuration_namespace_is_preserved(
    tmp_path, monkeypatch, isolated_environment, configuration
):
    home = isolated_environment.home
    (home / ".claude.json").write_text('{"trusted": true}')
    (home / ".claude" / ".claude.json").write_text('{"trusted": false}')
    inherited = tmp_path / "inherited"
    explicit = tmp_path / "explicit"
    for directory in (inherited, explicit):
        directory.mkdir()
        (directory / ".claude.json").write_text('{"trusted": true}')
    if configuration == "default":
        monkeypatch.delenv("CLAUDE_CONFIG_DIR")
        expected = home / ".claude.json"
    else:
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(inherited))
        expected = (explicit if configuration == "argument" else inherited) / ".claude.json"
    command = isolated_environment.command
    command.write_text(
        command.read_text().split("import fcntl", 1)[0]
        + "import json,os\nfrom pathlib import Path\n"
        + "selected=Path(os.environ.get('CLAUDE_CONFIG_DIR') or Path.home())/'.claude.json'\n"
        + "print(json.dumps({'config':str(selected),"
        + "'trusted':json.loads(selected.read_text())['trusted']}))\n"
    )
    native = Native(
        Machine.create(tmp_path / "machine"),
        claude_command=str(command),
        claude_config=explicit if configuration == "argument" else None,
    )
    result = native._claude(["config-proof"], tmp_path, time.monotonic() + 5)
    result.check_returncode()
    assert json.loads(result.stdout) == {"config": str(expected), "trusted": True}, (
        "CLAUDE_GLOBAL_CONFIG_NAMESPACE_CHANGED"
    )
