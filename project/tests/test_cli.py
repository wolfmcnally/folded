import pytest

from folded.cli import main


def test_help(capsys):
    with pytest.raises(SystemExit) as result:
        main(["--help"])
    assert result.value.code == 0
    assert "folded" in capsys.readouterr().out


def test_cli_parity_events_status_dry_run_executable_snapshot_and_may_have_sent(
    tmp_path, monkeypatch, capsys
):
    import json

    from folded import cli as cli_mod
    from folded.client import RpcUnavailable
    from folded.machine import Machine

    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("cli-parity")["id"]
    recorded = []

    def fake_call(self, operation, arguments=None, nexus_id=None):
        recorded.append((operation, arguments, nexus_id))
        return {"ok": True}

    monkeypatch.setattr(cli_mod.Client, "call", fake_call)
    base = ["--state", str(machine.root), "--nexus", nexus]
    assert main([*base, "events", "status"]) == 0
    assert recorded[-1] == ("event.status", {}, nexus), "CLI_EVENTS_STATUS_BROKEN"
    assert (
        main(
            [
                *base,
                "maintenance",
                "update",
                "--machine-id",
                machine.machine_id,
                "--harness",
                "claude",
                "--dry-run",
                "--expected-executable",
                "/usr/bin/claude",
            ]
        )
        == 0
    )
    assert recorded[-1][1]["dry_run"] is True and recorded[-1][1]["expected_executable"] == (
        "/usr/bin/claude"
    ), "CLI_DRY_RUN_EXECUTABLE_BLOCKED"
    assert main([*base, "session", "snapshot", "worker"]) == 0
    assert "limit" not in recorded[-1][1], "CLI_SNAPSHOT_SENT_LIMIT"
    capsys.readouterr()

    def lost(self, operation, arguments=None, nexus_id=None):
        raise RpcUnavailable("lost reply", may_have_sent=True)

    monkeypatch.setattr(cli_mod.Client, "call", lost)
    assert main([*base, "events", "status"]) == 1
    err = json.loads(capsys.readouterr().err)["error"]
    assert err.get("may_have_sent") is True, "CLI_DROPPED_MAY_HAVE_SENT"
