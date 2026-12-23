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


def test_cli_nexus_storage_and_messages_delete_and_retention_end_to_end(
    tmp_path, running_service, capsys
):
    import json
    import sqlite3
    from contextlib import closing

    from folded.client import Client
    from folded.machine import Machine

    machine = Machine.create(tmp_path / "machine")
    with running_service(machine):
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "cli-ret"})["nexus_id"]
        boss = client.call("coordinator.create", {"handle": "boss"}, nexus)["address"]
        peer = client.call("coordinator.create", {"handle": "peer"}, nexus)["address"]
        old = client.prepare(nexus, boss, peer, "old:" + ("x" * 24000))
        fresh = client.prepare(nexus, boss, peer, "fresh")
        client.submit(old)
        client.submit(fresh)
        with closing(sqlite3.connect(machine.store(nexus).path)) as db:
            db.execute(
                "UPDATE messages SET accepted_at=? WHERE id=?",
                ("2026-01-01T00:00:00.000000Z", old.id),
            )
            db.commit()

        base = ["--state", str(machine.root), "--nexus", nexus]
        assert main([*base, "nexus", "storage"]) == 0
        before = json.loads(capsys.readouterr().out)
        assert before["message_count"] == 2 and before["total_bytes"] > 0, "CLI_STORAGE_FAILED"

        assert main([*base, "messages", "retention"]) == 0
        policy = json.loads(capsys.readouterr().out)
        assert policy["retain_days"] == 30 and policy["max_bytes"] == 2_000_000_000

        assert main([*base, "messages", "retention", "--days", "30", "--max-bytes", "200000"]) == 0
        updated = json.loads(capsys.readouterr().out)
        assert updated["retain_days"] == 30 and updated["max_bytes"] == 200000, (
            "CLI_RETENTION_SET_FAILED"
        )

        assert main([*base, "messages", "retention", "--clear-days"]) == 0
        cleared = json.loads(capsys.readouterr().out)
        assert cleared["retain_days"] is None and cleared["max_bytes"] == 200000

        assert main([*base, "messages", "retention", "--disable"]) == 0
        disabled = json.loads(capsys.readouterr().out)
        assert disabled["retain_days"] is None and disabled["max_bytes"] is None

        assert main([*base, "messages", "retention", "--disable", "--days", "7"]) == 1
        assert json.loads(capsys.readouterr().err)["error"]["reason"] == "invalid-request"

        assert main([*base, "messages", "delete", "--before", "2026-06-01"]) == 0
        deleted = json.loads(capsys.readouterr().out)
        assert (
            deleted["deleted_messages"] == 1 and deleted["total_bytes"] < before["total_bytes"]
        ), "CLI_DELETE_MESSAGES_FAILED"
        assert client.call("status", {"message_id": fresh.id}, nexus)["message_id"] == fresh.id

        # Binary attachment round trip via CLI send --attach + attachment list/get --output.
        src = tmp_path / "shot.png"
        out = tmp_path / "downloaded.png"
        payload = b"\x89PNG\r\n\x1a\n\x00\xff\xfe" + bytes(range(128))
        src.write_bytes(payload)
        assert (
            main(
                [
                    *base,
                    "send",
                    "--from",
                    "boss",
                    "--to",
                    "peer",
                    "--attach",
                    str(src),
                    "screenshot attached",
                ]
            )
            == 0
        )
        sent = json.loads(capsys.readouterr().out)
        assert main([*base, "attachment", "list", sent["message_id"], "--as", "peer"]) == 0
        listed = json.loads(capsys.readouterr().out)
        assert (
            len(listed["attachments"]) == 1
            and listed["attachments"][0]["media_type"] == "image/png"
        )
        assert (
            main(
                [
                    *base,
                    "attachment",
                    "get",
                    sent["message_id"],
                    "--index",
                    "0",
                    "--as",
                    "peer",
                    "--output",
                    str(out),
                ]
            )
            == 0
        )
        meta = json.loads(capsys.readouterr().out)
        assert "content_base64" not in meta and out.read_bytes() == payload, (
            "CLI_ATTACHMENT_ROUND_TRIP_FAILED"
        )
