"""Tests for `folded doctor`, `folded onboard`, `--secret-prompt`, and `webhook resume`."""

from __future__ import annotations

import json
import stat
import tomllib
from pathlib import Path

import pytest

from folded import contracts
from folded.cli import main as cli_main
from folded.client import Client
from folded.events import EventSource
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import DeliveryError
from folded.onboarding import doctor, harness_pin, manage_local_mcp, onboard
from folded.service import Service
from folded.vendor import AGY_ARTIFACT_FILES, CORE_ARTIFACT_FILES, GROK_ARTIFACT_FILES
from tests.conftest import RunningService


class FailingTransport:
    def __init__(self, status: int = 500) -> None:
        self.status = status
        self.calls: list[tuple[str, dict[str, str], bytes]] = []

    def post(self, url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        self.calls.append((url, headers, body))
        return self.status, b"err"


def test_doctor_reports_live_health_mcp_clients_and_invalid_harness_profile(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    fake_home = tmp_path / "doctor_home"
    (fake_home / ".codex").mkdir(parents=True, exist_ok=True)
    (fake_home / ".codex" / "config.toml").write_text(
        '[mcp_servers.folded-space]\nurl = "http://127.0.0.1:47437/mcp"\n', encoding="utf-8"
    )
    (fake_home / ".grok").mkdir(parents=True, exist_ok=True)
    (fake_home / ".grok" / "config.toml").write_text(
        '[mcp_servers.folded-space]\nurl = "http://127.0.0.1:47437/mcp"\n', encoding="utf-8"
    )

    # Unreachable server is flagged cleanly as attention.
    offline = doctor(machine.root, url="http://127.0.0.1:1", home=fake_home)
    assert offline["overall"] == "attention"
    assert offline["checks"]["server_health"]["status"] == "unreachable"

    # With conftest's isolated harness.json intact and server running, doctor validates SHA-256s.
    with RunningService(machine, None, False) as live:
        report = doctor(machine.root, url=live.url, home=fake_home)
        assert report["overall"] == "ok"
        assert report["checks"]["server_health"]["status"] == "ok"
        assert report["checks"]["server_health"]["machine_id_matches"] is True
        assert report["checks"]["harness_profile"]["status"] == "ok"
        assert report["checks"]["harness_profile"]["artifact_count"] > 0
        assert report["checks"]["local_mcp_clients"]["codex"]["configured"] is True
        assert report["checks"]["local_mcp_clients"]["grok"]["configured"] is True
        assert report["checks"]["local_mcp_clients"]["claude"]["configured"] is False
        assert report["checks"]["local_mcp_clients"]["agy"]["configured"] is False

        # Absent optional harness.json stays overall ok while explicitly reporting absent.
        (machine.root / "harness.json").unlink()
        absent = doctor(machine.root, url=live.url, home=fake_home)
        assert absent["overall"] == "ok"
        assert absent["checks"]["harness_profile"]["status"] == "absent"

        # Corrupt harness.json is flagged immediately without mutating anything.
        (machine.root / "harness.json").write_text(
            json.dumps({"protocol": "wrong"}), encoding="utf-8"
        )
        bad = doctor(machine.root, url=live.url, home=fake_home)
        assert bad["overall"] == "attention"
        assert bad["checks"]["harness_profile"]["status"] == "invalid"
        assert bad["checks"]["harness_profile"]["reason"] == "invalid-protocol"


def test_onboard_generates_non_secret_snippets_for_all_harnesses_and_bots(tmp_path, capsys):
    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]
    factotum_id = "00000000-0000-4000-8000-000000000042"

    code = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--factotum-handle",
            "chief",
            "--factotum-endpoint",
            factotum_id,
        ]
    )
    assert code == 0
    out = json.loads(capsys.readouterr().out)
    assert out["nexus_id"] == nid
    assert out["mcp_url"] == "https://host.tailnet.ts.net:8443/mcp"
    assert "claude mcp add" in out["local_harness_mcp"]["claude"]
    assert "codex mcp add" in out["local_harness_mcp"]["codex"]
    assert "grok mcp add" in out["local_harness_mcp"]["grok"]
    assert (
        out["local_harness_mcp"]["agy_mcp_config_json"]["mcpServers"]["folded-space"]["serverUrl"]
        == "https://host.tailnet.ts.net:8443/mcp"
    )
    assert "create_coordinator" in out["global_instructions_markdown"]
    assert factotum_id in out["global_instructions_markdown"]
    assert "starting, steering, and auditing native workers" in out["global_instructions_markdown"]
    wo = out["worker_orchestration"]
    assert wo["this_machine_id"] == machine.info()["machine_id"]
    assert wo["harness_profile_status"] == "ok"
    assert "folded nexus join" in wo["add_device_command"]
    assert nid in wo["add_device_command"]
    assert "start_worker" in wo["coordinator_directive_prompt"]
    assert "<APPROVED_WORKSPACES>" in wo["coordinator_directive_prompt"]
    assert "--secret-prompt" in out["cloud_bot_webhook_template"]
    assert "--url" not in out["cloud_bot_webhook_template"]
    grok_guide = out["grok_bot_instant_wake"]
    assert len(grok_guide["once_per_bot_steps"]) == 5
    assert any("new-item-watch" in note for note in grok_guide["known_limitations"])
    assert "folded webhook list" in grok_guide["verify_command"]
    assert "folded webhook remove" in grok_guide["revoke_command"]
    assert "Scheduled" in grok_guide["no_secret_fallback"]

    # Passing only one of --factotum-handle / --factotum-endpoint refuses cleanly.
    with pytest.raises(DeliveryError) as exc:
        onboard(machine.root, nexus_id=nid, factotum_handle="chief")
    assert exc.value.reason == "invalid-request"


def test_webhook_secret_prompt_hides_url_and_key_confirms_bot_and_resume_unholds(
    tmp_path, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    service = Service(machine)
    nid = service.call("nexus.create", {"name": "bots"})["nexus_id"]
    sender = service.call("coordinator.create", {"handle": "chief"}, nid)["address"]
    bot = service.call("coordinator.create", {"handle": "bot-a"}, nid)["address"]

    # Omitting --url with --secret-prompt prompts masked for both POST URL and Bearer key,
    # prints non-secret target bot confirmation to stderr, defaults label to bot handle,
    # and strips a pasted `Authorization: Bearer ` prefix cleanly.
    answers = iter(
        [
            "https://hooks.grok.example/bot-a-secret-path\n",
            "Authorization: Bearer tok_live_999\n",
        ]
    )
    prompts: list[str] = []

    def fake_getpass(prompt: str = "") -> str:
        prompts.append(prompt)
        return next(answers)

    monkeypatch.setattr("getpass.getpass", fake_getpass)
    code = cli_main(
        [
            "webhook",
            "add",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--endpoint",
            bot["endpoint_id"],
            "--auth",
            "bearer",
            "--secret-prompt",
        ]
    )
    assert code == 0
    captured = capsys.readouterr()
    assert f"Target bot: handle=bot-a endpoint_id={bot['endpoint_id']}" in captured.err
    assert "hooks.grok.example" not in captured.err
    assert "tok_live_999" not in captured.err
    assert len(prompts) == 2
    added = json.loads(captured.out)
    assert added["status"] == "active"
    assert added["auth"] == "bearer"
    assert added["label"] == "bot-a"
    assert "tok_live_999" not in json.dumps(added)
    assert "hooks.grok.example" not in json.dumps(added)

    # Non-secret webhook list and MCP events_status contract both expose auth mode.
    list_code = cli_main(["webhook", "list", "--state", str(machine.root), "--nexus", nid])
    assert list_code == 0
    listed = json.loads(capsys.readouterr().out)
    assert listed["webhooks"][0]["auth"] == "bearer"
    status_payload = EventSource(machine).status(nid)
    validated = contracts.EventsStatus.model_validate(status_payload)
    assert validated.subscriptions[0].auth == "bearer"

    # Omitting --url without --secret-prompt refuses cleanly without prompting.
    bad_code = cli_main(
        [
            "webhook",
            "add",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--endpoint",
            bot["endpoint_id"],
            "--auth",
            "bearer",
            "--secret-stdin",
        ]
    )
    assert bad_code != 0
    assert "Pass --url or use --secret-prompt" in capsys.readouterr().err

    # Unknown endpoint refuses BEFORE prompting the user for URL or secret.
    prompted = []
    monkeypatch.setattr("getpass.getpass", lambda p="": prompted.append(p) or "")
    missing_code = cli_main(
        [
            "webhook",
            "add",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--endpoint",
            "00000000-0000-4000-8000-000000000099",
            "--auth",
            "bearer",
            "--secret-prompt",
        ]
    )
    assert missing_code != 0
    assert prompted == []
    capsys.readouterr()

    # Simulate 5 failures -> held, then `webhook resume` reactivates without re-entering secret.
    now = [1_700_000_000.0]
    failing = FailingTransport(status=500)
    source = EventSource(machine, transport=failing, clock=lambda: now[0])
    env = service.call("prepare", {"sender": sender, "to": bot, "body": "ping"}, nid)
    service.call("accept", {"envelope": env}, nid)
    for _ in range(5):
        source.tick()
        now[0] += 120.0
    assert failing.calls[0][0] == "https://hooks.grok.example/bot-a-secret-path"
    assert failing.calls[0][1]["Authorization"] == "Bearer tok_live_999"
    assert source.list_webhooks(nid)[0]["status"] == "held"

    code = cli_main(["webhook", "resume", "--state", str(machine.root), added["id"]])
    assert code == 0
    resumed = json.loads(capsys.readouterr().out)
    assert resumed["status"] == "active"
    assert resumed["auth"] == "bearer"
    assert "tok_live_999" not in json.dumps(resumed)


def test_mcp_instructions_include_self_onboarding_guidance(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    mcp = create_mcp(Client(machine))
    assert "create_coordinator" in mcp.instructions
    assert "folded webhook add" in mcp.instructions
    assert isinstance(Path(machine.root), Path)


def _make_fake_harness_repo(root: Path) -> Path:
    project = root / "project"
    (project / ".venv" / "bin").mkdir(parents=True, exist_ok=True)
    (project / ".venv" / "bin" / "python").write_bytes(b"#!/fake-python\n")
    (project / "harness").write_text("#!/usr/bin/env python3\n", encoding="utf-8")
    for rel in sorted(CORE_ARTIFACT_FILES | AGY_ARTIFACT_FILES | GROK_ARTIFACT_FILES):
        (project / rel).write_text(f"# stub {rel}\n", encoding="utf-8")
    return root


def test_harness_pin_preview_explicit_qualification_apply_idempotent_and_backup(
    tmp_path, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    repo = _make_fake_harness_repo(tmp_path / "fake_harness")
    original_harness_text = (machine.root / "harness.json").read_text(encoding="utf-8")

    # Default is read-only preview with empty qualification (never silently qualifies vendors).
    code = cli_main(["harness", "pin", "--state", str(machine.root), "--harness-repo", str(repo)])
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["mode"] == "preview"
    assert preview["applied"] is False
    assert preview["changed"] is True
    assert preview["qualification_source"] == "none"
    assert preview["qualified_operations"] == {}
    assert (machine.root / "harness.json").read_text(encoding="utf-8") == original_harness_text

    # --apply without --yes refuses on non-interactive stdin without modifying harness.json.
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    refused = cli_main(
        [
            "harness",
            "pin",
            "--state",
            str(machine.root),
            "--harness-repo",
            str(repo),
            "--qualify",
            "grok=observe,create",
            "--apply",
        ]
    )
    assert refused != 0
    assert "without --yes" in capsys.readouterr().err
    assert (machine.root / "harness.json").read_text(encoding="utf-8") == original_harness_text

    # Interactive confirmation declined ("n") leaves harness.json untouched.
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda _p="": "n")
    declined = cli_main(
        [
            "harness",
            "pin",
            "--state",
            str(machine.root),
            "--harness-repo",
            str(repo),
            "--qualify",
            "grok=observe,create",
            "--apply",
        ]
    )
    assert declined != 0
    assert "Aborted by operator" in capsys.readouterr().err
    assert (machine.root / "harness.json").read_text(encoding="utf-8") == original_harness_text

    # --apply --yes writes 0600 harness.json, backs up previous profile, and passes doctor().
    ok = cli_main(
        [
            "harness",
            "pin",
            "--state",
            str(machine.root),
            "--harness-repo",
            str(repo),
            "--qualify",
            "claude=observe,deliver",
            "--qualify",
            "grok=observe,create",
            "--qualify-feature",
            "grok=trust_apply",
            "--apply",
            "--yes",
        ]
    )
    assert ok == 0
    applied = json.loads(capsys.readouterr().out)
    assert applied["mode"] == "applied"
    assert applied["applied"] is True
    assert applied["changed"] is True
    assert applied["qualification_source"] == "explicit"
    assert applied["qualified_operations"] == {
        "claude": ["deliver", "observe"],
        "grok": ["create", "observe"],
    }
    assert applied["qualified_features"] == {"grok": ["trust_apply"]}
    backup_file = Path(applied["backup_path"])
    assert backup_file.is_file()
    assert backup_file.read_text(encoding="utf-8") == original_harness_text
    assert stat.S_IMODE((machine.root / "harness.json").stat().st_mode) == 0o600
    assert applied["rollback_command"].startswith("mv ")

    # Doctor confirms the generated harness.json hashes and vendor entries are valid.
    doc = doctor(machine.root, url="http://127.0.0.1:1", home=tmp_path / "empty_home")
    assert doc["checks"]["harness_profile"]["status"] == "ok"
    assert doc["checks"]["harness_profile"]["vendors"]["grok"]["features"] == ["trust_apply"]

    # Re-applying the exact same pin is idempotent and creates no extra backup.
    backups_before = sorted(machine.root.glob("harness.json.folded-bak.*"))
    again = cli_main(
        [
            "harness",
            "pin",
            "--state",
            str(machine.root),
            "--harness-repo",
            str(repo),
            "--qualify",
            "claude=observe,deliver",
            "--qualify",
            "grok=observe,create",
            "--qualify-feature",
            "grok=trust_apply",
            "--apply",
            "--yes",
        ]
    )
    assert again == 0
    idem = json.loads(capsys.readouterr().out)
    assert idem["applied"] is False
    assert idem["changed"] is False
    assert idem["backup_path"] is None
    assert sorted(machine.root.glob("harness.json.folded-bak.*")) == backups_before

    # --preserve-qualification carries forward explicit qualifications on artifact update.
    (repo / "project" / "harness_grok.py").write_text("# updated grok\n", encoding="utf-8")
    updated = harness_pin(machine.root, harness_repo=repo, preserve_qualification=True, apply=False)
    assert updated["changed"] is True
    assert updated["qualification_source"] == "preserved"
    assert updated["qualified_operations"]["grok"] == ["create", "observe"]
    assert updated["qualified_features"]["grok"] == ["trust_apply"]

    # Missing required artifact refuses cleanly without writing.
    (repo / "project" / "harness_library.py").unlink()
    with pytest.raises(DeliveryError) as exc:
        harness_pin(machine.root, harness_repo=repo, apply=False)
    assert exc.value.reason == "invalid-request"


def test_local_mcp_installer_preview_confirm_preserve_idempotent_and_reversible(
    tmp_path, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]

    fake_home = tmp_path / "mcp_home"
    fake_home.mkdir()
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))

    # Seed pre-existing configs with unrelated keys, other servers, and TOML comments.
    claude_cfg = fake_home / ".claude.json"
    claude_before = json.dumps(
        {
            "numStartups": 7,
            "mcpServers": {"other": {"type": "http", "url": "https://other.example/mcp"}},
        },
        indent=2,
    )
    claude_cfg.write_text(claude_before + "\n", encoding="utf-8")

    codex_cfg = fake_home / ".codex" / "config.toml"
    codex_cfg.parent.mkdir(parents=True)
    codex_before = (
        "# Operator comment\n"
        'model = "gpt-5"\n\n'
        "[mcp_servers.other]\n"
        'url = "https://other.example/mcp"\n'
    )
    codex_cfg.write_text(codex_before, encoding="utf-8")

    agy_cfg = fake_home / ".gemini" / "config" / "mcp_config.json"
    agy_cfg.parent.mkdir(parents=True)
    agy_before = json.dumps(
        {"mcpServers": {"keep": {"disabled": False, "serverUrl": "https://keep.example/mcp"}}},
        indent=2,
    )
    agy_cfg.write_text(agy_before + "\n", encoding="utf-8")
    # Note: .grok is intentionally absent to verify default skips undetected clients.

    # Preview writes nothing and skips undetected grok.
    code = cli_main(["onboard", "--state", str(machine.root), "--nexus", nid, "--install-local"])
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["mode"] == "install-preview"
    assert preview["applied"] is False
    assert preview["any_changes"] is True
    by_client = {row["client"]: row for row in preview["clients"]}
    assert by_client["claude"]["action"] == "install"
    assert by_client["codex"]["action"] == "install"
    assert by_client["agy"]["action"] == "install"
    assert by_client["grok"]["action"] == "skipped"
    assert by_client["grok"]["reason"] == "not-detected"
    assert codex_cfg.read_text(encoding="utf-8") == codex_before

    # --apply without --yes refuses on non-interactive stdin, touching no files.
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    refused = cli_main(
        ["onboard", "--state", str(machine.root), "--nexus", nid, "--install-local", "--apply"]
    )
    assert refused != 0
    assert "without --yes" in capsys.readouterr().err
    assert codex_cfg.read_text(encoding="utf-8") == codex_before

    # --apply --yes installs into detected clients, creates backups, and preserves unrelated data.
    ok = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--install-local",
            "--apply",
            "--yes",
        ]
    )
    assert ok == 0
    installed = json.loads(capsys.readouterr().out)
    assert installed["mode"] == "install-applied"
    assert installed["applied"] is True
    inst_by_client = {row["client"]: row for row in installed["clients"]}
    for name in ("claude", "codex", "agy"):
        assert Path(inst_by_client[name]["backup_path"]).is_file()
    assert not (fake_home / ".grok" / "config.toml").exists()

    claude_after = json.loads(claude_cfg.read_text(encoding="utf-8"))
    assert claude_after["numStartups"] == 7
    assert claude_after["mcpServers"]["other"]["url"] == "https://other.example/mcp"
    assert claude_after["mcpServers"]["folded-space"] == {
        "type": "http",
        "url": "https://host.tailnet.ts.net:8443/mcp",
    }

    codex_text = codex_cfg.read_text(encoding="utf-8")
    assert "# Operator comment" in codex_text
    codex_parsed = tomllib.loads(codex_text)
    assert codex_parsed["model"] == "gpt-5"
    assert codex_parsed["mcp_servers"]["other"]["url"] == "https://other.example/mcp"
    assert (
        codex_parsed["mcp_servers"]["folded-space"]["url"] == "https://host.tailnet.ts.net:8443/mcp"
    )

    agy_after = json.loads(agy_cfg.read_text(encoding="utf-8"))
    assert agy_after["mcpServers"]["keep"]["serverUrl"] == "https://keep.example/mcp"
    assert agy_after["mcpServers"]["folded-space"] == {
        "disabled": False,
        "serverUrl": "https://host.tailnet.ts.net:8443/mcp",
    }

    # Re-running install is idempotent (no changes, no extra backups).
    codex_backups = sorted(codex_cfg.parent.glob("config.toml.folded-bak.*"))
    again = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--install-local",
            "--apply",
            "--yes",
        ]
    )
    assert again == 0
    idem = json.loads(capsys.readouterr().out)
    assert idem["applied"] is False
    assert idem["any_changes"] is False
    assert sorted(codex_cfg.parent.glob("config.toml.folded-bak.*")) == codex_backups

    # Updating Codex URL preserves custom keys inside [mcp_servers.folded-space].
    codex_cfg.write_text(codex_text + 'default_tools_approval_mode = "approve"\n', encoding="utf-8")
    upd = manage_local_mcp(
        machine.root,
        nexus_id=nid,
        mode="install",
        url="https://new-host.tailnet.ts.net:8443",
        clients=["codex"],
        apply=True,
        home=fake_home,
    )
    assert upd["clients"][0]["action"] == "update"
    codex_updated = tomllib.loads(codex_cfg.read_text(encoding="utf-8"))
    assert (
        codex_updated["mcp_servers"]["folded-space"]["url"]
        == "https://new-host.tailnet.ts.net:8443/mcp"
    )
    assert codex_updated["mcp_servers"]["folded-space"]["default_tools_approval_mode"] == "approve"

    # Explicit --clients grok creates .grok/config.toml cleanly with enabled = true.
    grok_code = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--install-local",
            "--clients",
            "grok",
            "--apply",
            "--yes",
        ]
    )
    assert grok_code == 0
    capsys.readouterr()
    grok_parsed = tomllib.loads((fake_home / ".grok" / "config.toml").read_text(encoding="utf-8"))
    assert grok_parsed["mcp_servers"]["folded-space"] == {
        "url": "https://host.tailnet.ts.net:8443/mcp",
        "enabled": True,
    }

    # Uninstall reverses only folded-space across all 4 clients while preserving unrelated settings.
    rm_code = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--uninstall-local",
            "--clients",
            "claude,codex,agy,grok",
            "--apply",
            "--yes",
        ]
    )
    assert rm_code == 0
    removed = json.loads(capsys.readouterr().out)
    assert removed["applied"] is True
    assert all(row["action"] == "remove" for row in removed["clients"])
    assert "folded-space" not in json.loads(claude_cfg.read_text(encoding="utf-8"))["mcpServers"]
    assert json.loads(claude_cfg.read_text(encoding="utf-8"))["numStartups"] == 7
    assert "folded-space" not in tomllib.loads(codex_cfg.read_text(encoding="utf-8"))["mcp_servers"]
    assert "# Operator comment" in codex_cfg.read_text(encoding="utf-8")
    assert "folded-space" not in json.loads(agy_cfg.read_text(encoding="utf-8"))["mcpServers"]
    assert "keep" in json.loads(agy_cfg.read_text(encoding="utf-8"))["mcpServers"]
    assert "mcp_servers" not in tomllib.loads(
        (fake_home / ".grok" / "config.toml").read_text()
    ) or "folded-space" not in tomllib.loads((fake_home / ".grok" / "config.toml").read_text()).get(
        "mcp_servers", {}
    )

    # Re-running uninstall is idempotent.
    rm_again = manage_local_mcp(
        machine.root,
        nexus_id=nid,
        mode="uninstall",
        clients=["claude", "codex", "agy", "grok"],
        apply=True,
        home=fake_home,
    )
    assert rm_again["applied"] is False
    assert rm_again["any_changes"] is False

    # Malformed config file refuses cleanly without writing anything.
    claude_cfg.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(DeliveryError) as bad_exc:
        manage_local_mcp(
            machine.root,
            nexus_id=nid,
            mode="install",
            clients=["claude"],
            apply=False,
            home=fake_home,
        )
    assert bad_exc.value.reason == "invalid-request"
    assert claude_cfg.read_text(encoding="utf-8") == "{not valid json"


def test_local_mcp_and_harness_pin_refuse_live_and_broken_symlinks(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]

    # Live symlink for ~/.claude.json is refused without touching symlink or target.
    fake_home = tmp_path / "sym_home"
    fake_home.mkdir()
    real_target = tmp_path / "real_claude.json"
    real_target.write_text("{}\n", encoding="utf-8")
    claude_link = fake_home / ".claude.json"
    claude_link.symlink_to(real_target)
    with pytest.raises(DeliveryError) as live_exc:
        manage_local_mcp(
            machine.root,
            nexus_id=nid,
            mode="install",
            clients=["claude"],
            apply=True,
            home=fake_home,
        )
    assert "symlink-target" in live_exc.value.detail
    assert claude_link.is_symlink()
    assert real_target.read_text(encoding="utf-8") == "{}\n"

    # Broken (dangling) symlink for ~/.codex/config.toml is detected and refused, not replaced.
    codex_dir = fake_home / ".codex"
    codex_dir.mkdir()
    broken_link = codex_dir / "config.toml"
    broken_link.symlink_to(tmp_path / "nonexistent_target.toml")
    with pytest.raises(DeliveryError) as broken_exc:
        manage_local_mcp(
            machine.root,
            nexus_id=nid,
            mode="install",
            clients=["codex"],
            apply=True,
            home=fake_home,
        )
    assert "symlink-target" in broken_exc.value.detail
    assert broken_link.is_symlink()

    # Symlink at harness.json is also refused by harness_pin.
    repo = _make_fake_harness_repo(tmp_path / "fake_harness")
    (machine.root / "harness.json").unlink()
    (machine.root / "harness.json").symlink_to(tmp_path / "missing_harness.json")
    with pytest.raises(DeliveryError) as h_exc:
        harness_pin(machine.root, harness_repo=repo, apply=False)
    assert "symlink-target" in h_exc.value.detail
    assert (machine.root / "harness.json").is_symlink()


def test_toml_hardening_multiline_strings_child_subtables_comments_and_inline_tables(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]
    fake_home = tmp_path / "toml_home"
    codex_cfg = fake_home / ".codex" / "config.toml"
    codex_cfg.parent.mkdir(parents=True)

    # 1. Multiline string containing a literal `[mcp_servers.folded-space]` line is NOT treated
    # as a real section header on install or uninstall.
    ml_seed = (
        'prompt_note = """\n[mcp_servers.folded-space]\nurl = "https://decoy.example/mcp"\n"""\n'
    )
    codex_cfg.write_text(ml_seed, encoding="utf-8")
    inst = manage_local_mcp(
        machine.root,
        nexus_id=nid,
        mode="install",
        clients=["codex"],
        apply=True,
        home=fake_home,
    )
    assert inst["clients"][0]["action"] == "install"
    parsed_after = tomllib.loads(codex_cfg.read_text(encoding="utf-8"))
    assert "decoy.example" in parsed_after["prompt_note"]
    assert (
        parsed_after["mcp_servers"]["folded-space"]["url"] == "https://host.tailnet.ts.net:8443/mcp"
    )

    uninst = manage_local_mcp(
        machine.root,
        nexus_id=nid,
        mode="uninstall",
        clients=["codex"],
        apply=True,
        home=fake_home,
    )
    assert uninst["clients"][0]["action"] == "remove"
    parsed_removed = tomllib.loads(codex_cfg.read_text(encoding="utf-8"))
    assert "decoy.example" in parsed_removed["prompt_note"]
    assert "mcp_servers" not in parsed_removed

    # 2. Child subtable + inline comment: install updates url preserving both; uninstall refuses.
    subtable_seed = (
        "[mcp_servers.folded-space]\n"
        'url = "https://old.example/mcp"  # keep this comment\n\n'
        "[mcp_servers.folded-space.headers]\n"
        'X-Custom = "1"\n'
    )
    codex_cfg.write_text(subtable_seed, encoding="utf-8")
    upd = manage_local_mcp(
        machine.root,
        nexus_id=nid,
        mode="install",
        clients=["codex"],
        apply=True,
        home=fake_home,
    )
    assert upd["clients"][0]["action"] == "update"
    updated_text = codex_cfg.read_text(encoding="utf-8")
    assert "# keep this comment" in updated_text
    parsed_sub = tomllib.loads(updated_text)
    assert (
        parsed_sub["mcp_servers"]["folded-space"]["url"] == "https://host.tailnet.ts.net:8443/mcp"
    )
    assert parsed_sub["mcp_servers"]["folded-space"]["headers"] == {"X-Custom": "1"}

    before_refusal = codex_cfg.read_text(encoding="utf-8")
    with pytest.raises(DeliveryError) as sub_exc:
        manage_local_mcp(
            machine.root,
            nexus_id=nid,
            mode="uninstall",
            clients=["codex"],
            apply=True,
            home=fake_home,
        )
    assert "folded-space-has-child-subtables" in sub_exc.value.detail
    assert codex_cfg.read_text(encoding="utf-8") == before_refusal

    # 3. Inline-table TOML layout refuses cleanly without modifying the file.
    inline_seed = 'mcp_servers = { "folded-space" = { url = "https://old.example/mcp" } }\n'
    codex_cfg.write_text(inline_seed, encoding="utf-8")
    with pytest.raises(DeliveryError) as inl_exc:
        manage_local_mcp(
            machine.root,
            nexus_id=nid,
            mode="install",
            clients=["codex"],
            apply=True,
            home=fake_home,
        )
    assert "unsupported-toml-layout" in inl_exc.value.detail
    assert codex_cfg.read_text(encoding="utf-8") == inline_seed


def test_concurrent_config_change_between_preview_and_apply_is_rejected(
    tmp_path, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]

    fake_home = tmp_path / "race_home"
    fake_home.mkdir()
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))

    claude_cfg = fake_home / ".claude.json"
    claude_cfg.write_text('{"numStartups": 1}\n', encoding="utf-8")
    codex_cfg = fake_home / ".codex" / "config.toml"
    codex_cfg.parent.mkdir(parents=True)
    codex_cfg.write_text('model = "gpt-5"\n', encoding="utf-8")

    # Simulate another process mutating codex config while the operator is reading the prompt.
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)

    def mutate_during_prompt(_prompt: str = "") -> str:
        codex_cfg.write_text('model = "gpt-5"\n# concurrent edit\n', encoding="utf-8")
        return "y"

    monkeypatch.setattr("builtins.input", mutate_during_prompt)
    code = cli_main(
        ["onboard", "--state", str(machine.root), "--nexus", nid, "--install-local", "--apply"]
    )
    assert code != 0
    err = capsys.readouterr().err
    assert "changed concurrently" in err
    # Neither claude nor codex was overwritten because preflight digest check caught the drift.
    assert claude_cfg.read_text(encoding="utf-8") == '{"numStartups": 1}\n'
    assert "# concurrent edit" in codex_cfg.read_text(encoding="utf-8")

    # Same preview-to-apply drift check protects harness_pin.
    repo = _make_fake_harness_repo(tmp_path / "fake_harness")
    preview = harness_pin(machine.root, harness_repo=repo, apply=False)
    (machine.root / "harness.json").write_text('{"protocol": "changed"}\n', encoding="utf-8")
    with pytest.raises(DeliveryError) as h_race:
        harness_pin(
            machine.root,
            harness_repo=repo,
            apply=True,
            expected_sha256=preview["before_sha256"],
        )
    assert h_race.value.reason == "invalid-state"


def test_partial_multi_client_failure_reports_non_transactional_recovery(
    tmp_path, monkeypatch, capsys
):
    from folded import onboarding as onboarding_mod

    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("https://host.tailnet.ts.net:8443")
    nid = Service(machine).call("nexus.create", {"name": "team"})["nexus_id"]

    fake_home = tmp_path / "partial_home"
    fake_home.mkdir()
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: fake_home))

    claude_cfg = fake_home / ".claude.json"
    claude_cfg.write_text('{"keep": true}\n', encoding="utf-8")
    codex_cfg = fake_home / ".codex" / "config.toml"
    codex_cfg.parent.mkdir(parents=True)
    codex_cfg.write_text('model = "gpt-5"\n', encoding="utf-8")
    agy_cfg = fake_home / ".gemini" / "config" / "mcp_config.json"
    agy_cfg.parent.mkdir(parents=True)
    agy_cfg.write_text('{"mcpServers": {}}\n', encoding="utf-8")

    real_write = onboarding_mod._atomic_write_text

    def fail_on_codex(path: Path, *args, **kwargs):
        if path == codex_cfg:
            raise PermissionError("simulated read-only directory")
        return real_write(path, *args, **kwargs)

    monkeypatch.setattr(onboarding_mod, "_atomic_write_text", fail_on_codex)
    code = cli_main(
        [
            "onboard",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--install-local",
            "--apply",
            "--yes",
        ]
    )
    assert code == 1
    captured = capsys.readouterr()
    out = json.loads(captured.out)
    assert out["mode"] == "install-partial-failure"
    assert out["partial_failure"] is True
    assert out["applied"] is False
    assert out["completed_clients"] == ["claude"]
    assert len(out["recovery_commands"]) == 1
    assert out["recovery_commands"][0].startswith("mv ")
    by_client = {row["client"]: row for row in out["clients"]}
    assert by_client["claude"]["applied"] is True
    assert Path(by_client["claude"]["backup_path"]).is_file()
    assert by_client["codex"]["action"] == "failed"
    assert by_client["codex"]["applied"] is False
    assert by_client["agy"]["action"] == "not-attempted"
    assert by_client["agy"]["applied"] is False
    assert "NOT transactional" in captured.err
    assert out["recovery_commands"][0] in captured.err
    # agy and codex were untouched.
    assert codex_cfg.read_text(encoding="utf-8") == 'model = "gpt-5"\n'
    assert agy_cfg.read_text(encoding="utf-8") == '{"mcpServers": {}}\n'
