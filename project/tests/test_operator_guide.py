"""Tests for operator_guide (machine, nexus, and scoped project constitutional files)."""

from __future__ import annotations

import asyncio
import json
import stat
from pathlib import Path

import jsonschema
import pytest

from folded.cli import main as cli_main
from folded.client import Client
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import DeliveryError
from folded.operator_guide import clear_operator_guide, set_operator_guide
from folded.service import Service
from tests.conftest import RunningService


def test_operator_guide_cli_preview_confirm_snapshot_live_redaction_and_clear(
    tmp_path, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    snap_src = tmp_path / "machine_rules.md"
    snap_src.write_text("# Machine Rules\nUse clean commits.\n", encoding="utf-8")

    real_live = tmp_path / "dotfiles" / "AGENTS.md"
    real_live.parent.mkdir(parents=True)
    real_live.write_text(
        "# Live Rules\nProjects live in /workspace/projects.\n"
        "Example leak: Authorization: Bearer secret_tok_12345\n",
        encoding="utf-8",
    )
    # Symlinked constitutional file resolves cleanly to its canonical path at pin time.
    live_link = tmp_path / "AGENTS.md"
    live_link.symlink_to(real_live)

    # Default is preview: writes nothing, reports resolved path and redaction warning.
    code = cli_main(
        [
            "operator-guide",
            "set",
            "--state",
            str(machine.root),
            "--file",
            str(snap_src),
            "--live-file",
            str(live_link),
        ]
    )
    assert code == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["mode"] == "preview"
    assert preview["applied"] is False
    assert preview["changed"] is True
    assert len(preview["entries"]) == 2
    assert preview["entries"][1]["resolved_path"] == str(real_live.resolve())
    assert preview["entries"][1]["would_redact"] is True
    assert preview["warnings"]
    assert not (machine.root / "operator_guide.json").exists()

    # --apply without --yes refuses on non-interactive stdin without writing.
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    refused = cli_main(
        [
            "operator-guide",
            "set",
            "--state",
            str(machine.root),
            "--file",
            str(snap_src),
            "--apply",
        ]
    )
    assert refused != 0
    assert "without --yes" in capsys.readouterr().err
    assert not (machine.root / "operator_guide.json").exists()

    # --apply --yes writes 0600 config atomically.
    ok = cli_main(
        [
            "operator-guide",
            "set",
            "--state",
            str(machine.root),
            "--file",
            str(snap_src),
            "--live-file",
            str(live_link),
            "--apply",
            "--yes",
        ]
    )
    assert ok == 0
    applied = json.loads(capsys.readouterr().out)
    assert applied["applied"] is True
    assert stat.S_IMODE((machine.root / "operator_guide.json").stat().st_mode) == 0o600

    # Re-applying the exact same config is an idempotent no-op.
    again = cli_main(
        [
            "operator-guide",
            "set",
            "--state",
            str(machine.root),
            "--file",
            str(snap_src),
            "--live-file",
            str(live_link),
            "--apply",
            "--yes",
        ]
    )
    assert again == 0
    idem = json.loads(capsys.readouterr().out)
    assert idem["applied"] is False
    assert idem["changed"] is False

    # Reading via service reflects live edits immediately, scrubs credentials, and bounds bytes.
    service = Service(machine)
    shown = service.call("operator.guide", {"scope": "machine"})
    assert shown["machine"]["present"] is True
    by_label = {e["label"]: e for e in shown["machine"]["entries"]}
    assert by_label["machine_rules.md"]["mode"] == "snapshot"
    assert by_label["AGENTS.md"]["mode"] == "live-file"
    assert by_label["AGENTS.md"]["redacted"] is True
    assert "secret_tok_12345" not in by_label["AGENTS.md"]["text"]
    assert "[redacted]" in by_label["AGENTS.md"]["text"]

    # Updating the live file is reflected immediately; snapshot stays unchanged.
    real_live.write_text("# Updated Live Rules\nNew preference.\n", encoding="utf-8")
    snap_src.write_text("# Modified external copy\n", encoding="utf-8")
    refreshed = service.call("operator.guide", {"scope": "machine"})
    by_label2 = {e["label"]: e for e in refreshed["machine"]["entries"]}
    assert "New preference." in by_label2["AGENTS.md"]["text"]
    assert "Use clean commits." in by_label2["machine_rules.md"]["text"]

    # Truncation respects max_bytes cleanly.
    real_live.write_text("A" * 5000 + "\n", encoding="utf-8")
    bounded = service.call("operator.guide", {"scope": "machine", "max_bytes": 1024})
    assert bounded["machine"]["truncated"] is True
    assert bounded["machine"]["total_bytes"] <= 1024

    # Deleting live file degrades gracefully to unavailable without failing snapshot entry.
    real_live.unlink()
    missing = service.call("operator.guide", {"scope": "machine"})
    by_label3 = {e["label"]: e for e in missing["machine"]["entries"]}
    assert by_label3["AGENTS.md"]["status"] == "unavailable"
    assert by_label3["AGENTS.md"]["reason"] == "file-missing"
    assert by_label3["machine_rules.md"]["status"] == "ok"

    # Swapping the pinned canonical path for a symlink fails closed as symlink-target.
    decoy = tmp_path / "decoy.md"
    decoy.write_text("should not be read\n", encoding="utf-8")
    real_live.symlink_to(decoy)
    swapped = service.call("operator.guide", {"scope": "machine"})
    by_label4 = {e["label"]: e for e in swapped["machine"]["entries"]}
    assert by_label4["AGENTS.md"]["status"] == "unavailable"
    assert by_label4["AGENTS.md"]["reason"] == "symlink-target"

    # Reversible clear backs up and removes operator_guide.json.
    clr = clear_operator_guide(machine.root, apply=True)
    assert clr["applied"] is True
    assert Path(clr["backup_path"]).is_file()
    assert not (machine.root / "operator_guide.json").exists()
    empty = service.call("operator.guide", {"scope": "machine"})
    assert empty["machine"]["present"] is False


def test_project_constitutional_files_are_strictly_scoped_and_escape_proof(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    service = Service(machine)

    projects_root = tmp_path / "projects"
    app_dir = projects_root / "sample-app"
    app_dir.mkdir(parents=True)
    (projects_root / "AGENTS.md").write_text("# Root Workspace Rules\n", encoding="utf-8")
    (app_dir / "AGENTS.md").write_text("# Sample App Rules\n", encoding="utf-8")
    # Intra-project symlink deduplicates rather than repeating the same file twice.
    (app_dir / "CLAUDE.md").symlink_to(app_dir / "AGENTS.md")
    # Arbitrary non-constitutional files are never returned.
    (app_dir / ".env").write_text("SECRET=should_never_leak\n", encoding="utf-8")
    # Symlink escaping outside projects_root must be refused, never read.
    outside_secret = tmp_path / "outside.md"
    outside_secret.write_text("TOP_SECRET_OUTSIDE_CONTENT\n", encoding="utf-8")
    (app_dir / "GEMINI.md").symlink_to(outside_secret)

    # Unconfigured project_roots refuses cleanly.
    with pytest.raises(DeliveryError) as unconf:
        service.call("operator.guide", {"scope": "project", "cwd": str(app_dir)})
    assert unconf.value.reason == "invalid-request"

    # Configure project root (also test resolving via directory symlink).
    root_alias = tmp_path / "projects-link"
    root_alias.symlink_to(projects_root)
    set_operator_guide(machine.root, project_roots=[str(root_alias)], apply=True)

    # Reading via either canonical path or symlinked alias works and stays strictly scoped.
    res = service.call(
        "operator.guide", {"scope": "project", "cwd": str(root_alias / "sample-app")}
    )
    proj = res["project"]
    assert proj["present"] is True
    by_label = {e["label"]: e for e in proj["entries"]}
    assert list(by_label.keys()) == ["AGENTS.md", "sample-app/AGENTS.md", "sample-app/GEMINI.md"]
    assert by_label["AGENTS.md"]["text"] == "# Root Workspace Rules\n"
    assert by_label["sample-app/AGENTS.md"]["text"] == "# Sample App Rules\n"
    assert by_label["sample-app/GEMINI.md"]["status"] == "unavailable"
    assert by_label["sample-app/GEMINI.md"]["reason"] == "symlink-escapes-project-root"
    assert "TOP_SECRET_OUTSIDE_CONTENT" not in json.dumps(res)
    assert "should_never_leak" not in json.dumps(res)

    # Any cwd outside configured project_roots is refused.
    outside_dir = tmp_path / "other-dir"
    outside_dir.mkdir()
    with pytest.raises(DeliveryError) as out_exc:
        service.call("operator.guide", {"scope": "project", "cwd": str(outside_dir)})
    assert out_exc.value.reason == "invalid-request"


def test_remote_coordinator_reads_distinct_device_and_project_guides_and_mcp_contract(tmp_path):
    host_machine = Machine.create(tmp_path / "device_a")
    peer_machine = Machine.create(tmp_path / "device_b")

    # Distinct constitutional files and projects on device_a vs device_b.
    a_const = tmp_path / "a_AGENTS.md"
    a_const.write_text("# Device A Constitution\nProjects in /work/a.\n", encoding="utf-8")
    a_proj = tmp_path / "proj_a" / "alpha"
    a_proj.mkdir(parents=True)
    (a_proj / "AGENTS.md").write_text("# Alpha Project Rules\n", encoding="utf-8")

    b_const = tmp_path / "b_AGENTS.md"
    b_const.write_text("# Device B Constitution\nProjects in /work/b.\n", encoding="utf-8")
    b_proj = tmp_path / "proj_b" / "beta"
    b_proj.mkdir(parents=True)
    (b_proj / "CLAUDE.md").write_text("# Beta Project Rules\n", encoding="utf-8")

    nexus_doc = tmp_path / "nexus_charter.md"
    nexus_doc.write_text("# Shared Nexus Charter\nCoordinate clearly.\n", encoding="utf-8")

    with (
        RunningService(host_machine, None, False) as host_live,
        RunningService(peer_machine, None, False) as peer_live,
    ):
        host_machine.configure_url(host_live.url)
        peer_machine.configure_url(peer_live.url)
        nid = Client(host_machine).call("nexus.create", {"name": "multi-device"})["nexus_id"]
        Client(peer_machine).call("nexus.join", {"url": host_live.url, "nexus_id": nid})

        set_operator_guide(
            host_machine.root,
            live_files=[str(a_const)],
            project_roots=[str(a_proj.parent)],
            apply=True,
        )
        set_operator_guide(
            host_machine.root,
            nexus_id=nid,
            snapshot_files=[str(nexus_doc)],
            apply=True,
        )
        set_operator_guide(
            peer_machine.root,
            live_files=[str(b_const)],
            project_roots=[str(b_proj.parent)],
            apply=True,
        )

        # Coordinator connected to device_a remotely reads device_b's machine + project guides.
        from_a_for_b = Client(host_machine).call(
            "operator.guide",
            {"machine_id": peer_machine.machine_id, "cwd": str(b_proj)},
            nid,
        )
        assert from_a_for_b["machine_id"] == peer_machine.machine_id
        assert "Device B Constitution" in from_a_for_b["machine"]["entries"][0]["text"]
        assert "Beta Project Rules" in from_a_for_b["project"]["entries"][0]["text"]
        assert "Shared Nexus Charter" in from_a_for_b["nexus"]["entries"][0]["text"]

        # Coordinator connected to device_b reads device_b locally + nexus guide from device_a.
        from_b_local = Client(peer_machine).call("operator.guide", {"cwd": str(b_proj)}, nid)
        assert from_b_local["machine_id"] == peer_machine.machine_id
        assert "Device B Constitution" in from_b_local["machine"]["entries"][0]["text"]
        assert "Shared Nexus Charter" in from_b_local["nexus"]["entries"][0]["text"]

        # Coordinator connected to device_b remotely reads device_a's machine + project guides.
        from_b_for_a = Client(peer_machine).call(
            "operator.guide",
            {"machine_id": host_machine.machine_id, "cwd": str(a_proj)},
            nid,
        )
        assert from_b_for_a["machine_id"] == host_machine.machine_id
        assert "Device A Constitution" in from_b_for_a["machine"]["entries"][0]["text"]
        assert "Alpha Project Rules" in from_b_for_a["project"]["entries"][0]["text"]
        assert "Shared Nexus Charter" in from_b_for_a["nexus"]["entries"][0]["text"]

        # MCP tool publishes valid output_schema, advertises in instructions, and conforms.
        server = create_mcp(Client(host_machine))
        assert "operator_guide" in server.instructions
        assert len(server.instructions) <= 4096
        tools = {t.name: t for t in asyncio.run(server.list_tools())}
        assert "operator_guide" in tools
        mcp_res = asyncio.run(
            server.call_tool(
                "operator_guide",
                {
                    "nexus_id": nid,
                    "machine_id": peer_machine.machine_id,
                    "cwd": str(b_proj),
                },
            )
        )
        assert mcp_res.is_error is False
        jsonschema.validate(mcp_res.structured_content, tools["operator_guide"].output_schema)
        assert (
            "Device B Constitution" in mcp_res.structured_content["machine"]["entries"][0]["text"]
        )
