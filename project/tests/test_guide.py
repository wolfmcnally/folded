"""Agents can discover the RPC/MCP surfaces and the pinned Harness guide from the CLI."""

import hashlib
import re
from importlib.resources import files

import pytest

from folded.cli import main
from folded.machine import Machine
from folded.model import DeliveryError
from folded.service import Service


def test_help_leads_agents_to_rpc_mcp_and_guide(capsys):
    assert main([]) == 0
    text = capsys.readouterr().out
    for needle in ("folded guide", "POST /rpc", "/mcp", '"operation", "arguments", "nexus_id"'):
        assert needle in text, "HELP_DOES_NOT_LEAD_TO " + needle
    assert main(["guide"]) == 0
    assert capsys.readouterr().out == files("folded").joinpath("guide.md").read_text()


def test_guide_names_every_rpc_operation_the_mcp_tools_use():
    source = files("folded").joinpath("mcp.py").read_text()
    operations = set(re.findall(r'invoke\(\s*"([a-z_.]+)"', source))
    operations |= {"subscribe", "unsubscribe", "lookup", "participants", "members", "rooms"}
    rows = [
        line.split("|")[1]
        for line in files("folded").joinpath("guide.md").read_text().splitlines()
        if line.startswith("| `")
    ]
    documented = {op for cell in rows for op in re.findall(r"`([a-z_.]+)`", cell)}
    missing = sorted(operations - documented)
    assert not missing, "GUIDE_OMITS_RPC_OPERATIONS " + ", ".join(missing)


def test_harness_guide_is_the_pinned_artifact_text_with_provenance(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    service = Service(machine)
    with pytest.raises(DeliveryError, match="Pinned Harness guide is unavailable"):
        service.call("guide", {"topic": "harness"}, None)
    api = isolated_environment.harness / "API.md"
    api.write_text("# Generic harness API v1 — pinned test artifact\n")
    shown = service.call("guide", {"topic": "harness"}, None)
    assert shown["text"] == api.read_text(), "HARNESS_GUIDE_NOT_FROM_PINNED_ARTIFACT"
    assert shown["provenance"]["api_md_sha256"] == hashlib.sha256(api.read_bytes()).hexdigest(), (
        "HARNESS_GUIDE_DIGEST_DOES_NOT_MATCH_TEXT"
    )
    assert shown["provenance"]["artifact_root"] == str(isolated_environment.harness.resolve())
    assert shown["machine_id"] == machine.machine_id
    with pytest.raises(DeliveryError, match="folded or harness"):
        service.call("guide", {"topic": "methodology"}, None)


def test_guide_documents_every_declared_refusal_reason():
    from folded.model import REASONS

    text = files("folded").joinpath("guide.md").read_text()
    missing = sorted(reason for reason in REASONS if f"`{reason}`" not in text)
    assert not missing, "GUIDE_OMITS_REFUSAL_REASONS: " + ", ".join(missing)
