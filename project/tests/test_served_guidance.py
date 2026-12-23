"""The served FoldedSpace surface explains itself: workflow, guide, parameters, neighbours."""

import asyncio

from folded.client import Client
from folded.machine import Machine
from folded.mcp import create_mcp


def served(tmp_path):
    server = create_mcp(Client(Machine.create(tmp_path / "machine")))
    return server, {tool.name: tool for tool in asyncio.run(server.list_tools())}


def test_every_served_parameter_is_described_and_otherwise_unchanged(tmp_path):
    server, tools = served(tmp_path)
    internal = {tool.name: tool for tool in server._tool_manager.list_tools()}
    for name, tool in tools.items():
        # Independent baseline: the schema the SDK derives from the tool's own signature.
        baseline = internal[name].fn_metadata.arg_model.model_json_schema(by_alias=True)
        served_schema = tool.input_schema or {}
        assert set(served_schema.get("properties", {})) == set(baseline.get("properties", {})), (
            "SERVED_PARAMETERS_DIFFER_FROM_SIGNATURE",
            name,
        )
        assert served_schema.get("required") == baseline.get("required"), ("REQUIRED_CHANGED", name)
        for parameter, schema in served_schema.get("properties", {}).items():
            assert (schema.get("description") or "").strip(), ("SERVED_PARAMETER_UNDESCRIBED", name)
            expected = {
                k: v for k, v in baseline["properties"][parameter].items() if k != "description"
            }
            assert {k: v for k, v in schema.items() if k != "description"} == expected, (
                "DESCRIPTION_ENRICHMENT_CHANGED_SCHEMA",
                name,
                parameter,
            )
    assert (
        len(tools) == 53
        and sum(len(t.input_schema.get("properties", {})) for t in tools.values()) == 219
    ), "MESSAGE_LIMITS_PARAMETER_COUNT"


def test_instructions_name_the_workflow_and_the_guide_within_the_client_limit(tmp_path):
    server, _ = served(tmp_path)
    text = server.instructions
    assert "Call guide for the full procedures" in text and "guide always returns the current" in (
        text
    ), "INSTRUCTIONS_DO_NOT_POINT_TO_THE_GUIDE"
    assert all(
        step in text
        for step in (
            "discover_sessions",
            "prepare_message once",
            "delivery_status",
            "session_trace first",
        )
    ), "INSTRUCTIONS_DO_NOT_NAME_THE_WORKFLOW"
    assert "bare local filesystem paths" in text and "get_attachment" in text, (
        "INSTRUCTIONS_MISSING_ATTACHMENT_GUIDANCE"
    )
    assert len(text) <= 4096, "INSTRUCTIONS_EXCEED_CLIENT_TRUNCATION_LIMIT"


def test_neighbouring_session_tools_say_how_they_differ(tmp_path):
    _, tools = served(tmp_path)
    trio = ("participants", "session_list", "discover_sessions")
    for name in trio:
        others = [other for other in trio if other != name]
        assert any(other in tools[name].description for other in others), (
            "NEIGHBOUR_NOT_DISTINGUISHED",
            name,
        )


def test_served_sandbox_text_says_read_only_has_no_network_and_omission_inherits(tmp_path):
    _, tools = served(tmp_path)
    text = tools["start_worker"].input_schema["properties"]["sandbox"]["description"]
    assert "network" in text and "inherit" in text, "SANDBOX_GUIDANCE_HIDES_NETWORK_OR_DEFAULT"


def test_served_compact_text_says_the_delivery_wait_ends_with_the_call(tmp_path):
    _, tools = served(tmp_path)
    text = " ".join(tools["session_compact"].description.split())
    assert "waits meanwhile" not in text and "only while this call runs" in text, (
        "COMPACT_GUIDANCE_IMPLIES_DELIVERY_WAITS_FOR_COMPLETION"
    )
