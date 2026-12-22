"""Published FoldedSpace output schemas match the structured content real calls return."""

import asyncio
import json
import re
from contextlib import asynccontextmanager
from importlib.resources import files
from uuid import uuid4

import jsonschema
import pytest
from mcp import Client as MCPClient
from mcp.client.streamable_http import streamable_http_client
from producer_shapes import SESSION_PAGE_SKIPPED

import folded.service
from folded.client import Client
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import REASONS, Envelope, Thread
from folded.native import Native
from folded.vendor import CONTROL_OPERATIONS, EVIDENCE_OPERATIONS

GENERIC = {"type": "object", "additionalProperties": True}


def run(exercise):
    """Surface the first assertion inside the SDK's task groups as the test's own failure."""
    try:
        asyncio.run(exercise())
    except BaseExceptionGroup as group:
        while isinstance(group, BaseExceptionGroup):
            group = group.exceptions[0]
        raise group from None


@asynccontextmanager
async def connected(url):
    @asynccontextmanager
    async def transport():
        async with streamable_http_client(url + "/mcp") as streams:
            yield streams

    async with MCPClient(transport()) as client:
        yield Tools(client, {t.name: t for t in (await client.list_tools()).tools})


class Tools:
    """Every call is validated against the schema the server itself published."""

    def __init__(self, client, catalog):
        self.client, self.catalog = client, catalog

    async def call(self, name, arguments=None, *, error=False):
        result = await self.client.call_tool(name, arguments or {})
        assert result.structured_content is not None, "NO_STRUCTURED_CONTENT:" + name
        jsonschema.validate(result.structured_content, self.catalog[name].output_schema)
        assert result.is_error is error, (name, result.structured_content)
        if error:
            assert set(result.structured_content) <= {"reason", "detail", "may_have_sent"}
            assert json.loads(result.content[0].text) == result.structured_content
        return result.structured_content


def qualified(machine):
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        operations = profile["qualified_operations"][vendor]
        operations.extend(
            (*EVIDENCE_OPERATIONS, *CONTROL_OPERATIONS, "sessions", "trace", "snapshot")
        )
        profile["qualified_features"].setdefault(vendor, []).append("keyset_sessions")
    (machine.root / "harness.json").write_text(json.dumps(profile))


def test_every_tool_publishes_a_specific_resolvable_object_schema(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    catalog = {tool.name: tool for tool in asyncio.run(create_mcp(Client(machine)).list_tools())}
    assert len(catalog) == 44
    for name, tool in catalog.items():
        schema = tool.output_schema
        assert schema and schema != GENERIC, "GENERIC_SCHEMA:" + name
        assert schema.get("type") == "object", "SCHEMA_ROOT_NOT_OBJECT:" + name
        assert len(schema.get("anyOf", [])) >= 2, "REFUSAL_ARM_MISSING:" + name
        jsonschema.Draft202012Validator.check_schema(schema)
        refusal = schema["$defs"]["Refusal"]
        assert set(refusal["properties"]["reason"]["enum"]) == REASONS, name
        for ref in re.findall(r'"\$ref": "#/\$defs/([^"]+)"', json.dumps(schema)):
            assert ref in schema["$defs"], (name, ref)


def test_messaging_results_and_refusals_conform(tmp_path, running_service):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                nexus = (await tools.call("create_nexus", {"name": "contracts"}))["nexus_id"]
                await tools.call("nexuses")
                await tools.call("evolve_nexus")
                await tools.call("rename_nexus", {"nexus_id": nexus, "name": "renamed"})
                boss = await tools.call("create_coordinator", {"nexus_id": nexus, "handle": "boss"})
                peer = await tools.call("create_coordinator", {"nexus_id": nexus, "handle": "peer"})
                await tools.call("participants", {"nexus_id": nexus})
                await tools.call("participants", {"nexus_id": nexus, "handle": "peer"})
                room = await tools.call("create_room", {"nexus_id": nexus, "name": "hall"})
                selector = {"room_id": room["room_id"]}
                for address in (boss["address"], peer["address"]):
                    await tools.call(
                        "membership",
                        {
                            "nexus_id": nexus,
                            "room": selector,
                            "address": address,
                            "action": "subscribe",
                        },
                    )
                await tools.call("rooms", {"nexus_id": nexus})
                await tools.call("rooms", {"nexus_id": nexus, "room": selector})
                direct = await tools.call(
                    "prepare_message",
                    {"nexus_id": nexus, "sender": "boss", "to": "peer", "body": "hi", "topic": "t"},
                )
                status = await tools.call(
                    "submit_message", {"nexus_id": nexus, "envelope": direct["envelope"]}
                )
                assert status["deliveries"][0]["state"] == "pending"
                post = await tools.call(
                    "prepare_message",
                    {"nexus_id": nexus, "sender": "boss", "to": selector, "body": "all"},
                )
                await tools.call(
                    "submit_message", {"nexus_id": nexus, "envelope": post["envelope"]}
                )
                reply = await tools.call(
                    "prepare_reply",
                    {
                        "nexus_id": nexus,
                        "original_id": direct["message_id"],
                        "sender": "peer",
                        "body": "back",
                    },
                )
                assert reply["envelope"]["reply_to"] == direct["message_id"]
                inbox = await tools.call("inbox", {"nexus_id": nexus, "address": peer["address"]})
                assert {m["message_id"] for m in inbox["messages"]} >= {direct["message_id"]}
                await tools.call("history", {"nexus_id": nexus, "to": selector})
                await tools.call("history", {"nexus_id": nexus, "to": "peer", "topic": "t"})
                await tools.call("topics", {"nexus_id": nexus, "room": selector})
                acked = await tools.call(
                    "acknowledge",
                    {
                        "nexus_id": nexus,
                        "message_id": direct["message_id"],
                        "address": peer["address"],
                    },
                )
                assert acked["deliveries"][0]["state"] == "delivered"
                await tools.call(
                    "delivery_status", {"nexus_id": nexus, "message_id": post["message_id"]}
                )
                await tools.call(
                    "withdraw_message", {"nexus_id": nexus, "message_id": post["message_id"]}
                )
                await tools.call("guide")
                await tools.call("workers")
                foreign = dict(direct["envelope"], nexus_id=str(uuid4()))
                refused = await tools.call(
                    "submit_message", {"nexus_id": nexus, "envelope": foreign}, error=True
                )
                assert refused["reason"] in {"foreign-nexus", "unknown-destination"}
                missing = await tools.call(
                    "participants", {"nexus_id": nexus, "handle": "nobody"}, error=True
                )
                assert missing["reason"] == "unknown-destination" and "may_have_sent" not in missing
                wrong = await tools.call(
                    "inbox", {"nexus_id": nexus, "address": "not-an-object"}, error=True
                )
                assert wrong["reason"] == "invalid-request", "ARGUMENT_REJECTION_NOT_STRUCTURED"
                # No per-tool schema exists for an unpublished name: a protocol-level error.
                unknown = await tools.client.call_tool("no_such_tool", {})
                assert unknown.is_error and unknown.structured_content is None
                assert "Unknown tool" in unknown.content[0].text

        run(exercise)


def test_bounce_and_room_envelopes_match_the_published_envelope(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("bounces")["id"]
    store = machine.store(nexus)
    boss = store.register({"endpoint_id": str(uuid4())}, "boss")
    room = store.create_room("hall")
    posted = store.prepare(boss["address"], {"room_id": room["room_id"]}, "all")
    from folded.contracts import Envelope as Published

    Published.model_validate(posted.as_dict())
    bounce = Envelope.from_dict(
        {
            "nexus_id": nexus,
            "sender": {"nexus_id": nexus},
            "to": boss["address"],
            "body": "undeliverable",
            "sent_at": posted.sent_at,
            "nonce": str(uuid4()),
            "bounce": {
                "original": posted.id,
                "failed_recipient": boss["address"],
                "reason": "dead_letter",
            },
        }
    )
    schema = Published.model_json_schema()
    jsonschema.validate(bounce.as_dict(), schema)
    jsonschema.validate(posted.as_dict(), schema)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate({**posted.as_dict(), "topic": None}, schema)


def test_native_families_conform_including_partial_and_replacement_arms(
    tmp_path, isolated_environment, running_service, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("native")["id"]
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.store(nexus).register(claude, "worker", {"cwd": str(tmp_path)})
    control = isolated_environment.harness / "control.json"
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                base = {"nexus_id": nexus, "participant": "worker"}
                await tools.call("session_list", {"nexus_id": nexus})
                await tools.call("session_trace", base)
                await tools.call("session_snapshot", base)
                await tools.call("session_activity", base)
                schema = tools.catalog["session_activity"].output_schema
                declared = schema["$defs"]["ActivityObservation"]["properties"].get("attention")
                assert declared and "needs_input" in declared["description"], "ATTENTION_UNDECLARED"
                waiting = schema["$defs"]["ActivityData"]["properties"].get("native_waiting_for")
                described = waiting and "permission prompt" in waiting["description"]
                assert described, "REASON_UNDECLARED"
                perms_prop = schema["$defs"]["ActivityData"]["properties"].get("permissions")
                assert perms_prop and "harness.agy-permissions.v1" in perms_prop["description"], (
                    "ACTIVITY_PERMISSIONS_UNDECLARED"
                )
                list_schema = tools.catalog["session_list"].output_schema
                list_perms = list_schema["$defs"]["SessionNative"]["properties"].get("permissions")
                assert list_perms and "harness.agy-permissions.v1" in list_perms["description"], (
                    "SESSION_LIST_PERMISSIONS_UNDECLARED"
                )
                perms_payload = {
                    "schema": "harness.agy-permissions.v1",
                    "state": "observed",
                    "observed_count": 0,
                    "omitted_count": 0,
                    "requests": [],
                    "resolution": "unavailable",
                    "reason": "authenticated-human-route-unavailable",
                }
                control.write_text(
                    json.dumps(
                        {
                            "response": {
                                "data": {
                                    "exists": True,
                                    "activity": {"state": "awaiting_approval"},
                                    "permissions": perms_payload,
                                }
                            }
                        }
                    )
                )
                act_p = await tools.call("session_activity", base)
                assert act_p["data"]["permissions"]["schema"] == "harness.agy-permissions.v1"
                list_p = await tools.call("session_list", {"nexus_id": nexus})
                assert (
                    list_p["sessions"][0]["native"]["permissions"]["schema"]
                    == "harness.agy-permissions.v1"
                )
                await tools.call("session_cancel", base, error=True)
                sent = [
                    {"state": "idle"},
                    {"state": "idle", "attention": "needs_input"},
                    {"state": "executing"},
                    {"state": "idle", "attention": "a-later-value"},
                    {"state": "idle", "attention": {"not": "a string"}},
                ]
                seen = []
                for activity in sent:
                    control.write_text(json.dumps({"response": {"data": {"activity": activity}}}))
                    seen.append((await tools.call("session_activity", base))["data"]["activity"])
                assert seen == sent, "ATTENTION_NOT_EXACT_THROUGH_MCP"
                for reason in ("permission prompt", "input needed", None, "absent"):
                    data = {"activity": {"state": "unknown", "attention": "needs_input"}}
                    if reason != "absent":
                        data["native_waiting_for"] = reason
                    unqualified = {
                        "status": "unavailable",
                        "partial": True,
                        "reason": "native-state-unqualified",
                        "data": data,
                    }
                    control.write_text(json.dumps({"response": unqualified}))
                    sample = await tools.call("session_activity", base)
                    assert (sample["status"], sample["partial"], sample["data"]) == (
                        "unavailable",
                        True,
                        data,
                    ), "UNQUALIFIED_ATTENTION_NOT_EXACT"
                control.unlink()
                await tools.call("session_quiescence", {"nexus_id": nexus, "registered": True})
                await tools.call("machine_inventory", {"nexus_id": nexus, "harness": "claude"})
                await tools.call(
                    "discover_sessions", {"nexus_id": nexus, "harness": "claude", "all": True}
                )
                usage = await tools.call(
                    "session_context_usage", {**base, "allow_interactive": True}
                )
                assert usage["operation"] == "context_usage"
                await tools.call("session_name_sync", base)
                record = {
                    "kind": "assistant",
                    "role": "assistant",
                    "text": "done",
                    "timestamp": None,
                    "native_item_id": "item-1",
                }
                trace_data = {"records": [record], "state": "saved"}
                control.write_text(json.dumps({"response": {"data": trace_data}}))
                traced = await tools.call("session_trace", base)
                assert traced["data"]["records"][0]["text"] == "done", "TRACE_RECORDS_LOST"
                row = {
                    "session_id": str(uuid4()),
                    "name": None,
                    "cwd": "/w",
                    "state": "saved",
                    "updated_at": None,
                    "created_at": None,
                    "managed": None,
                }
                page = {
                    "sessions": [row],
                    "next_cursor": None,
                    "complete": True,
                    "total_candidates": 1,
                    "total_matched": 1,
                    "skipped": dict.fromkeys(SESSION_PAGE_SKIPPED, 0),
                    "unsupported_fields": [],
                }
                control.write_text(json.dumps({"response": {"data": page}}))
                found = await tools.call(
                    "discover_sessions", {"nexus_id": nexus, "harness": "claude", "all": True}
                )
                assert found.get("status") == "ok", found.get("reason")
                assert found["data"]["sessions"][0]["folded"]["registered"] is False
                control.write_text(json.dumps({"exit": 3}))
                failed = await tools.call(
                    "session_settings_read", {**base, "allow_interactive": True}
                )
                assert failed["status"] != "ok"
                await tools.call("session_trace", base)
                control.write_text(json.dumps({"response": {"data": {"text": "x" * 40000}}}))
                limited = await tools.call("session_snapshot", {**base, "max_bytes": 8192})
                assert limited["truncated"] is True, "BOUNDED_SNAPSHOT_NOT_MARKED_TRUNCATED"
                control.write_text(json.dumps({"response": {"partial": True}}))
                partial = await tools.call(
                    "discover_sessions", {"nexus_id": nexus, "harness": "claude", "all": True}
                )
                assert partial["partial"] is True
                control.unlink()
                deadline = folded.service.Service._node

                def expired(self, nexus_id, thread, operation, arguments, *, deadline=None):
                    return {
                        "status": "unavailable",
                        "reason": "diagnostic-deadline",
                        "data": {},
                        "partial": True,
                        "truncated": False,
                    }

                monkeypatch.setattr(folded.service.Service, "_node", expired)
                late = await tools.call("session_trace", base)
                assert late["reason"] == "diagnostic-deadline"
                monkeypatch.setattr(folded.service.Service, "_node", deadline)

        run(exercise)


def test_creation_refusals_and_drift_are_structured_and_truthful(
    tmp_path, isolated_environment, running_service, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                start = {"harness": "claude", "cwd": str(tmp_path), "route": {}}
                missing = await tools.call("start_worker", start, error=True)
                assert missing["reason"] == "invalid-request" and "model" in missing["detail"]
                bad = await tools.call(
                    "start_worker", {**start, "model": "opus", "effort": "extreme"}, error=True
                )
                assert bad["reason"] == "invalid-request" and "effort" in bad["detail"]
                assert machine.workers() == [] and Native(machine).launch_attempts() == []
                created = await tools.call(
                    "start_worker", {**start, "model": "opus", "effort": "medium"}
                )
                assert created["launch"] == {
                    "requested": {"model": "opus", "effort": "medium"},
                    "effective": None,
                    "effective_source": "not-observed-at-launch",
                    "mismatches": None,
                }
                await tools.call("workers")
                real = folded.service.Service._call

                def drifted(self, operation, arguments=None, nexus_id=None):
                    value = real(self, operation, arguments, nexus_id)
                    return {**value, "unexpected": True} if operation == "nexus.list" else value

                monkeypatch.setattr(folded.service.Service, "_call", drifted)
                drift = await tools.call("nexuses", error=True)
                assert drift["reason"] == "internal-error", "DRIFT_MISLABELLED"
                assert "may have run" in drift["detail"]
                monkeypatch.setattr(folded.service.Service, "_call", real)

        run(exercise)


def test_older_launch_records_still_conform(tmp_path, running_service):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine)
    attempt = native.launches.begin(str(tmp_path), {"model": "opus", "effort": "medium"})
    started = machine.root / "launch-attempts" / attempt["launch_attempt_id"] / "started.json"
    older = json.loads(started.read_text())
    older.pop("requested")
    started.chmod(0o600)
    started.write_text(json.dumps(older) + "\n")
    codex = str(uuid4())
    native.launches.write(codex, "started", {"launch_attempt_id": codex, "state": "unconfirmed"})
    native.launches.write(
        codex, "result", {"state": "created", "requested": {"model": "m"}, "effective": {}}
    )
    machine.record_worker(
        Thread(machine.machine_id, "codex", str(uuid4())).as_dict(),
        {"cwd": str(tmp_path)},
        None,
        None,
        "created",
    )
    # The shape an earlier Folded persisted before native identity binding.
    machine.record_worker(
        Thread(machine.machine_id, "claude", str(uuid4())).as_dict(),
        {"cwd": str(tmp_path)},
        None,
        None,
        "starting",
    )
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                listed = await tools.call("workers")
                assert len(listed["launch_attempts"]) == 2
                assert sorted(w["state"] for w in listed["workers"]) == ["created", "starting"]

        run(exercise)


def test_unavailable_local_service_reports_that_nothing_was_sent(tmp_path, monkeypatch):
    from folded.client import Client
    from folded.mcp import create_mcp

    machine = Machine.create(tmp_path / "machine")
    machine.configure_url("http://127.0.0.1:9")
    server = create_mcp(Client(machine))

    async def exercise():
        async with MCPClient(server) as client:
            catalog = {t.name: t for t in (await client.list_tools()).tools}
            result = await client.call_tool("nexuses", {})
            assert result.is_error and result.structured_content["reason"] == "unavailable"
            assert result.structured_content.get("may_have_sent") is False, "MAY_HAVE_SENT_LOST"
            jsonschema.validate(result.structured_content, catalog["nexuses"].output_schema)

    run(exercise)


def test_mcp_surface_raises_no_tool_errors_of_its_own():
    source = files("folded").joinpath("mcp.py").read_text()
    assert "ToolError(" not in source, "A_FOLDED_REFUSAL_WOULD_LOSE_STRUCTURED_CONTENT"


def test_snapshot_text_and_style_runs_conform(tmp_path, isolated_environment, running_service):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("snapshots")["id"]
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.store(nexus).register(claude, "worker", {"cwd": str(tmp_path)})
    shown = {
        "text": "❯ /mcp ok",
        "style": [[2, 6, "#999999", False]],
        "source": "native-terminal-log",
    }
    control = isolated_environment.harness / "control.json"
    control.write_text(json.dumps({"response": {"data": shown, "partial": True}}))
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                snapshot = await tools.call(
                    "session_snapshot", {"nexus_id": nexus, "participant": "worker"}
                )
                assert snapshot["data"]["style"] == [[2, 6, "#999999", False]], (
                    "SNAPSHOT_STYLE_RUNS_LOST"
                )
                schema = tools.catalog["session_snapshot"].output_schema
                with pytest.raises(jsonschema.ValidationError):
                    jsonschema.validate(
                        {**snapshot, "data": {**shown, "style": [[2, 6, "#999999"]]}}, schema
                    )

        run(exercise)


def test_control_results_carry_their_typed_harness_data(
    tmp_path, isolated_environment, running_service
):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("controls")["id"]
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.store(nexus).register(claude, "worker", {"cwd": str(tmp_path)})
    control = isolated_environment.harness / "control.json"
    context = {
        "used_tokens": 41234,
        "capacity_tokens": None,
        "model": "claude-opus-5-5",
        "turn_id": str(uuid4()),
        "units": "tokens",
        "source": "native-transcript-usage",
        "observed_at": "2026-11-10T22:00:00Z",
        "estimation": "native-request-input-tokens",
        "freshness": "last-response",
        "cumulative_usage": None,
    }
    compaction = {
        "attempted": True,
        "acknowledged": None,
        "boundary_id": "b1",
        "terminal": "completed",
    }
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                base = {"nexus_id": nexus, "participant": "worker"}
                control.write_text(json.dumps({"response": {"data": {"context": context}}}))
                usage = await tools.call("session_context_usage", base)
                assert usage["data"]["context"]["used_tokens"] == 41234, "CONTEXT_DATA_LOST"
                settings = {
                    "observed": {"model": "claude-opus-5-5", "effort": "medium"},
                    "source": "native-transcript-request",
                    "effect_scope": "last_response",
                    "freshness": "compacted-since",
                }
                control.write_text(json.dumps({"response": {"data": settings}}))
                read = await tools.call("session_settings_read", base)
                assert read["data"]["effect_scope"] == "last_response"
                done = {"compaction": compaction, "lifecycle": {"unsubmitted_input": False}}
                control.write_text(json.dumps({"response": {"data": done, "dispatch": "possible"}}))
                compacted = await tools.call("session_compact", {**base, "allow_interactive": True})
                assert compacted["data"]["compaction"]["terminal"] == "completed"
                unavailable = {
                    "status": "unavailable",
                    "reason": "claude-structured-settings-control-unavailable",
                    "data": {},
                }
                control.write_text(json.dumps({"response": unavailable}))
                update = await tools.call("session_settings_update", {**base, "model": "opus"})
                assert update["dispatch"] == "not_started"

        run(exercise)


def test_registration_creation_and_guide_results_conform(
    tmp_path, isolated_environment, running_service, fake_codex
):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("registry")["id"]
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                thread = Thread(machine.machine_id, "claude", str(uuid4())).as_dict()
                registered = await tools.call(
                    "register_thread",
                    {
                        "nexus_id": nexus,
                        "address": thread,
                        "handle": "worker",
                        "route": {"cwd": str(tmp_path)},
                    },
                )
                assert registered["native_name"]["outcome"], "NATIVE_NAME_OUTCOME_MISSING"
                await tools.call(
                    "rename_participant", {"nexus_id": nexus, "address": thread, "handle": "w2"}
                )
                (isolated_environment.harness / "API.md").write_text("# Harness API\n")
                await tools.call("guide", {"topic": "harness"})
                route = {"app_server_endpoint": fake_codex.endpoint}
                start = {"harness": "codex", "cwd": str(tmp_path), "route": route}
                created = await tools.call(
                    "start_worker", {**start, "model": "gpt-6.1-sol", "effort": "high"}
                )
                assert created["launch"]["effective_source"] == "codex-thread-start"
                extra = await tools.call(
                    "start_worker",
                    {**start, "route": {**route, "label": "x"}, "model": "m", "effort": "high"},
                    error=True,
                )
                assert extra["reason"] == "invalid-request", "UNKNOWN_ROUTE_FIELD_NOT_REFUSED"
                listed = await tools.call("workers")
                assert len(listed["workers"]) == 1, "REFUSED_START_LEFT_A_WORKER"

        run(exercise)


def test_cli_worker_start_requires_model_and_effort_for_both_harnesses(tmp_path, capsys):
    from folded.cli import main

    for harness in ("claude", "codex"):
        for missing in ("--model", "--effort"):
            argv = ["worker", "start", "--harness", harness, "--cwd", str(tmp_path)]
            argv += [
                flag
                for pair in (("--model", "m"), ("--effort", "high"))
                for flag in pair
                if pair[0] != missing
            ]
            with pytest.raises(SystemExit) as refused:
                main(argv)
            assert refused.value.code == 2, "CLI_STARTED_WITHOUT_" + missing
            assert missing in capsys.readouterr().err


def test_folded_trim_keeps_style_runs_on_the_text_they_describe(
    tmp_path, isolated_environment, running_service
):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("trim")["id"]
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.store(nexus).register(claude, "worker", {"cwd": str(tmp_path)})
    text = "a" * 7000 + "GHOST" + "b" * 1000
    start = text.index("GHOST")
    shown = {"text": text, "style": [[0, 5, "red", False], [start, start + 5, "#999999", False]]}
    control = isolated_environment.harness / "control.json"
    # The peer sends the whole reply; Folded's own wrapper bound must cut it.
    control.write_text(json.dumps({"response": {"data": shown}, "ignore_max_bytes": True}))
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                snapshot = await tools.call(
                    "session_snapshot",
                    {"nexus_id": nexus, "participant": "worker", "max_bytes": 8192},
                )
                data = snapshot["data"]
                assert snapshot["truncated"] is True and len(data["text"]) < len(text)
                runs = [run for run in data["style"] if run[2] == "#999999"]
                assert runs and data["text"][runs[0][0] : runs[0][1]] == "GHOST", (
                    "STYLE_RUNS_NOT_REBASED"
                )

        run(exercise)


def test_redacted_snapshot_text_never_keeps_misaligned_style_runs(
    tmp_path, isolated_environment, running_service
):
    machine = Machine.create(tmp_path / "machine")
    qualified(machine)
    nexus = machine.host("redact")["id"]
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    machine.store(nexus).register(claude, "worker", {"cwd": str(tmp_path)})
    text = "Authorization: Bearer abc123secret then GHOST"
    start = text.index("GHOST")
    shown = {"text": text, "style": [[start, start + 5, "#999999", False]]}
    control = isolated_environment.harness / "control.json"
    control.write_text(json.dumps({"response": {"data": shown}}))
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                snapshot = await tools.call(
                    "session_snapshot", {"nexus_id": nexus, "participant": "worker"}
                )
                assert "abc123secret" not in snapshot["data"]["text"], "CREDENTIAL_NOT_REDACTED"
                assert snapshot["data"]["style"] is None, "MISALIGNED_STYLE_RUNS_SHIPPED"
                assert snapshot["partial"] is True

        run(exercise)


def test_empty_mcp_selectors_refuse_instead_of_falling_back_to_full_listings(
    tmp_path, running_service
):
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("selectors")["id"]
    with running_service(machine) as server:

        async def exercise():
            async with connected(server.url) as tools:
                p = await tools.client.call_tool("participants", {"nexus_id": nexus, "handle": ""})
                r = await tools.client.call_tool("rooms", {"nexus_id": nexus, "room": {}})
                assert p.is_error and r.is_error, "EMPTY_SELECTOR_FELL_BACK_TO_LIST"
                await tools.call("events_status", {"nexus_id": nexus})

        run(exercise)
