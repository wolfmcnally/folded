"""Public HTTP/MCP/CLI contracts on isolated machines and fake native endpoints."""

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import pytest
from mcp import Client as MCPClient

from folded.cli import main
from folded.client import Client, rpc
from folded.machine import Machine, server_url
from folded.model import DeliveryError, Thread
from folded.native import Native


def coordinator(client, nexus_id, handle):
    return client.call("coordinator.create", {"handle": handle}, nexus_id)["address"]


def state(client, nexus_id, message_id, recipient):
    return next(
        r
        for r in client.call("status", {"message_id": message_id}, nexus_id)["deliveries"]
        if r["recipient"] == recipient
    )


def deliver(server, client, nexus_id, message_id, recipient):
    for _ in range(4):
        server.service.tick()
        value = state(client, nexus_id, message_id, recipient)
        if value["state"] == "delivered":
            return value
        time.sleep(0.01)
    return value


def test_registry_direct_multi_nexus_selection_and_native_machine_boundaries(
    tmp_path, fake_claude, running_service
):
    first = Machine.create(tmp_path / "first")
    second = Machine.create(tmp_path / "second")
    fake_first, fake_second = fake_claude(), fake_claude()
    with (
        running_service(first, fake_first.native(first)) as a,
        running_service(second, fake_second.native(second)) as b,
    ):
        ca, cb = Client(first), Client(second)
        one = ca.call("nexus.create", {"name": "one"})["nexus_id"]
        two = cb.call("nexus.create", {"name": "two"})["nexus_id"]
        ca.call("nexus.join", {"url": b.url, "nexus_id": two})
        cb.call("nexus.join", {"url": a.url, "nexus_id": one})
        assert Machine.open(first.root).machine_id == first.machine_id != second.machine_id
        assert {n["nexus_id"] for n in ca.call("nexus.list")["nexuses"]} == {one, two}
        sender_one, sender_two = coordinator(ca, one, "lead"), coordinator(ca, two, "lead")
        thread = Thread(second.machine_id, "claude", str(uuid4()))
        fake_second.live(thread.session_id)
        for nexus, handle in [(one, "worker-one"), (two, "worker-two")]:
            ca.call(
                "register",
                {"address": thread.as_dict(), "handle": handle, "route": fake_second.route()},
                nexus,
            )
        first_send = ca.prepare(one, sender_one, "worker-one", "destination one")
        second_send = ca.prepare(two, sender_two, "worker-two", "destination two")
        ca.submit(first_send)
        ca.submit(second_send)
        assert deliver(a, ca, one, first_send.id, thread.as_dict())["state"] == "delivered"
        assert state(ca, two, second_send.id, thread.as_dict())["state"] == "pending", (
            "A NEXUS FORWARDED DELIVERY INTO ANOTHER DOMAIN"
        )
        assert deliver(b, ca, two, second_send.id, thread.as_dict())["state"] == "delivered"
        payloads = [
            json.loads(f["message"]["content"].split("\n", 1)[1]) for f in fake_second.frames
        ]
        assert {p["nexus_id"] for p in payloads} == {one, two}
        with pytest.raises(DeliveryError) as refused:
            rpc(a.url, "accept", {"envelope": second_send.as_dict()}, two)
        assert refused.value.reason == "foreign-nexus", "HOST ACCEPTED A FOREIGN NEXUS"
        wrong = {**thread.as_dict(), "machine_id": first.machine_id}
        with pytest.raises(DeliveryError) as refused:
            rpc(b.url, "native.probe", {"address": wrong, "route": fake_second.route()}, two)
        assert refused.value.reason == "unknown-destination", "EXECUTOR SUBSTITUTED A MACHINE"
        ca.call("nexus.rename", {"name": "renamed-one"}, one)
        assert ca.call("nexus.list")["nexuses"][0]["nexus_id"] in {one, two}
        assert rpc(a.url, "health")["nexuses"][0]["name"] == "renamed-one"
        assert ca.call("nexus.evolve")["implemented"] is False
        launched = cb.call(
            "worker.start",
            {
                "harness": "claude",
                "cwd": fake_second.route()["cwd"],
                "model": "opus",
                "effort": "medium",
                "register": False,
            },
            one,
        )
        listed = cb.call("worker.list", {}, one)
        assert launched["address"]["machine_id"] == second.machine_id == listed["machine_id"], (
            "NEXUS SELECTION REDIRECTED A LOCAL WORKER LAUNCH"
        )
        cb.call("worker.stop", {"address": launched["address"]}, one)

    assert Native(first).claude_config == Path(os.environ["CLAUDE_CONFIG_DIR"])
    assert Path(os.environ["HOME"]).is_relative_to(tmp_path)
    assert Path(os.environ["CODEX_HOME"]).is_relative_to(tmp_path)
    with pytest.raises(DeliveryError, match="HTTPS"):
        server_url("http://off-machine.example")


def test_public_codex_registration_loss_and_unreachability_are_distinct(
    tmp_path, fake_codex, running_service, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "managed"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
        args = {
            "address": thread.as_dict(),
            "handle": "worker",
            "route": {"cwd": str(tmp_path), "app_server_endpoint": fake_codex.endpoint},
        }
        with pytest.raises(DeliveryError) as refused:
            client.call("register", {**args, "managed": True}, nexus)
        assert refused.value.reason == "invalid-request", "PUBLIC CALLER ASSERTED CODEX MANAGEMENT"
        fake_codex.loaded.clear()
        with pytest.raises(DeliveryError) as refused:
            client.call("register", args, nexus)
        assert refused.value.reason == "management-unverified"
        fake_codex.loaded.add(thread.session_id)
        client.call("register", args, nexus)
        offline = client.prepare(nexus, sender, "worker", "temporarily unreachable")
        client.submit(offline)
        monkeypatch.setattr("folded.native.NATIVE_BUDGET", 0.1)
        fake_codex.starve = True
        server.service.tick()
        assert state(client, nexus, offline.id, thread.as_dict())["state"] == "pending", (
            "UNREACHABILITY BECAME MANAGEMENT LOSS"
        )
        assert client.call("lookup", {"value": "worker"}, nexus)["managed"]
        fake_codex.starve = False
        outgoing = client.prepare(
            nexus, thread.as_dict(), sender, "still accepted before known loss"
        )
        client.submit(outgoing)
        client.call("thread.mark_unmanaged", {"address": thread.as_dict()}, nexus)
        assert state(client, nexus, offline.id, thread.as_dict())["state"] == "unmanaged"
        assert state(client, nexus, outgoing.id, sender)["state"] == "unmanaged", (
            "KNOWN LOSS DID NOT CANCEL OUTGOING MAIL"
        )
        with pytest.raises(DeliveryError) as refused:
            client.submit(client.prepare(nexus, sender, "worker", "must refuse"))
        assert refused.value.reason == "unmanaged", "PUBLIC SEND BYPASSED KNOWN LOSS"
        monkeypatch.setattr("folded.native.NATIVE_BUDGET", 10)
        client.call("register", args, nexus)
        assert state(client, nexus, offline.id, thread.as_dict())["state"] == "unmanaged"
        monkeypatch.setattr("folded.native.NATIVE_BUDGET", 2)
        current = client.prepare(nexus, sender, "worker", "fresh positive registration")
        client.submit(current)
        assert deliver(server, client, nexus, current.id, thread.as_dict())["state"] == "delivered"


def test_satellite_delayed_request_fence_and_partial_ack_do_not_invent_delivery(
    tmp_path, fake_claude, running_service, monkeypatch
):
    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    fake = fake_claude()
    with running_service(host) as a, running_service(satellite, fake.native(satellite)) as b:
        client = Client(host)
        nexus = client.call("nexus.create", {"name": "room"})["nexus_id"]
        Client(satellite).call("nexus.join", {"url": a.url, "nexus_id": nexus})
        sender = coordinator(client, nexus, "lead")
        thread = Thread(satellite.machine_id, "claude", str(uuid4()))
        fake.live(thread.session_id)
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        envelope = client.prepare(nexus, sender, "worker", "delayed old request")
        client.submit(envelope)
        store = host.store(nexus)
        tranche = store.reserve(thread)
        messages = store.begin_transmission(tranche["attempt"])
        entered, release = threading.Event(), threading.Event()
        real_deliver = b.service.native.deliver

        def delayed(nexus_id, address, route, attempt, copies):
            if attempt == tranche["attempt"]:
                entered.set()
                assert release.wait(timeout=3)
            return real_deliver(nexus_id, address, route, attempt, copies)

        monkeypatch.setattr(b.service.native, "deliver", delayed)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(
                rpc,
                b.url,
                "native.deliver",
                {"address": thread.as_dict(), "attempt": tranche["attempt"], "messages": messages},
                nexus,
            )
            assert entered.wait(timeout=2)
            store.report(
                envelope.id,
                thread,
                tranche["attempt"],
                "uncertain",
                {
                    "message_id": envelope.id,
                    "recipient": thread.as_dict(),
                    "source": "isolated-lost-response",
                    "detail": "Request may still be in flight",
                },
            )
            a.service.tick()
            release.set()
            old = future.result(timeout=2)
        assert old["outcome"] == "pending" and old["evidence"].get("fenced"), (
            "DELAYED SATELLITE REQUEST ESCAPED ITS FENCE"
        )
        assert deliver(a, client, nexus, envelope.id, thread.as_dict())["state"] == "delivered"
        payloads = [json.loads(f["message"]["content"].split("\n", 1)[1]) for f in fake.frames]
        assert len(payloads) == 1 and payloads[0]["attempt"] != tranche["attempt"], (
            "DELAYED REQUEST CAUSED A SECOND NATIVE INPUT"
        )
        first = client.prepare(nexus, sender, "worker", "ack only this copy")
        second = client.prepare(nexus, sender, "worker", "this copy is not acknowledged")
        client.submit(first)
        client.submit(second)
        reserved = store.reserve(thread)
        copies = store.begin_transmission(reserved["attempt"])
        store.acknowledge(first.id, thread)
        result = rpc(
            b.url,
            "native.deliver",
            {"address": thread.as_dict(), "attempt": reserved["attempt"], "messages": copies},
            nexus,
        )
        a.service._report(store, thread, reserved["attempt"], copies, result)
        assert state(client, nexus, first.id, thread.as_dict())["state"] == "delivered"
        assert state(client, nexus, second.id, thread.as_dict())["state"] == "pending", (
            "ONE ACKNOWLEDGMENT CONFIRMED AN ENTIRE TRANCHE"
        )
        assert len(fake.frames) == 1
        assert deliver(a, client, nexus, second.id, thread.as_dict())["state"] == "delivered"


def test_sdk_http_coordinator_reconnect_rooms_and_exact_submission(tmp_path, running_service):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:

        async def exercise():
            async with MCPClient(server.url + "/mcp") as sdk:
                assert (
                    sdk.server_info.name == "folded-space"
                    and sdk.server_info.title == "FoldedSpace"
                )
                listed = await sdk.list_tools()
                tools = {tool.name: tool for tool in listed.tools}
                assert all(
                    name in tools
                    and tools[name].annotations.model_dump(by_alias=True)["readOnlyHint"]
                    for name in ("session_list", "session_trace")
                ), "MCP_DIAGNOSTICS_NOT_DISCOVERABLE_OR_NOT_OBSERVATIONAL"
                snapshot_tool = tools["session_snapshot"]
                assert (
                    not snapshot_tool.annotations.model_dump(by_alias=True)["readOnlyHint"]
                    and snapshot_tool.input_schema["properties"]["allow_attach"]["default"] is False
                ), "MCP_SNAPSHOT_HID_OPTIONAL_LIFECYCLE_EFFECT"
                assert tools["delivery_status"].annotations.model_dump(by_alias=True)[
                    "readOnlyHint"
                ], "MCP STATUS READ WAS MISLABELED"
                nexus = (await sdk.call_tool("create_nexus", {"name": "sdk"})).structured_content[
                    "nexus_id"
                ]
                first = (
                    await sdk.call_tool("create_coordinator", {"nexus_id": nexus, "handle": "lead"})
                ).structured_content["address"]
                second = (
                    await sdk.call_tool(
                        "create_coordinator", {"nexus_id": nexus, "handle": "other"}
                    )
                ).structured_content["address"]
                prepared = (
                    await sdk.call_tool(
                        "prepare_message",
                        {
                            "nexus_id": nexus,
                            "sender": first,
                            "to": second,
                            "body": "retained across reconnect",
                        },
                    )
                ).structured_content
                for _ in range(2):
                    sent = await sdk.call_tool(
                        "submit_message", {"nexus_id": nexus, "envelope": prepared["envelope"]}
                    )
                    assert not sent.is_error
                empty = await sdk.call_tool("inbox", {"nexus_id": nexus, "address": first})
                assert empty.structured_content["messages"] == [], "COORDINATOR INBOXES WERE MERGED"
            async with MCPClient(server.url + "/mcp") as sdk:
                inbox = (
                    await sdk.call_tool("inbox", {"nexus_id": nexus, "address": second})
                ).structured_content
                assert [m["message_id"] for m in inbox["messages"]] == [prepared["message_id"]], (
                    "RECONNECT LOST OR DUPLICATED RETAINED COORDINATOR MAIL"
                )
                reply = (
                    await sdk.call_tool(
                        "prepare_reply",
                        {
                            "nexus_id": nexus,
                            "original_id": prepared["message_id"],
                            "sender": second,
                            "body": "exact return",
                        },
                    )
                ).structured_content
                assert reply["envelope"]["to"] == first, "MCP REPLY LOST THE ORIGINAL SENDER"
                await sdk.call_tool(
                    "acknowledge",
                    {"nexus_id": nexus, "address": second, "message_id": prepared["message_id"]},
                )
                assert (
                    await sdk.call_tool("inbox", {"nexus_id": nexus, "address": second})
                ).structured_content["messages"] == [], "MCP ACKNOWLEDGMENT LEFT PENDING MAIL"
                room = (
                    await sdk.call_tool("create_room", {"nexus_id": nexus, "name": "standup"})
                ).structured_content
                selector = {"room_id": room["room_id"]}
                for who in [first, second]:
                    await sdk.call_tool(
                        "membership",
                        {
                            "nexus_id": nexus,
                            "room": selector,
                            "address": who,
                            "action": "subscribe",
                        },
                    )
                post = (
                    await sdk.call_tool(
                        "prepare_message",
                        {
                            "nexus_id": nexus,
                            "sender": first,
                            "to": {"room": "standup"},
                            "body": "room post",
                            "topic": "build/core",
                        },
                    )
                ).structured_content
                result = (
                    await sdk.call_tool(
                        "submit_message", {"nexus_id": nexus, "envelope": post["envelope"]}
                    )
                ).structured_content
                assert [r["recipient"] for r in result["deliveries"]] == [second], (
                    "MCP ROOM POST ECHOED TO ITS SENDER"
                )
                await sdk.call_tool("history", {"nexus_id": nexus, "to": selector})
                status = (
                    await sdk.call_tool(
                        "delivery_status", {"nexus_id": nexus, "message_id": post["message_id"]}
                    )
                ).structured_content
                assert status["deliveries"][0]["state"] == "pending", (
                    "MCP HISTORY ACKNOWLEDGED DELIVERY"
                )
                assert (
                    await sdk.call_tool("topics", {"nexus_id": nexus, "room": selector})
                ).structured_content["topics"], "MCP TOPIC DISCOVERY LOST USED TOPICS"
                refused = await sdk.call_tool(
                    "submit_message", {"nexus_id": str(uuid4()), "envelope": post["envelope"]}
                )
                assert refused.is_error and "foreign-nexus" in refused.content[0].text, (
                    "MCP REFUSAL LOOKED SUCCESSFUL"
                )

        try:
            asyncio.run(exercise())
        except ExceptionGroup as group:
            # SDK task groups wrap assertions; expose the leaf for accurate failure evidence.
            error = group
            while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
                error = error.exceptions[0]
            raise error from None


def test_cli_outbox_retry_plugin_export_and_second_server_refusal(
    tmp_path, running_service, monkeypatch, capsys
):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "cli"})["nexus_id"]
        _sender, target = coordinator(client, nexus, "lead"), coordinator(client, nexus, "other")
        original = server.service.call
        accepted = []

        def lost_response(operation, arguments=None, nexus_id=None):
            result = original(operation, arguments, nexus_id)
            if operation == "accept":
                accepted.append(arguments["envelope"])
                raise OSError("Isolated response loss after actual acceptance")
            return result

        monkeypatch.setattr(server.service, "call", lost_response)
        args = ["--state", str(machine.root), "--nexus", nexus]
        assert main([*args, "send", "--from", "lead", "--to", "other", "retain these bytes"]) == 1
        error = json.loads(capsys.readouterr().err)
        assert error["error"]["reason"] == "unavailable"
        with machine.db() as db:
            rows = list(db.execute("SELECT id,envelope FROM outbox"))
        assert len(rows) == 1, "CLI LOST ITS RETRY ENVELOPE"
        monkeypatch.setattr(server.service, "call", original)
        assert main([*args, "retry", rows[0]["id"]]) == 0
        retried = json.loads(capsys.readouterr().out)
        assert retried["message_id"] == rows[0]["id"]
        history = client.call("history", {"to": target}, nexus)["messages"]
        assert [m["message_id"] for m in history] == [rows[0]["id"]], (
            "CLI RETRY CREATED A SECOND SEND"
        )
        assert accepted and all(e == json.loads(rows[0]["envelope"]) for e in accepted)
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            port = unused.getsockname()[1]
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "folded.cli",
                "serve",
                "--state",
                str(machine.root),
                "--port",
                str(port),
            ],
            text=True,
            capture_output=True,
            timeout=5,
        )
        assert result.returncode and "already has a Folded server" in result.stderr, (
            "SECOND MACHINE SERVER ACQUIRED OWNERSHIP"
        )
        assert machine.info()["server_url"] == server.url, "REFUSED SERVER REBOUND THE ACTIVE URL"
    output = tmp_path / "FoldedSpace"
    assert main(["plugin", "--output", str(output), "--url", "https://folded.example"]) == 0
    capsys.readouterr()
    manifest = json.loads((output / "plugin.json").read_text())
    config = json.loads((output / "mcp.json").read_text())
    assert manifest["extensions"]["com.openai"]["interface"]["displayName"] == "FoldedSpace"
    assert set(config["mcpServers"]) == {"folded-space"}
    assert config["mcpServers"]["folded-space"]["url"] == "https://folded.example/mcp"
    before = (output / "mcp.json").read_bytes()
    assert main(["plugin", "--output", str(output)]) == 1
    assert (output / "mcp.json").read_bytes() == before, "PLUGIN EXPORT OVERWROTE EXISTING CONTENT"


def test_background_restart_reconciles_without_resubmission_and_shutdown_drains_writer(
    tmp_path, fake_claude, running_service, monkeypatch
):
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.live(thread.session_id, hold=True)
    with running_service(machine, fake.native(machine)) as first:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "restart"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        envelope = client.prepare(nexus, sender, "worker", "retained uncertain input")
        client.submit(envelope)
        first.service.tick()
        assert state(client, nexus, envelope.id, thread.as_dict())["state"] == "uncertain"
    assert len(fake.frames) == 1
    fake.record(thread.session_id, fake.frames[0]["message"]["content"])
    reopened = Machine.open(machine.root)
    with running_service(reopened, fake.native(reopened), polling=True) as second:
        client = Client(reopened)
        deadline = time.monotonic() + 3
        while (
            state(client, nexus, envelope.id, thread.as_dict())["state"] != "delivered"
            and time.monotonic() < deadline
        ):
            time.sleep(0.02)
        assert state(client, nexus, envelope.id, thread.as_dict())["state"] == "delivered", (
            "RESTART REQUIRED SENDER RESUBMISSION"
        )
        assert len(fake.frames) == 1, "RESTART REPLAYED UNCERTAIN NATIVE INPUT"
        entered, release = threading.Event(), threading.Event()
        original = second.service.tick

        def held_tick():
            entered.set()
            assert release.wait(timeout=3)
            original()

        monkeypatch.setattr(second.service, "tick", held_tick)
        assert entered.wait(timeout=2)
        second.server.should_exit = True
        time.sleep(0.25)
        with pytest.raises(DeliveryError, match="already has"):
            with reopened.server_lock():
                pass
        release.set()
    with reopened.server_lock():
        pass


def test_offline_polling_retains_reason_without_attempt_or_evidence_growth(
    tmp_path, fake_claude, running_service, monkeypatch
):
    from types import SimpleNamespace

    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    now = [time.monotonic()]
    monkeypatch.setattr("folded.service.time", SimpleNamespace(monotonic=lambda: now[0]))
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "offline"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        envelope = client.prepare(nexus, sender, "worker", "retained while offline")
        client.submit(envelope)
        server.service.tick()
        first = state(client, nexus, envelope.id, thread.as_dict())
        calls = len(fake.calls())
        for _ in range(100):
            server.service.tick()
        assert len(fake.calls()) == calls, "OFFLINE RECIPIENT EVADED BACKOFF"
        for _ in range(3):
            now[0] += 61
            server.service.tick()
        final = state(client, nexus, envelope.id, thread.as_dict())
        with machine.db() as db:
            attempts = db.execute("SELECT count(*) FROM attempts").fetchone()[0]
        assert (final["state"], final["reason"], final["evidence"], attempts) == (
            "pending",
            first["reason"],
            first["evidence"],
            0,
        ) and "unknown-session" in str(final["reason"]), "OFFLINE POLLING GREW DELIVERY JOURNALS"
        fake.live(thread.session_id)
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        from folded.native import NativeResult

        with monkeypatch.context() as patch:
            patch.setattr(
                server.service.native,
                "_send_harness",
                lambda *args: NativeResult("pending", "Controlled pre-input availability change"),
            )
            for _ in range(50):
                now[0] += 3
                server.service.tick()
        with machine.db() as db:
            pending_attempts = db.execute("SELECT count(*) FROM attempts").fetchone()[0]
        assert 2 <= pending_attempts <= 8, "READY PROBES RESET PENDING DELIVERY BACKOFF"
        now[0] += 61
        assert (
            deliver(server, client, nexus, envelope.id, thread.as_dict())["state"] == "delivered"
        ), "BACKOFF STRANDED A RECOVERED RECIPIENT"


def test_failed_satellite_join_does_not_publish_local_membership(
    tmp_path, running_service, monkeypatch
):
    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    with running_service(host) as a, running_service(satellite):
        nexus = Client(host).call("nexus.create", {"name": "join"})["nexus_id"]
        original = a.service.call

        def refuse_join(operation, arguments=None, nexus_id=None):
            if operation == "machine.join":
                raise DeliveryError("unavailable", "Controlled unreachable advertised satellite")
            return original(operation, arguments, nexus_id)

        monkeypatch.setattr(a.service, "call", refuse_join)
        with pytest.raises(DeliveryError, match="Controlled unreachable"):
            Client(satellite).call("nexus.join", {"url": a.url, "nexus_id": nexus})
        assert Machine.open(satellite.root).nexuses() == [], (
            "FAILED JOIN PUBLISHED LOCAL MEMBERSHIP"
        )


def test_native_lifecycle_failures_return_actionable_coded_refusals(tmp_path, running_service):
    machine = Machine.create(tmp_path / "machine")
    native = Native(machine, claude_command=str(tmp_path / "missing-claude"))
    with running_service(machine, native):
        client = Client(machine)
        observations = []
        for harness in ["codex", "claude"]:
            route = (
                {"app_server_endpoint": "unix://" + str(tmp_path / "missing.sock")}
                if harness == "codex"
                else {}
            )
            with pytest.raises(DeliveryError) as refused:
                client.call(
                    "worker.start",
                    {
                        "harness": harness,
                        "cwd": str(tmp_path),
                        "route": route,
                        "model": "opus" if harness == "claude" else "gpt-6.1-sol",
                        "effort": "medium",
                    },
                )
            observations.append(
                (harness, refused.value.reason, "Native lifecycle" in refused.value.detail)
            )
        attempts = {r["harness"]: r for r in native.launch_attempts()}
        refused_launches = [attempts["claude"]]
        # Every launch is fenced now; Codex's failed connection stays unconfirmed, never a worker.
        assert machine.workers() == [] and attempts["claude"]["state"] == "refused", (
            "DEFINITE LAUNCH REFUSAL BECAME A NATIVE WORKER"
        )
        assert attempts["codex"]["state"] == "unconfirmed"
        with pytest.raises(DeliveryError) as refused:
            client.call(
                "worker.stop",
                {
                    "address": Thread(
                        machine.machine_id, "claude", refused_launches[0]["launch_attempt_id"]
                    ).as_dict()
                },
            )
        assert (
            refused.value.reason == "invalid-state"
            and "recorded Folded-created" in refused.value.detail
        ), "LAUNCH ATTEMPT TOKEN WAS TREATED AS A NATIVE WORKER"
        thread = Thread(machine.machine_id, "claude", str(uuid4()))
        machine.record_worker(thread.as_dict(), {"cwd": str(tmp_path)}, "owned-id", "1", "created")
        with pytest.raises(DeliveryError) as refused:
            client.call("worker.stop", {"address": thread.as_dict()})
        observations.append(
            ("stop", refused.value.reason, "Native lifecycle" in refused.value.detail)
        )
        assert observations == [
            ("codex", "unavailable", True),
            ("claude", "unavailable", True),
            ("stop", "unavailable", True),
        ], "NATIVE LIFECYCLE FAILURE BECAME AN UNREADABLE SERVER ERROR: " + repr(observations)


def test_oversized_only_mail_backs_off_without_native_probe_churn(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from folded.model import Coordinator
    from folded.native import NativeResult
    from folded.service import Service
    from folded.vendor import MAX_PROMPT

    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("oversized")["id"]
    store = machine.store(nexus)
    sender, thread = Coordinator(str(uuid4())), Thread(machine.machine_id, "claude", str(uuid4()))
    store.register(sender, "sender")
    store.register(thread, "recipient", {"cwd": str(tmp_path)})
    envelope = store.prepare(sender, thread, "x" * MAX_PROMPT)
    store.accept(envelope)
    service = Service(machine)
    probes = []
    monkeypatch.setattr(
        service.native,
        "probe",
        lambda *a, **kw: probes.append(1) or NativeResult("ready", "synthetic ready"),
    )
    clock = [time.monotonic()]
    monkeypatch.setattr("folded.service.time", SimpleNamespace(monotonic=lambda: clock[0]))
    for _ in range(100):
        service.tick()
    assert len(probes) == 1 and store.status(envelope.id)["deliveries"][0]["state"] == "pending", (
        "OVERSIZED_MAIL_CAUSED_NATIVE_PROBE_CHURN"
    )
    with machine.db() as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0, (
            "OVERSIZED_MAIL_CREATED_TRANSMISSION_ATTEMPTS"
        )


def test_retained_exact_codex_route_revives_and_known_unmanaged_cannot_re_register(
    tmp_path, fake_codex, running_service
):
    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "retained"})["nexus_id"]
        sender = coordinator(client, nexus, "sender")
        thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
        arguments = {
            "address": thread.as_dict(),
            "handle": "worker",
            "route": {"cwd": str(tmp_path), "app_server_endpoint": fake_codex.endpoint},
        }
        client.call("register", arguments, nexus)
        fake_codex.loaded.clear()
        envelope = client.prepare(nexus, sender, "worker", "Deliberate retained-route input")
        client.submit(envelope)
        assert (
            deliver(server, client, nexus, envelope.id, thread.as_dict())["state"] == "delivered"
            and len(fake_codex.queues) == 1
        ), "RETAINED_CODEX_ROUTE_COULD_NOT_REVIVE_EXACT_SESSION"
        client.call("thread.mark_unmanaged", {"address": thread.as_dict()}, nexus)
        with pytest.raises(DeliveryError) as refused:
            client.call("register", arguments, nexus)
        assert refused.value.reason == "unmanaged", "KNOWN_UNMANAGED_THREAD_RE_REGISTERED"


@pytest.mark.parametrize("woke", [True, False], ids=["after-wake", "before-wake"])
def test_dispatcher_never_repeats_a_refused_native_revival(
    tmp_path, fake_claude, running_service, monkeypatch, woke
):
    from types import SimpleNamespace

    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    fake.saved(thread.session_id)
    now = [time.monotonic()]
    monkeypatch.setattr("folded.service.time", SimpleNamespace(monotonic=lambda: now[0]))
    native = fake.native(machine)
    sent = []
    lifecycle = {"wake": {"attempted": woke, "outcome": "confirmed" if woke else "not_requested"}}

    def refuse(operation, target, attempt, **options):
        if operation != "deliver":
            return original(operation, target, attempt, **options)
        sent.append(attempt)
        return {
            "target": target,
            # Harness reports an unverified native lifecycle effect as uncertain.
            "status": "uncertain" if woke else "unavailable",
            "dispatch": "not_started",
            "reason": "native-copy-refused" if woke else "session-workspace-unavailable",
            "evidence": [],
            "data": {"lifecycle": lifecycle, "revived": False},
        }

    original = native.vendor.call
    monkeypatch.setattr(native.vendor, "call", refuse)
    with running_service(machine, native) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "held"})["nexus_id"]
        sender = coordinator(client, nexus, "lead")
        client.call(
            "register",
            {"address": thread.as_dict(), "handle": "worker", "route": fake.route()},
            nexus,
        )
        envelope = client.prepare(nexus, sender, "worker", "One accepted task.")
        client.submit(envelope)
        for _ in range(20):
            now[0] += 61
            server.service.tick()
        final = state(client, nexus, envelope.id, thread.as_dict())
    if woke:
        # A wake ran and input was refused: reconcile-only, never another wake.
        assert len(sent) == 1 and final["state"] == "uncertain", (
            "REFUSED_REVIVAL_WAS_REPEATED_BY_THE_DISPATCHER"
        )
    else:
        # Nothing native happened: the delivery stays pending and may be reconsidered.
        assert len(sent) > 1 and final["state"] == "pending", (
            "PRE_WAKE_REFUSAL_WAS_NOT_RECONSIDERED"
        )


def test_rpc_internal_error_is_not_masked_as_invalid_request_and_unregistered_start_validates(
    tmp_path, running_service, monkeypatch
):
    from folded.client import RpcUnavailable, rpc

    machine = Machine.create(tmp_path / "machine")
    with running_service(machine) as server:
        monkeypatch.setattr(
            server.service,
            "_nexus_info",
            lambda _row: (_ for _ in ()).throw(KeyError("internal-bug")),
        )
        server.service.machine.host("boom")
        try:
            rpc(server.url, "nexus.list")
            got = ("ok", False)
        except RpcUnavailable as exc:
            got = (exc.reason, exc.may_have_sent)
        except DeliveryError as exc:
            got = (exc.reason, False)
        assert got == ("unavailable", True), "INTERNAL_ERROR_MASKED_AS_INVALID_REQUEST"
        try:
            server.service.call(
                "worker.start",
                {"harness": "claude", "cwd": str(tmp_path), "register": False, "bogus": 1},
            )
            bad = "ok"
        except DeliveryError as exc:
            bad = exc.reason
        assert bad == "invalid-request", "UNREGISTERED_START_ALLOWED_UNKNOWN_FIELD"
