"""Coordinator notification proofs use isolated state and synthetic callback secrets."""

import asyncio
import base64
import hmac
import json
import threading
from contextlib import asynccontextmanager
from copy import deepcopy
from uuid import uuid4

import httpx2
import pytest
from mcp import Client as MCPClient
from mcp import types
from mcp.client.streamable_http import streamable_http_client
from pydantic import ConfigDict, TypeAdapter

from folded.event_delivery import CallbackError, PublicHttpsTransport, callback_url, signature
from folded.events import EventSource
from folded.machine import Machine
from folded.model import Coordinator, DeliveryError, canonical


class WireParams(types.RequestParams):
    model_config = ConfigDict(extra="allow")


def test_current_mcp_advertises_coordinator_events_without_replacing_tools(
    tmp_path, running_service
):
    machine = Machine.create(tmp_path / "events-machine")
    receiver = Receiver()
    with running_service(machine, polling=False) as server:
        server.service.events.transport = receiver

        async def exercise():
            observed = []

            async def capture(response):
                if response.headers.get("content-type", "").startswith("application/json"):
                    raw = await response.aread()
                    if raw:
                        observed.append(json.loads(raw))

            async with httpx2.AsyncClient(event_hooks={"response": [capture]}) as http:

                @asynccontextmanager
                async def transport():
                    async with streamable_http_client(
                        server.url + "/mcp", http_client=http
                    ) as streams:
                        yield streams

                async with MCPClient(transport()) as client:

                    async def event_call(method, params):
                        return await client.session.send_request(
                            types.Request[WireParams, str](
                                method=method, params=WireParams.model_validate(params)
                            ),
                            TypeAdapter(dict),
                        )

                    catalog = await event_call("events/list", {})
                    assert [row["name"] for row in catalog["events"]] == ["message.created"], (
                        "COORDINATOR_WAKE_EVENT_CATALOG_MISSING"
                    )
                    assert any(
                        row.get("result", {}).get("capabilities", {}).get("events") == {}
                        for row in observed
                    ), "EVENT_CAPABILITY_MISSING_FROM_ACTUAL_HTTP_DISCOVERY"
                    tools = {tool.name: tool for tool in (await client.list_tools()).tools}
                    assert len(tools) == 53, "PUBLISHED_TOOL_COUNT_CHANGED"
                    for name, open_world in (
                        ("session_activity", False),
                        ("session_quiescence", False),
                        ("machine_inventory", False),
                        ("release_check", True),
                        ("maintenance_plan", True),
                    ):
                        hints = tools[name].annotations
                        assert (
                            hints.read_only_hint,
                            hints.destructive_hint,
                            hints.open_world_hint,
                        ) == (True, False, open_world), "EVIDENCE_TOOL_HINTS_WRONG:" + name
                    for name in (
                        "session_context_usage",
                        "session_settings_read",
                        "session_settings_update",
                        "session_compact",
                        "session_compact_status",
                        "session_name_sync",
                    ):
                        hints = tools[name].annotations
                        assert hints.read_only_hint is False and hints.idempotent_hint is False, (
                            "CONTROL_TOOL_ADVERTISED_SAFE_TO_REPEAT:" + name
                        )
                    nexus = (
                        await client.call_tool("create_nexus", {"name": "wire"})
                    ).structured_content["nexus_id"]
                    target = (
                        await client.call_tool(
                            "create_coordinator", {"nexus_id": nexus, "handle": "target"}
                        )
                    ).structured_content["address"]
                    sender = (
                        await client.call_tool(
                            "create_coordinator", {"nexus_id": nexus, "handle": "sender"}
                        )
                    ).structured_content["address"]
                    params = {
                        "name": "message.created",
                        "arguments": {"nexus_id": nexus, "endpoint_id": target["endpoint_id"]},
                        "delivery": {
                            "mode": "webhook",
                            "url": "https://receiver.example/synthetic",
                            "secret": KEY,
                        },
                    }
                    subscribed = await event_call("events/subscribe", params)
                    assert subscribed["id"].startswith("sub_") and len(receiver.calls) == 1
                    assert receiver.calls[0][3].get("type") == "verification", (
                        "CALLBACK_CHALLENGE_MISSING_VERIFICATION_CONTROL_TYPE"
                    )
                    store = machine.store(nexus)
                    message = store.prepare(sender, target, "wire-only synthetic event")
                    store.accept(message)
                    server.service.events.tick()
                    assert receiver.notifications[0][3]["data"]["message_id"] == message.id
                    assert store.status(message.id)["deliveries"][0]["state"] == "pending"
                    assert (await event_call("events/unsubscribe", params))[
                        "resultType"
                    ] == "complete"
                    headers = {"Accept": "application/json, text/event-stream"}
                    initialized = await http.post(
                        server.url + "/mcp",
                        headers=headers,
                        json={
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "initialize",
                            "params": {
                                "protocolVersion": "2025-03-26",
                                "capabilities": {},
                                "clientInfo": {"name": "isolated-event-proof", "version": "1"},
                            },
                        },
                    )
                    init = initialized.json()["result"]
                    if initialized.headers.get("mcp-session-id"):
                        headers["Mcp-Session-Id"] = initialized.headers["mcp-session-id"]
                    headers["Mcp-Protocol-Version"] = init["protocolVersion"]
                    try:
                        await http.post(
                            server.url + "/mcp",
                            headers=headers,
                            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
                        )
                        assert init["capabilities"].get("events") == {}, (
                            "INITIALIZED_MCP_EVENT_CAPABILITY_MISSING"
                        )

                        async def initialized_call(method, data, number):
                            response = await http.post(
                                server.url + "/mcp",
                                headers=headers,
                                json={
                                    "jsonrpc": "2.0",
                                    "id": number,
                                    "method": method,
                                    "params": data,
                                },
                            )
                            return response.json()

                        listed = await initialized_call("events/list", {}, 2)
                        assert (
                            "error" not in listed
                            and listed["result"]["events"] == catalog["events"]
                        ), "INITIALIZED_MCP_EVENT_CATALOG_MISSING"
                        selected = await initialized_call("events/subscribe", params, 3)
                        assert (
                            "error" not in selected and selected["result"]["id"] == subscribed["id"]
                        ), "INITIALIZED_MCP_EVENT_SUBSCRIBE_FAILED"
                        revoked = await initialized_call("events/unsubscribe", params, 4)
                        assert "error" not in revoked and revoked["result"] == {}, (
                            "INITIALIZED_MCP_EVENT_UNSUBSCRIBE_FAILED"
                        )
                    finally:
                        if "Mcp-Session-Id" in headers:
                            await http.delete(server.url + "/mcp", headers=headers)
                    bad = await http.post(
                        server.url + "/mcp",
                        json={"jsonrpc": "2.0", "id": 99, "method": "events/list", "params": {}},
                        headers={
                            "Origin": "https://evil.example",
                            "Accept": "application/json, text/event-stream",
                        },
                    )
                    assert bad.status_code == 403, "EVENT_METHOD_BYPASSED_ORIGIN_SECURITY"

        try:
            asyncio.run(exercise())
        except ExceptionGroup as group:
            error = group
            while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
                error = error.exceptions[0]
            raise error from None


KEY = "whsec_" + base64.b64encode(b"synthetic-not-a-live-key-12345678").decode()


class Receiver:
    def __init__(self):
        self.calls = []
        self.codes = []
        self.bad_challenge = False
        self.entered = None
        self.release = None

    def post(self, url, headers, body):
        event = json.loads(body)
        self.calls.append((url, headers, body, event))
        if "challenge" in event:
            return 200, canonical(
                {"challenge": "wrong" if self.bad_challenge else event["challenge"]}
            ).encode()
        if self.entered:
            self.entered.set()
            assert self.release.wait(2), "TEST_CALLBACK_RELEASE_MISSING"
        code = self.codes.pop(0) if self.codes else 204
        if code == 0:
            raise CallbackError("synthetic-response-lost")
        return code, b""

    @property
    def notifications(self):
        return [row for row in self.calls if "eventId" in row[3]]


def event_fixture(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    store = machine.store(machine.host("events")["id"])
    sender, target, other = [Coordinator(str(uuid4())) for _ in range(3)]
    for name, endpoint in [("sender", sender), ("target", target), ("other", other)]:
        store.register(endpoint, name)
    receiver = Receiver()
    clock = [1000.0]
    source = EventSource(machine, receiver, lambda: clock[0])
    params = {
        "name": "message.created",
        "arguments": {"nexus_id": store.nexus_id, "endpoint_id": target.endpoint_id},
        "delivery": {"mode": "webhook", "url": "https://receiver.example/callback", "secret": KEY},
    }
    return machine, store, sender, target, other, receiver, clock, source, params


def assert_signed(headers, body, key=KEY):
    event = json.loads(body)
    if "eventId" in event:
        assert headers["webhook-id"] == event["eventId"], "EVENT_HEADER_BODY_ID_MISMATCH"
    stamp = headers["webhook-timestamp"]
    signed = headers["webhook-id"].encode() + b"." + stamp.encode() + b"." + body
    expected = base64.b64encode(hmac.digest(base64.b64decode(key[6:]), signed, "sha256")).decode()
    assert "v1," + expected in headers["webhook-signature"].split(), "EVENT_SIGNATURE_WRONG_BYTES"


def test_signed_notifications_survive_restart_without_ack_or_historic_replay(tmp_path):
    machine, store, sender, target, other, receiver, clock, source, params = event_fixture(tmp_path)
    original = store.prepare(sender, target, "pre-subscription original")
    store.accept(original)
    subscription = source.subscribe(params)
    assert len(receiver.calls) == 1
    assert_signed(receiver.calls[0][1], receiver.calls[0][2])
    source.tick()
    assert receiver.notifications == [], "ORIGINAL_INTRO_WAS_REPLAYED_AT_SUBSCRIBE"
    message = store.prepare(sender, target, "new notification", topic="work/ready")
    store.accept(message)
    receiver.codes = [503, 0, 204]
    source.tick()
    first = receiver.notifications[0]
    assert first[3]["data"]["message_id"] == message.id
    assert first[3]["data"]["recipient"] == target.as_dict(), "NOTIFICATION_CHANGED_RECIPIENT"
    assert first[3]["data"]["envelope"] == message.as_dict(), (
        "NOTIFICATION_CHANGED_ACCEPTED_ENVELOPE"
    )
    assert store.status(message.id)["deliveries"][0]["state"] == "pending", (
        "CALLBACK_FAILURE_ACKED_MAIL"
    )
    source.tick()
    assert len(receiver.notifications) == 1, "CALLBACK_BACKOFF_IGNORED"
    clock[0] += 3
    source = EventSource(machine, receiver, lambda: clock[0])
    source.tick()
    clock[0] += 5
    # Reading and even acknowledging mail do not erase its independent owed event.
    assert store.inbox(target)
    store.acknowledge(message.id, target)
    source = EventSource(machine, receiver, lambda: clock[0])
    source.tick()
    assert len(receiver.notifications) == 3
    assert len({row[3]["eventId"] for row in receiver.notifications}) == 1, "RETRY_CHANGED_EVENT_ID"
    assert len({row[2] for row in receiver.notifications}) == 1, "RETRY_CHANGED_EVENT_BODY"
    for _, headers, body, _ in receiver.notifications:
        assert_signed(headers, body)
    receipts = source.status()["subscriptions"][0]["receipts"]
    assert [r["http_status"] for r in receipts] == [503, 0, 204]
    assert [r["attempt"] for r in receipts] == [1, 2, 3], "RESTART_RESET_NOTIFICATION_ATTEMPTS"
    assert source.status()["subscriptions"][0]["pending_event"] is None
    assert store.status(original.id)["deliveries"][0]["state"] == "pending"
    fresh = store.prepare(sender, target, "callback receipt is not inbox delivery")
    store.accept(fresh)
    source.tick()
    assert store.status(fresh.id)["deliveries"][0]["state"] == "pending", "CALLBACK_2XX_ACKED_INBOX"
    assert receiver.notifications[-1][3]["data"]["message_id"] == fresh.id, (
        "CONFIRMED_EVENT_REPLAYED_INSTEAD_OF_NEXT_MESSAGE"
    )
    assert source.subscribe(params)["id"] == subscription["id"]
    source.tick()
    assert len(receiver.notifications) == 4, "REFRESH_REPLAYED_ACCEPTED_NOTIFICATION"
    assert source.store.path.stat().st_mode & 0o777 == 0o600
    public = canonical(source.status())
    assert KEY not in public and "receiver.example" not in public and fresh.body not in public, (
        "EVENT_STATUS_EXPOSED_PRIVATE_CALLBACK_DATA"
    )


def test_event_scope_lifecycle_filters_terminal_errors_and_rotation(tmp_path, monkeypatch):
    machine, store, sender, target, other, receiver, clock, source, params = event_fixture(tmp_path)
    params["arguments"]["topic_prefix"] = "work"
    source.subscribe(params)
    foreign = machine.store(machine.host("foreign")["id"])
    foreign.register(sender, "sender")
    foreign.register(target, "target")
    foreign.accept(foreign.prepare(sender, target, "same UUID, other nexus", topic="work"))
    for endpoint, t in [(other, "work"), (target, "workshop"), (target, "work/sub")]:
        store.accept(store.prepare(sender, endpoint, "scoped", topic=t))
    store.accept(store.prepare(target, target, "self", topic="work"))
    source.tick()
    assert len(receiver.notifications) == 1, "NOTIFICATION_SCOPE_OR_SEGMENT_FILTER_BROKEN"
    only = receiver.notifications[0][3]
    assert only["data"]["recipient"] == target.as_dict()
    assert only["data"]["envelope"]["topic"] == "work/sub", "EVENT_TOPIC_SEGMENT_FILTER_BROKEN"
    # A fresh exact scope in another nexus must not steal messages from this one.
    invalid = deepcopy(params)
    invalid["arguments"]["endpoint_id"] = str(uuid4())
    before = len(receiver.calls)
    with pytest.raises(DeliveryError):
        source.subscribe(invalid)
    assert len(receiver.calls) == before, "UNVERIFIED_SCOPE_CONTACTED_CALLBACK"
    receiver.bad_challenge = True
    with pytest.raises(DeliveryError, match="verification failed"):
        source.subscribe(params)
    receiver.bad_challenge = False
    old = KEY
    changed = deepcopy(params)
    changed["delivery"]["secret"] = (
        "whsec_" + base64.b64encode(b"different-synthetic-key-123456789").decode()
    )
    source.subscribe(changed)
    event = store.prepare(sender, target, "rotated", topic="work")
    store.accept(event)
    source.tick()
    assert receiver.notifications[-1][3]["data"]["message_id"] == event.id, (
        "SELF_WAKE_REPLACED_EXPECTED_EVENT"
    )
    assert_signed(receiver.notifications[-1][1], receiver.notifications[-1][2], old)
    assert_signed(
        receiver.notifications[-1][1], receiver.notifications[-1][2], changed["delivery"]["secret"]
    )
    for code in [410, 413]:
        source.subscribe(changed)
        terminal = store.prepare(sender, target, "terminal", topic="work")
        store.accept(terminal)
        receiver.codes = [code]
        source.tick()
        n = len(receiver.notifications)
        clock[0] += 65
        source.tick()
        assert len(receiver.notifications) == n, "TERMINAL_CALLBACK_WAS_RETRIED"
        source.subscribe(changed)
        source.tick()
        assert len(receiver.notifications) == n, "TTL_REFRESH_RETRIED_TERMINAL_EVENT"
        assert store.status(terminal.id)["deliveries"][0]["state"] == "pending"
    transient = store.prepare(sender, target, "bounded failures", topic="work")
    store.accept(transient)
    receiver.codes = [503] * 5
    before_failures = len(receiver.notifications)
    for _ in range(5):
        source.tick()
        clock[0] += 65
    n = len(receiver.notifications)
    assert len(receiver.notifications) == before_failures + 5, (
        "TRANSIENT_ATTEMPT_BUDGET_NOT_EXERCISED"
    )
    assert source.status()["subscriptions"][0]["status"] == "held", "BOUNDED_RETRIES_DID_NOT_HOLD"
    source.subscribe(changed)
    source.tick()
    assert len(receiver.notifications) == n, "TTL_REFRESH_RESET_RETRY_BUDGET"
    source.unsubscribe(changed)
    source.unsubscribe(changed)
    n = len(receiver.notifications)
    source.tick()
    assert len(receiver.notifications) == n
    raw = source.store.path.read_text()
    assert changed["delivery"]["secret"] not in raw and old not in raw, (
        "UNSUBSCRIBE_RETAINED_SIGNING_AUTHORITY"
    )
    assert '"receipts"' in raw, "UNSUBSCRIBE_DELETED_VALID_RECEIPT_HISTORY"
    source.subscribe(changed)
    clock[0] += 86401
    source.tick()
    assert changed["delivery"]["secret"] not in source.store.path.read_text(), (
        "EXPIRY_RETAINED_SIGNING_AUTHORITY"
    )
    source.subscribe(changed)
    large = store.prepare(sender, target, "λ" * 20000, topic="work")
    store.accept(large)
    with monkeypatch.context() as bounded:
        decode = json.loads

        def bounded_decode(value, *args, **kwargs):
            size = len(value.encode("utf-8")) if isinstance(value, str) else len(value)
            assert size <= 32768, "EVENT_DISPATCH_DESERIALIZED_OVERSIZE_RECORD"
            return decode(value, *args, **kwargs)

        bounded.setattr(json, "loads", bounded_decode)
        source.tick()
    data = receiver.notifications[-1][3]["data"]
    assert data["message_id"] == large.id and data["truncated"] and "envelope" not in data, (
        "LARGE_NOTIFICATION_FAILED_TO_USE_BOUNDED_RETRIEVAL_REFERENCE"
    )
    assert len(receiver.notifications[-1][2]) < 4096
    assert store.status(large.id)["envelope"]["body"] == "λ" * 20000, "SUMMARY_MODIFIED_INBOX_BYTES"
    cancelled = store.prepare(sender, target, "withdraw before retry", topic="work")
    store.accept(cancelled)
    receiver.codes = [503]
    source.tick()
    n = len(receiver.notifications)
    store.withdraw(cancelled.id)
    clock[0] += 65
    source.tick()
    assert len(receiver.notifications) == n, "WITHDRAWN_COPY_STARTED_ANOTHER_CALLBACK"
    assert (
        source.status()["subscriptions"][0]["receipts"][-1]["reason"]
        == "copy-cancelled-before-callback"
    )


def test_unsubscribe_serializes_against_exact_inflight_callback(tmp_path):
    _, store, sender, target, _, receiver, _, source, params = event_fixture(tmp_path)
    source.subscribe(params)
    store.accept(store.prepare(sender, target, "owned inflight callback"))
    receiver.entered, receiver.release = threading.Event(), threading.Event()
    tick = threading.Thread(target=source.tick)
    tick.start()
    assert receiver.entered.wait(2)
    finished = threading.Event()
    unsubscribe = threading.Thread(target=lambda: (source.unsubscribe(params), finished.set()))
    unsubscribe.start()
    try:
        assert not finished.wait(0.05), (
            "UNSUBSCRIBE_RETURNED_BEFORE_OWNED_INFLIGHT_CALLBACK_SETTLED"
        )
    finally:
        receiver.release.set()
    tick.join(2)
    unsubscribe.join(2)
    assert not tick.is_alive() and not unsubscribe.is_alive() and finished.is_set()
    n = len(receiver.notifications)
    store.accept(store.prepare(sender, target, "new post after unsubscribe"))
    source.tick()
    assert len(receiver.notifications) == n, "CALLBACK_STARTED_AFTER_UNSUBSCRIBE_RETURNED"


def test_callback_security_and_wire_signature_without_real_network(tmp_path, monkeypatch):
    from types import SimpleNamespace

    import folded.event_delivery as wire

    def no_network(*args, **kwargs):
        raise AssertionError("CALLBACK_NETWORK_STARTED_BEFORE_VALIDATION")

    monkeypatch.setattr(wire.socket, "create_connection", no_network)

    for url in [
        "http://example.com/a",
        "https://u:p@example.com/a",
        "https://example.com/a#fragment",
        "https://example.com/\nsecret",
    ]:
        with pytest.raises(CallbackError, match="invalid-https-callback"):
            callback_url(url)
    for addresses in [
        ["127.0.0.1"],
        ["8.8.8.8", "10.0.0.1"],
        ["224.0.0.1"],
        ["::1"],
        ["169.254.1.1"],
    ]:
        transport = PublicHttpsTransport(resolve=lambda *_: addresses)
        with pytest.raises(CallbackError, match="non-public"):
            transport.post("https://receiver.example/path-token", {}, b"{}")
    for bad in ["x", "whsec_" + base64.b64encode(b"short").decode(), KEY + "!"]:
        with pytest.raises(CallbackError, match="invalid-signing-secret"):
            signature([bad], "evt", 123, b"{}")
    clock = [0.0]
    monkeypatch.setattr(wire.time, "monotonic", lambda: clock[0])

    def slow_resolve(*_):
        clock[0] += 11
        return ["8.8.8.8"]

    with pytest.raises(CallbackError, match="callback-timeout"):
        PublicHttpsTransport(resolve=slow_resolve).post("https://receiver.example", {}, b"{}")
    clock[0] = 0
    observed = {}
    sock = SimpleNamespace(settimeout=lambda _: None, close=lambda: None)
    monkeypatch.setattr(
        wire.socket,
        "create_connection",
        lambda address, timeout: observed.setdefault("address", address) and sock,
    )
    monkeypatch.setattr(
        wire.ssl,
        "create_default_context",
        lambda: SimpleNamespace(
            wrap_socket=lambda raw, server_hostname: (
                observed.setdefault("sni", server_hostname) and sock
            )
        ),
    )

    class Connection:
        def __init__(self, host, port, timeout):
            observed["host"] = host

        def request(self, method, path, body, headers):
            observed.update(method=method, path=path, body=body)

        def getresponse(self):
            self.sock = None  # Connection: close must not break bounded body reads.
            return SimpleNamespace(status=302, read1=lambda n: b"")

        def close(self):
            pass

    monkeypatch.setattr(wire.http.client, "HTTPSConnection", Connection)
    assert (
        PublicHttpsTransport(resolve=lambda *_: ["8.8.8.8"]).post(
            "https://receiver.example/private?x=y", {}, b"{}"
        )[0]
        == 302
    )
    assert observed["address"] == ("8.8.8.8", 443) and observed["sni"] == "receiver.example"
    assert observed["method"] == "POST" and observed["path"] == "/private?x=y"


def test_transient_scope_failure_recovers_without_losing_the_owed_event(tmp_path, monkeypatch):
    machine, store, sender, target, _, receiver, clock, source, params = event_fixture(tmp_path)
    source.subscribe(params)
    message = store.prepare(sender, target, "owed during a transient store failure")
    store.accept(message)
    real_store, failures = machine.store, [1]

    def flaky(nexus_id):
        if failures:
            failures.pop()
            raise DeliveryError("unavailable", "synthetic transient nexus store failure")
        return real_store(nexus_id)

    monkeypatch.setattr(machine, "store", flaky)
    source.tick()
    assert receiver.notifications == []
    clock[0] += 120
    source.tick()
    assert [row[3]["data"]["message_id"] for row in receiver.notifications] == [message.id], (
        "TRANSIENT_SCOPE_FAILURE_STOPPED_NOTIFICATIONS"
    )


def test_refresh_reactivates_a_subscription_whose_scope_became_unavailable(tmp_path, monkeypatch):
    machine, store, sender, target, _, receiver, clock, source, params = event_fixture(tmp_path)
    source.subscribe(params)
    real_store = machine.store

    def ineligible(nexus_id):
        raise DeliveryError("invalid-request", "synthetic ineligible scope")

    monkeypatch.setattr(machine, "store", ineligible)
    source.tick()
    assert source.status()["subscriptions"][0]["status"] == "scope-unavailable"
    monkeypatch.setattr(machine, "store", real_store)
    source.subscribe(params)
    message = store.prepare(sender, target, "after a valid refresh")
    store.accept(message)
    source.tick()
    assert [row[3]["data"]["message_id"] for row in receiver.notifications] == [message.id], (
        "VALID_REFRESH_LEFT_SUBSCRIPTION_SCOPE_UNAVAILABLE"
    )


def test_every_subscribe_attempt_is_recorded_so_an_expiry_is_never_silent(tmp_path):
    machine, store, sender, target, _, receiver, clock, source, params = event_fixture(tmp_path)
    source.subscribe(params)
    clock[0] += 60
    source.subscribe(params)
    receiver.bad_challenge = True
    with pytest.raises(DeliveryError):
        source.subscribe(params)
    receiver.bad_challenge = False
    clock[0] += 86400 + 1
    source.tick()
    assert source.status(store.nexus_id)["subscriptions"][0]["status"] == "expired"
    source.subscribe(params)
    attempts = source.status(store.nexus_id)["attempts"]
    assert [row["outcome"] for row in attempts] == [
        "created",
        "refreshed",
        "unavailable",
        "renewed-after-expiry",
    ], "SUBSCRIBE_ATTEMPT_NOT_RECORDED"
    assert all(
        "secret" not in canonical(row) and "receiver.example" not in canonical(row)
        for row in attempts
    ), "ATTEMPT_LEDGER_LEAKS_CALLBACK_AUTHORITY"
    assert source.status("another-nexus") == {
        "now": clock[0],
        "attempts": [],
        "subscriptions": [],
    }, "EVENT_STATUS_NOT_SCOPED_TO_NEXUS"


def test_retired_subscriptions_do_not_exhaust_cap_and_idle_old_secret_scrubs_and_attempts_validate(
    tmp_path,
):
    from folded import contracts

    machine, store, _sender, target, _, _receiver, clock, source, params = event_fixture(tmp_path)
    for i in range(101):
        scoped = {
            **params,
            "arguments": {**params["arguments"], "topic_prefix": f"p{i}"},
        }
        source.subscribe(scoped)
        source.unsubscribe(
            {
                "name": scoped["name"],
                "arguments": scoped["arguments"],
                "delivery": {"mode": "webhook", "url": scoped["delivery"]["url"]},
            }
        )
    final = source.subscribe(params)
    assert final["id"], "RETIRED_SUBSCRIPTIONS_EXHAUSTED_CAP"
    rotated = {
        **params,
        "delivery": {
            **params["delivery"],
            "secret": "whsec_" + base64.b64encode(b"rotated-test-key-for-scrub-12345").decode(),
        },
    }
    source.subscribe(rotated)
    assert "old_secret" in source.store.path.read_text()
    clock[0] += 601
    source.tick()
    assert "old_secret" not in source.store.path.read_text(), "EXPIRED_OLD_SECRET_STILL_ON_DISK"
    with pytest.raises(DeliveryError):
        source.subscribe(
            {
                "event": "message.created",
                "arguments": {"nexus_id": store.nexus_id, "endpoint_id": 123},
                "delivery": {},
            }
        )
    validated = contracts.EventsStatus.model_validate(source.status(store.nexus_id))
    assert validated.attempts[-1].endpoint_id is None, "NON_STRING_ATTEMPT_BROKE_EVENTS_STATUS"


def test_public_https_transport_falls_back_across_validated_public_addresses(monkeypatch):
    import errno
    import socket

    from folded.event_delivery import CallbackError, PublicHttpsTransport

    tried = []

    def fake_connect(addr, timeout=None):
        tried.append(addr[0])
        raise OSError(errno.ENETUNREACH, "unreachable")

    monkeypatch.setattr(socket, "create_connection", fake_connect)
    transport = PublicHttpsTransport(
        resolve=lambda _host, _port, _t: ["2606:4700:4700::1111", "8.8.8.8"]
    )
    try:
        transport.post("https://receiver.example/callback", {}, b"{}")
    except CallbackError:
        pass
    assert tried == ["2606:4700:4700::1111", "8.8.8.8"], "TRANSPORT_STOPPED_AT_FIRST_ADDRESS"


def test_events_skip_purged_cached_callback_and_deliver_fresh_once_across_purge_and_restart(
    tmp_path,
):
    machine, store, sender, target, _, receiver, clock, source, params = event_fixture(tmp_path)
    source.subscribe(params)

    # Cache a pending callback by failing the first callback attempt with 503.
    purged_msg = store.prepare(sender, target, "purge before retry", topic="work")
    store.accept(purged_msg)
    receiver.codes = [503]
    source.tick()
    delivered_so_far = len(receiver.notifications)

    # Permanently delete all messages (empties messages + VACUUM + WAL truncate).
    purged = store.purge_messages(before="2099-01-01")
    assert purged["deleted_messages"] == 1 and store.disk_usage()["message_count"] == 0

    # Advancing past backoff must NOT send the purged cached callback.
    clock[0] += 65
    source.tick()
    assert len(receiver.notifications) == delivered_so_far, "PURGED_CACHED_CALLBACK_WAS_SENT"
    assert (
        source.status()["subscriptions"][0]["receipts"][-1]["reason"]
        == "copy-cancelled-before-callback"
    )

    # Across a fresh EventSource restart, a newly accepted message is delivered exactly once.
    restarted = EventSource(machine, transport=receiver, clock=lambda: clock[0])
    fresh = store.prepare(sender, target, "fresh after purge and restart", topic="work")
    store.accept(fresh)
    restarted.tick()
    restarted.tick()
    fresh_hits = [
        note[3]["data"]["message_id"]
        for note in receiver.notifications
        if note[3]["data"]["message_id"] == fresh.id
    ]
    assert fresh_hits == [fresh.id], "FRESH_EVENT_MISSING_OR_DUPLICATED_AFTER_PURGE_AND_RESTART"
