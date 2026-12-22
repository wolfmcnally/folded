"""Any extant native session is addressable by its exact ID: adopted on first use."""

import json
from uuid import uuid4

import pytest
from producer_shapes import SESSION_PAGE_SKIPPED
from test_service import coordinator, deliver

from folded.client import Client
from folded.machine import Machine
from folded.model import DeliveryError, Thread
from folded.native import Native
from folded.service import Service


def endpoint_page(endpoint=None):
    """The first sessions page; adoption reads only its default Codex endpoint."""
    data = {
        "sessions": [],
        "next_cursor": None,
        "complete": True,
        "total_candidates": 0,
        "total_matched": 0,
        "skipped": dict.fromkeys(SESSION_PAGE_SKIPPED, 0),
        "unsupported_fields": [],
    }
    if endpoint is not None:
        data["default_endpoint"] = endpoint
    return data


@pytest.fixture
def adoption(tmp_path, isolated_environment):
    harness = isolated_environment.harness
    profile = isolated_environment.profile
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].append("sessions")
        profile["qualified_features"][vendor].append("keyset_sessions")
    profile["qualified_features"]["codex"].append("active_elsewhere_refusal")

    def control(**mode):
        (harness / "control.json").write_text(json.dumps(mode))

    def requests():
        journal = harness / "requests.jsonl"
        lines = journal.read_text().splitlines() if journal.exists() else []
        return [json.loads(line) for line in lines]

    return control, requests, profile


def test_unregistered_claude_session_is_adopted_by_first_message_and_delivered(
    tmp_path, adoption, fake_claude, running_service
):
    _, requests, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    fake = fake_claude()
    sid = str(uuid4())
    fake.live(sid)
    with running_service(machine, fake.native(machine)) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "adopt"})["nexus_id"]
        sender = coordinator(client, nexus, "sender")
        thread = Thread(machine.machine_id, "claude", sid).as_dict()
        envelope = client.prepare(nexus, sender, thread, "Hello extant session")
        client.submit(envelope)
        adopted = client.call("lookup", {"value": thread}, nexus)
        assert (adopted["handle"], adopted["route"]) == ("claude-" + sid, fake.route()), (
            "EXTANT_SESSION_NOT_ADOPTED_WITH_DETERMINISTIC_HANDLE"
        )
        assert deliver(server, client, nexus, envelope.id, thread)["state"] == "delivered", (
            "ADOPTED_SESSION_NOT_DELIVERED"
        )
        observed = len([r for r in requests() if r["operation"] == "observe"])
        client.prepare(nexus, sender, thread, "Again")
    after = [r["operation"] for r in requests()]
    assert len([o for o in after if o == "observe"]) == observed, "ADOPTED_ROW_NOT_REUSED"
    assert "rename" not in after, "ADOPTION_RENAMED_THE_NATIVE_SESSION"


def test_unregistered_cold_codex_thread_is_adopted_at_reported_endpoint_traced_and_resumed(
    tmp_path, adoption, fake_codex, running_service
):
    control, requests, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    fake_codex.loaded.clear()
    sid = fake_codex.session_id
    control(sessions=endpoint_page(fake_codex.endpoint))
    with running_service(machine) as server:
        client = Client(machine)
        nexus = client.call("nexus.create", {"name": "adopt"})["nexus_id"]
        sender = coordinator(client, nexus, "sender")
        thread = Thread(machine.machine_id, "codex", sid).as_dict()
        client.call("session.trace", {"value": thread}, nexus)
        assert client.call("lookup", {"value": thread}, nexus)["route"] == {
            "app_server_endpoint": fake_codex.endpoint
        }, "CODEX_NOT_ADOPTED_AT_REPORTED_DEFAULT_ENDPOINT"
        assert not any(r["operation"] == "deliver" for r in requests()), "TRACE_REVIVED"
        envelope = client.prepare(nexus, sender, thread, "Cold thread input")
        client.submit(envelope)
        assert deliver(server, client, nexus, envelope.id, thread)["state"] == "delivered", (
            "ADOPTED_COLD_CODEX_THREAD_NOT_RESUMED"
        )
        assert len(fake_codex.queues) == 1


@pytest.mark.parametrize(
    "harness, mode, reason",
    [
        ("claude", {}, "unknown-destination"),
        (
            "claude",
            {"response": {"status": "unavailable", "reason": "ambiguous-native-identity"}},
            "integrity-conflict",
        ),
        (
            "claude",
            {"response": {"status": "unavailable", "reason": "native-roster-unavailable"}},
            "unavailable",
        ),
        ("codex", {"sessions": endpoint_page()}, "management-unverified"),
    ],
    ids=["absent", "ambiguous", "unconfirmed", "codex-no-endpoint"],
)
def test_unconfirmed_session_refuses_typed_and_writes_no_row(
    tmp_path, adoption, harness, mode, reason
):
    control, _, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    thread = Thread(machine.machine_id, harness, str(uuid4()))
    control(**mode)
    with pytest.raises(DeliveryError) as refused:
        Service(machine).call("session.trace", {"value": thread.as_dict()}, nexus)
    assert refused.value.reason == reason, "UNCONFIRMED_SESSION_REASON_WRONG"
    assert machine.store(nexus).participants() == [], "UNCONFIRMED_SESSION_WAS_ADOPTED"


def test_codex_adoption_needs_the_active_elsewhere_refusal(tmp_path, adoption, fake_codex):
    control, requests, profile = adoption
    profile["qualified_features"]["codex"].remove("active_elsewhere_refusal")
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    control(sessions=endpoint_page(fake_codex.endpoint))
    thread = Thread(machine.machine_id, "codex", fake_codex.session_id)
    with pytest.raises(DeliveryError) as refused:
        Service(machine).call("session.trace", {"value": thread.as_dict()}, nexus)
    assert "active_elsewhere_refusal" in refused.value.detail and not requests(), (
        "CODEX_ADOPTED_WITHOUT_SECOND_LOADER_PROTECTION"
    )


def test_existing_and_unmanaged_rows_are_never_rewritten(tmp_path, adoption, fake_codex):
    _, requests, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    store = machine.store(nexus)
    claude = Thread(machine.machine_id, "claude", str(uuid4()))
    store.register(claude, "chosen", {"cwd": "/mine"})
    codex = Thread(machine.machine_id, "codex", fake_codex.session_id)
    store.register(codex, "worker", {"cwd": "/w", "app_server_endpoint": "unix:///x.sock"}, True)
    store.mark_unmanaged(codex)
    before = store.participants()
    service = Service(machine)
    sender = service.call("coordinator.create", {"handle": "sender"}, nexus)["address"]
    service.call("prepare", {"sender": sender, "to": claude.as_dict(), "body": "x"}, nexus)
    prepared = service.call(
        "prepare", {"sender": sender, "to": codex.as_dict(), "body": "x"}, nexus
    )
    with pytest.raises(DeliveryError) as refused:
        service.call("accept", {"envelope": prepared}, nexus)
    assert refused.value.reason == "unmanaged", "UNMANAGED_ROW_BECAME_DELIVERABLE"
    after = [p for p in store.participants() if "session_id" in p["address"]]
    assert after == [p for p in before if "session_id" in p["address"]], (
        "ADOPTION_REWROTE_AN_EXISTING_ROW"
    )
    assert not requests(), "REGISTERED_ROW_WAS_RE_RESOLVED"


def test_unknown_sender_or_malformed_request_adopts_nothing(tmp_path, adoption):
    _, requests, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    thread = Thread(machine.machine_id, "claude", str(uuid4())).as_dict()
    service = Service(machine)
    stranger = {"endpoint_id": str(uuid4())}
    for operation, args in [
        ("prepare", {"sender": stranger, "to": thread, "body": "x"}),
        ("session.trace", {"value": thread, "limit": 0}),
        ("session.control", {"value": thread, "operation": "no-such-control"}),
    ]:
        with pytest.raises(DeliveryError):
            service.call(operation, args, nexus)
    assert machine.store(nexus).participants() == [] and not requests(), (
        "A_REFUSED_REQUEST_STILL_ADOPTED"
    )


def test_satellite_session_is_adopted_through_its_own_machine(
    tmp_path, adoption, fake_claude, running_service
):
    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    fake = fake_claude()
    sid = str(uuid4())
    fake.live(sid)
    thread = Thread(satellite.machine_id, "claude", sid).as_dict()
    with running_service(host, fake_claude().native(host)) as a:
        client = Client(host)
        nexus = client.call("nexus.create", {"name": "adopt"})["nexus_id"]
        with running_service(satellite, fake.native(satellite)):
            Client(satellite).call("nexus.join", {"url": a.url, "nexus_id": nexus})
            client.call("session.trace", {"value": thread}, nexus)
            assert client.call("lookup", {"value": thread}, nexus)["route"] == fake.route(), (
                "SATELLITE_SESSION_NOT_ADOPTED_THROUGH_ITS_MACHINE"
            )
        stray = {**thread, "session_id": str(uuid4())}
        with pytest.raises(DeliveryError) as refused:
            client.call("session.trace", {"value": stray}, nexus)
        assert refused.value.reason == "unavailable", "UNREACHABLE_SATELLITE_READ_AS_ABSENT"
        assert len(Machine.open(host.root).store(nexus).participants()) == 1


def test_unjoined_machine_refuses_unknown_destination(tmp_path, adoption):
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    stranger = Thread(str(uuid4()), "claude", str(uuid4()))
    with pytest.raises(DeliveryError) as refused:
        Service(machine).call("session.trace", {"value": stranger.as_dict()}, nexus)
    assert refused.value.reason == "unknown-destination", "UNJOINED_MACHINE_REASON_CHANGED"


def test_cold_codex_registers_only_at_the_reported_default_endpoint(tmp_path, adoption, fake_codex):
    import tempfile
    from pathlib import Path

    control, _, _ = adoption
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("adopt")["id"]
    fake_codex.loaded.clear()
    control(sessions=endpoint_page(fake_codex.endpoint))
    service = Service(machine, Native(machine))
    address = Thread(machine.machine_id, "codex", fake_codex.session_id).as_dict()
    with tempfile.TemporaryDirectory(prefix="f2y-", dir="/tmp") as short:
        with type(fake_codex)(Path(short) / "other.sock") as foreign:
            foreign.loaded.clear()
            route = {"cwd": str(tmp_path), "app_server_endpoint": foreign.endpoint}
            with pytest.raises(DeliveryError) as refused:
                service.call("register", {"address": address, "handle": "w", "route": route}, nexus)
    assert refused.value.reason == "management-unverified", (
        "COLD_THREAD_REGISTERED_AT_A_FOREIGN_ENDPOINT"
    )
    route = {"cwd": str(tmp_path), "app_server_endpoint": fake_codex.endpoint}
    registered = service.call(
        "register", {"address": address, "handle": "w", "route": route}, nexus
    )
    assert registered["handle"] == "w", "COLD_THREAD_NOT_REGISTERED_AT_DEFAULT_ENDPOINT"


def test_served_guidance_states_exact_address_adoption(tmp_path):
    from pathlib import Path

    import folded.mcp as mcp
    from folded.mcp import create_mcp

    text = create_mcp(Client(Machine.create(tmp_path / "machine"))).instructions
    guide = Path(mcp.__file__).with_name("guide.md").read_text()
    assert "with no registration step" in text and "without changing its native name" in text, (
        "ADOPTION_NOT_SERVED_IN_INSTRUCTIONS"
    )
    assert "disposition and current owner reconciled" not in guide and (
        "keeps its own native name" in guide
    ), "GUIDE_STILL_REQUIRES_RECONCILIATION_OR_HIDES_NAME_RULE"
