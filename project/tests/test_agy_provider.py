"""Harness-owned agy workers through the pinned Harness: creation behind the trust step,
exact receipts, delivery only on a native receipt, verified stop, and refusals for every
surface Harness has not qualified for agy.

Replies reproduce the producer's own shapes: Harness 67a7677 (agy runtime identical in the
successor eaa6530) native-current-v2 creation, deliver, reconcile and stop envelopes, and
harness_agy.py trust, whose apply keeps data.plan beside data.trust."""

import asyncio
import copy
import hashlib
import json
import threading
import time
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest

from folded.client import Client
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import Coordinator, DeliveryError, Thread
from folded.native import Native, NativeResult, NotStarted, TrustUncertain, trust_correlation
from folded.service import Service
from folded.vendor import HarnessFailure

AGY = {"model": "gemini-4-neon", "effort": "low"}
AGY_REQUESTED = {**AGY, "execution_mode": "auto"}
SESSION = "43497358-0e91-4868-a608-2cfacf4a4560"
OPERATIONS = [
    "create",
    "worker_trust",
    "worker_name",
    "observe",
    "deliver",
    "reconcile",
    "cancel",
    "stop",
    "trace",
    "activity",
    "sessions",
    "context_usage",
    "settings_read",
    "settings_update",
    "compact",
    "compact_status",
    "inventory",
    "release_check",
    "maintenance_plan",
    "quiescence",
]


def agy_home(tmp_path):
    return str(Path(tmp_path / "home" / ".gemini") / "antigravity-cli")


def sealed(body):
    """The producer's digest rule (sorted compact UTF-8 JSON without the digest)."""
    body = {k: v for k, v in body.items() if k != "plan_sha256"}
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return {**body, "plan_sha256": hashlib.sha256(encoded.encode("utf-8")).hexdigest()}


def agy_plan(cwd, config, before):
    return sealed(
        {
            "schema": "harness.agy-trust-plan.v1",
            "canonical_cwd": cwd,
            "directory_identity": {"device": 1, "inode": 2},
            "config_directory": {"path": config, "device": 3, "inode": 4},
            "file": str(Path(config) / "settings.json"),
            "key": ["trustedWorkspaces", cwd],
            "before": before,
            "after": True,
            "changed": not before,
        }
    )


def effect(cwd, applied):
    return {
        "cwd": cwd,
        "applied": applied,
        "unchanged": not applied,
        "before_observed": not applied,
        "after_observed": True,
        "receipt": "/receipts/agy-trust.json",
    }


def creation(where, **changes):
    """d938aa8 creation data, trimmed to the projection Folded reads."""
    body = {
        "state": "created",
        "session_id": SESSION,
        "name": "current-delta-fixture",
        "cwd": where,
        "receipt": "/receipts/created.json",
        "reconciled": False,
        "requested_settings": dict(AGY_REQUESTED),
        "native_settings": {
            "config_options": [],
            "observed_at": "2026-12-02T20:55:27.811401+00:00",
            "source": "native-config-options",
            "model": "gemini-4-neon",
            "effort": "low",
            "execution_mode": "auto",
            "scope": "current-observation",
            "generation": "gen-1",
            "creation": {
                "config_options": [],
                "observed_at": "2026-12-02T20:55:27.000000+00:00",
                "source": "native-config-options",
                "generation": "gen-1",
                "required_execution_mode": "auto",
                "execution_mode": "auto",
                "scope": "original-creation-before-input",
            },
        },
        "input": {"state": "possible", "correlation": "create-input-x"},
    }
    body.update(changes)
    return body


def reply(status="ok", dispatch="not_started", reason="ok", data=None, cleanup="not_needed"):
    return {
        "status": status,
        "dispatch": dispatch,
        "reason": reason,
        "cleanup": cleanup,
        "data": {} if data is None else data,
    }


class Host:
    def __init__(self, tmp_path, env, *, operations=None, features=("shared_revival",)):
        self.tmp_path, self.env = tmp_path, env
        self.machine = Machine.create(tmp_path / "machine")
        profile = json.loads((self.machine.root / "harness.json").read_text())
        profile["qualified_operations"]["agy"] = list(
            OPERATIONS if operations is None else operations
        )
        profile["qualified_features"]["agy"] = list(features)
        (self.machine.root / "harness.json").write_text(json.dumps(profile))
        self.native = Native(self.machine)
        self.cwd = str((tmp_path / "work").resolve())
        Path(self.cwd).mkdir(exist_ok=True)

    def replies(self, **by_operation):
        control = self.env.harness / "control.json"
        control.write_text(json.dumps({"by_operation": by_operation}))

    def requests(self):
        journal = self.env.harness / "requests.jsonl"
        if not journal.is_file():
            return []
        return [json.loads(line) for line in journal.read_text().splitlines()]

    def operations(self):
        return [
            (r["operation"] + (":dry" if r.get("dry_run") else ":apply"))
            if r["operation"] == "worker_trust"
            else r["operation"]
            for r in self.requests()
        ]

    def start(self, **extra):
        return self.native.start("agy", self.cwd, {}, "Wait for messages.", dict(AGY), **extra)

    def trusted(self):
        return {
            "worker_trust:dry": reply(
                data={"plan": agy_plan(self.cwd, agy_home(self.tmp_path), True)}
            )
        }


def outcome(call):
    """The refusal class and reason a call ended with, or ("ok", None)."""
    try:
        call()
    except (NotStarted, TrustUncertain, DeliveryError, HarnessFailure) as exc:
        return type(exc).__name__, exc.reason
    return "ok", None


@pytest.fixture
def host(tmp_path, isolated_environment):
    return Host(tmp_path, isolated_environment, features=("shared_revival", "trust_apply"))


def test_an_agy_worker_is_created_after_the_trust_step_with_exact_receipts(host):
    host.replies(
        **host.trusted(),
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    started = host.start(name="agyq-main-1")
    assert host.operations() == ["worker_trust:dry", "create"], "CREATE_NOT_AFTER_TRUST"
    create = host.requests()[-1]
    sent = {
        key: create[key]
        for key in ("cwd", "managed_directory", "model", "effort", "execution_mode", "name")
    }
    assert sent == {
        "cwd": host.cwd,
        "managed_directory": host.cwd,
        **AGY_REQUESTED,
        "name": "agyq-main-1",
    }, "CREATE_REQUEST_NOT_EXACT"
    assert create["correlation"] == started["launch_attempt_id"], "CREATE_NOT_FENCED"
    assert started["address"] == {
        "machine_id": host.machine.machine_id,
        "harness": "agy",
        "session_id": SESSION,
    }, "CREATED_ADDRESS"
    assert (started["title"], started["input"]) == ("harness-metadata", "uncertain"), "TITLE_INPUT"
    assert started["launch"]["effective_source"] == "agy-native-readback", (
        "EFFECTIVE_NOT_NATIVE_READBACK"
    )
    effective = started["launch"]["effective"]
    assert {k: effective[k] for k in ("model", "effort", "execution_mode")} == AGY_REQUESTED, (
        "EFFECTIVE_NOT_NATIVE_READBACK"
    )
    assert (effective.get("creation") or {}).get("required_execution_mode") == "auto", (
        "CREATION_READBACK_NOT_RETAINED"
    )
    assert started["trust"]["state"] == "trusted", "TRUST_NOT_REPORTED"
    assert host.machine.worker(started["address"])["state"] == "created", "WORKER_NOT_RECORDED"


def test_a_requested_setting_the_native_readback_contradicts_is_listed(host):
    native = {**creation(host.cwd)["native_settings"], "effort": "medium"}
    host.replies(
        **host.trusted(),
        create=reply(
            dispatch="possible", data={"creation": creation(host.cwd, native_settings=native)}
        ),
    )
    started = host.start()
    assert started["launch"]["mismatches"] == ["effort: requested 'low', effective 'medium'"], (
        "MISMATCH_HIDDEN"
    )


def test_without_agy_trust_apply_no_harness_call_happens_even_for_a_trusted_workspace(
    tmp_path, isolated_environment
):
    host = Host(tmp_path, isolated_environment)
    host.replies(**host.trusted())
    assert outcome(host.start) == ("NotStarted", "approval-needed"), "UNGATED_AGY_CREATE"
    assert host.requests() == [], "HARNESS_CALLED_WITHOUT_THE_GATE"


def untrusted(host, apply_data):
    plan = agy_plan(host.cwd, agy_home(host.tmp_path), False)
    host.replies(
        **{
            "worker_trust:dry": reply(data={"plan": plan}),
            "worker_trust:apply": reply(dispatch="possible", data=apply_data(plan)),
        },
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    return plan


def test_an_untrusted_workspace_is_trusted_once_with_the_producers_apply_shape(host):
    plan = untrusted(host, lambda plan: {"plan": plan, "trust": effect(host.cwd, True)})
    started = host.start()
    assert host.operations() == ["worker_trust:dry", "worker_trust:apply", "create"], "ORDER"
    apply = host.requests()[1]
    assert (apply["expected_plan_sha256"], apply["target"]) == (
        plan["plan_sha256"],
        {"vendor": "agy"},
    ), "APPLY_NOT_BOUND_TO_THE_PLAN"
    assert started["trust"]["state"] == "applied", "APPLIED_NOT_REPORTED"


def test_a_reserved_agy_apply_correlation_is_domain_separated_from_claude(host):
    untrusted(host, lambda plan: {"plan": plan, "trust": effect(host.cwd, True)})
    token = "8b1a9953-c461-4296-9b2a-3c1f2a4e9c11"
    host.start(reservation=token, nexus_id="nx")
    correlation = host.requests()[1]["correlation"]
    # Independent vector: shasum over b"folded.worker-trust.v1\0agy\0nx\0" + token.
    expected = hashlib.sha256(b"folded.worker-trust.v1\0agy\0nx\0" + token.encode()).hexdigest()
    assert (correlation == expected, correlation != trust_correlation("nx", token)) == (
        True,
        True,
    ), "AGY_CORRELATION_NOT_EXACT"


@pytest.mark.parametrize(
    "apply_data",
    [
        pytest.param(lambda host, plan: {"trust": effect(host.cwd, True)}, id="claude-shaped"),
        pytest.param(
            lambda host, plan: {
                "plan": sealed({**plan, "directory_identity": {"device": 9, "inode": 9}}),
                "trust": effect(host.cwd, True),
            },
            id="other-plan",
        ),
    ],
)
def test_an_apply_reply_not_in_the_producers_shape_launches_nothing(host, apply_data):
    untrusted(host, lambda plan: apply_data(host, plan))
    ended = outcome(host.start)
    assert (ended[0], "create" in host.operations()) == ("TrustUncertain", False), (
        "CREATED_AFTER_AN_UNVERIFIED_WRITE"
    )


@pytest.mark.parametrize(
    "dry",
    [
        pytest.param(
            lambda cwd, home: {
                "plan": sealed(
                    {**agy_plan(cwd, home, True), "schema": "harness.worker-trust-plan.v1"}
                )
            },
            id="claude-schema",
        ),
        pytest.param(
            lambda cwd, home: {"plan": agy_plan(cwd, "/elsewhere/antigravity-cli", True)},
            id="other-configuration",
        ),
    ],
)
def test_a_trust_plan_for_another_projection_or_configuration_launches_nothing(host, dry):
    host.replies(
        **{"worker_trust:dry": reply(data=dry(host.cwd, agy_home(host.tmp_path)))},
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    ended = outcome(host.start)
    assert (ended[0], "create" in host.operations()) == ("NotStarted", False), (
        "CREATED_ON_A_FOREIGN_PLAN"
    )


def test_agy_trust_unqualified_on_the_machine_refuses_before_creation(
    tmp_path, isolated_environment
):
    operations = [op for op in OPERATIONS if op != "worker_trust"]
    host = Host(tmp_path, isolated_environment, operations=operations, features=("trust_apply",))
    host.replies(create=reply(dispatch="possible", data={"creation": creation(host.cwd)}))
    assert (outcome(host.start), host.requests()) == (
        ("NotStarted", "component-unqualified"),
        [],
    ), "UNQUALIFIED_TRUST_NOT_REFUSED"


def test_a_scope_refusal_refuses_before_creation(host):
    host.replies(
        **{"worker_trust:dry": reply("unavailable", reason="trust-protected-scope")},
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    assert (outcome(host.start), "create" in host.operations()) == (
        ("NotStarted", "invalid-request"),
        False,
    ), "CREATED_IN_A_PROTECTED_SCOPE"


def test_a_possible_creation_without_identity_is_unconfirmed_and_never_repeated(host):
    host.replies(
        **host.trusted(),
        create=reply(
            "uncertain",
            dispatch="possible",
            reason="creation-receipt-incomplete",
            # The producer's exact repeated-correlation reply before its receipt exists.
            data={
                "creation": {
                    "state": "possible",
                    "session_id": None,
                    "receipt": "/receipts/created.json",
                    "reconciled": True,
                }
            },
        ),
    )
    ended = outcome(host.start)
    attempts = [a["state"] for a in host.native.launch_attempts()]
    assert (ended, host.operations().count("create"), attempts) == (
        ("DeliveryError", "unavailable"),
        1,
        ["unconfirmed"],
    ), "POSSIBLE_CREATION_NOT_UNCONFIRMED"


def test_a_failure_after_the_identity_keeps_the_created_worker(host):
    host.replies(
        **host.trusted(),
        create=reply(
            "uncertain",
            dispatch="possible",
            reason="agy-created-input-unverified",
            data={"creation": creation(host.cwd)},
        ),
    )
    started = host.start()
    assert (
        started.get("after_create_error"),
        host.machine.worker(started["address"])["state"],
    ) == ("agy-created-input-unverified", "created"), "IDENTITY_DROPPED"


def test_a_creation_refused_before_any_effect_is_not_started(host):
    host.replies(**host.trusted(), create=reply("unavailable", reason="agy-executable-unavailable"))
    ended = outcome(host.start)
    attempts = [a["state"] for a in host.native.launch_attempts()]
    assert (ended[0], attempts) == ("NotStarted", ["refused"]), "REFUSED_CREATION_NOT_REFUSED"


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"where": "/another"}, id="cwd"),
        pytest.param({"requested_settings": {"model": "x", "effort": "low"}}, id="settings"),
    ],
)
def test_a_creation_reply_for_another_request_is_never_accepted(host, changes):
    data = creation(changes.pop("where", host.cwd), **changes)
    host.replies(**host.trusted(), create=reply(dispatch="possible", data={"creation": data}))
    ended = outcome(host.start)
    assert (ended, host.machine.workers()) == (("DeliveryError", "unavailable"), []), (
        "FOREIGN_CREATION_ACCEPTED"
    )


def thread(host):
    return Thread(host.machine.machine_id, "agy", SESSION)


DELIVER = reply(
    dispatch="possible",
    reason="agy-native-input-unconfirmed",
    data={"native_input_confirmed": False},
)
RECEIPT = {
    "kind": "user-input",
    "session_id": SESSION,
    "native_item_id": None,
    "fingerprint": "bee42bac265f5ca7f2440ebce92aa493da4a20c21ae061de0e21079ef316b391",
    "source": "vendor-transcript",
}


@pytest.mark.parametrize(
    "proof", ["matching", "partial", "different", "legacy", "possible", "conflicting"]
)
@pytest.mark.parametrize("initial_reason", ["agy-startup-uncertain", "agy-native-deadline"])
def test_agy_startup_timeout_settles_only_with_exact_cleanup_proof(host, proof, initial_reason):
    worker = thread(host)
    route = {"cwd": host.cwd}
    nexus = host.machine.host("startup-timeout")["id"]
    store = host.machine.store(nexus)
    sender = Coordinator(str(uuid4()))
    store.register(sender, "sender")
    store.register(worker, "worker", route)
    message = store.prepare(sender, worker, "Synthetic held input")
    store.accept(message)
    attempt = store.reserve(worker)["attempt"]
    messages = store.begin_transmission(attempt)
    generation = "a" * 32
    initial_resume = {"attempted": True, "outcome": "uncertain"}
    if proof != "legacy":
        initial_resume["generation"] = generation
    reconciled_resume = {
        "generation": "b" * 32 if proof == "different" else generation,
        "outcome": "failed",
        "attempted": True,
    }
    host.replies(
        deliver=reply(
            status="uncertain",
            dispatch="possible" if proof == "possible" else "not_started",
            reason=initial_reason,
            data={"lifecycle": {"resume": initial_resume, "diagnostic": "private fixture"}},
        ),
        reconcile={
            **reply(
                status="ok",
                dispatch="confirmed" if proof == "conflicting" else "not_started",
                reason="agy-resume-cleanup-observed",
                cleanup="ok",
                data={"lifecycle": {"resume": reconciled_resume}},
            ),
            "partial": proof == "partial",
            "evidence": [RECEIPT] if proof == "conflicting" else [],
        },
    )
    initial = host.native.deliver(nexus, worker, route, attempt, messages)
    service = Service(host.machine, host.native)
    service._report(store, worker, attempt, messages, initial.as_dict())
    result = host.native.reconcile(nexus, worker, route, attempt)
    service._report(store, worker, attempt, messages, result.as_dict())
    copy = store.status(message.id)["deliveries"][0]
    assert copy["attempt"] == attempt
    assert copy["state"] == ("not_delivered" if proof == "matching" else "uncertain")
    assert copy["transmitting"] is (proof != "matching")
    assert copy["evidence"][0]["harness"]["reason"] == initial_reason
    assert host.operations() == ["deliver", "reconcile"]
    assert store.reserve(worker) is None
    if proof == "matching":
        saved = result.evidence["initial_result"]["evidence"]["harness"]
        assert saved["data"] == {"lifecycle": {"resume": initial_resume}}
        assert result.evidence["harness"]["data"] == {"lifecycle": {"resume": reconciled_resume}}
        assert host.machine.attempt(nexus, worker.as_dict(), attempt)["payload"] is None
        host.machine.purge_local(before="9999-01-01", max_bytes=1)
        with pytest.raises(DeliveryError, match="cannot change its input"):
            host.machine.prepare_attempt(nexus, worker.as_dict(), attempt, "different input")
        assert host.native.deliver(nexus, worker, route, attempt, messages) == result
        repeated = host.native.reconcile(nexus, worker, route, attempt)
        service._report(store, worker, attempt, messages, repeated.as_dict())
        assert store.status(message.id)["deliveries"][0] == copy
        assert host.operations() == ["deliver", "reconcile"]
    if proof == "conflicting":
        host.replies(
            reconcile=reply(
                reason="agy-resume-cleanup-observed",
                cleanup="ok",
                data={"lifecycle": {"resume": reconciled_resume}},
            )
        )
        restarted = Native(host.machine)
        repeated = restarted.reconcile(nexus, worker, route, attempt)
        service._report(store, worker, attempt, messages, repeated.as_dict())
        assert store.status(message.id)["deliveries"][0] == copy
        assert host.operations() == ["deliver", "reconcile"]


def test_agy_delivery_leaves_room_for_native_resume_with_the_same_lock_wait(host, monkeypatch):
    worker = thread(host)
    lock = Mock(wraps=host.native._lock(worker))
    monkeypatch.setattr(host.native, "_lock", lambda target: lock)
    host.replies(deliver=DELIVER)

    result = host.native.deliver(str(uuid4()), worker, {"cwd": host.cwd}, str(uuid4()), [])

    assert result.outcome == "uncertain"
    assert host.operations() == ["deliver"]
    assert host.requests()[0]["timeout_seconds"] == 370
    lock.acquire.assert_called_once()
    assert 0 < lock.acquire.call_args.kwargs["timeout"] <= 10


@pytest.mark.parametrize("late_status", [False, True])
def test_remote_agy_delivery_outlasts_resume_and_checks_the_exact_transmitted_copy(
    host, monkeypatch, late_status
):
    source = Machine.create(host.tmp_path / "source")
    source_url = "https://source.invalid"
    destination_url = "https://destination.invalid"
    nexus = source.host("delivery")["id"]
    source.bind_node(nexus, host.machine.machine_id, destination_url)
    host.machine.join(nexus, "delivery", source.machine_id, source_url)
    source_service = Service(source)
    destination_service = Service(host.machine, host.native)
    store = source.store(nexus)
    worker = thread(host)
    sender = Coordinator(str(uuid4()))
    store.register(sender, "sender")
    store.register(worker, "worker", {"cwd": host.cwd})
    message = store.prepare(sender, worker, "One synthetic delivery")
    store.accept(message)
    attempt = store.reserve(worker)["attempt"]
    messages = store.begin_transmission(attempt)
    host.replies(
        deliver={
            **reply(dispatch="confirmed", reason="native-input-observed"),
            "evidence": [RECEIPT],
        }
    )
    transport = []
    clock, delay = time.monotonic, [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: clock() + delay[0])

    def forward(url, operation, arguments, nexus_id, *, timeout):
        transport.append((operation, timeout))
        destination = destination_service if url == destination_url else source_service
        reply = destination.call(operation, arguments, nexus_id)
        if late_status and operation == "status":
            delay[0] = 5.1
        return reply

    monkeypatch.setattr("folded.service.rpc", forward)
    arguments = {"attempt": attempt, "messages": messages}
    if late_status:
        with pytest.raises(DeliveryError, match="custody reads exceeded"):
            source_service._node(nexus, worker, "native.deliver", arguments)
        assert host.operations() == []
    else:
        result = source_service._node(nexus, worker, "native.deliver", arguments)
        assert result["outcome"] == "delivered"
        assert host.operations() == ["deliver"]
        request = host.requests()[0]
        assert request["timeout_seconds"] == 370
        assert request["correlation"] == attempt
        assert request["target"] == {"vendor": "agy", "session_id": worker.session_id}
    assert transport[0] == ("native.deliver", 395)
    assert [operation for operation, _ in transport[1:]] == ["lookup", "status"]
    assert 0 < transport[2][1] <= transport[1][1] <= 5


@pytest.mark.parametrize("remote", [False, True], ids=["local", "remote"])
def test_held_agy_resume_keeps_mcp_and_unrelated_delivery_responsive(host, monkeypatch, remote):
    source = Machine.create(host.tmp_path / "source") if remote else host.machine
    source_url = "https://source.invalid"
    destination_url = "https://destination.invalid"
    source.configure_url(source_url)
    destination = Service(host.machine, host.native)
    service = Service(source) if remote else destination
    held = thread(host)
    other = Thread(host.machine.machine_id, "agy", str(uuid4()))
    sender = Coordinator(str(uuid4()))
    nexus, second_nexus = (source.host(name)["id"] for name in ("first", "second"))
    for selection in (nexus, second_nexus):
        if remote:
            source.bind_node(selection, host.machine.machine_id, destination_url)
            host.machine.join(selection, "delivery", source.machine_id, source_url)
        store = source.store(selection)
        store.register(sender, "sender")
        store.register(held, "held", {"cwd": host.cwd})
        store.register(other, "other", {"cwd": host.cwd})
    started, release = threading.Event(), threading.Event()
    sends = []

    def forward(url, operation, arguments, nexus_id, *, timeout=30):
        assert url in {source_url, destination_url}
        node = service if url == source_url else destination
        return node.call(operation, arguments, nexus_id)

    def send(target, route, payload, attempt, deadline):
        sends.append(target)
        if target == held:
            started.set()
            assert release.wait(5), "test must release its held synthetic delivery"
            return NativeResult("uncertain", "synthetic possible input")
        return NativeResult("delivered", "synthetic native receipt")

    monkeypatch.setattr("folded.client.rpc", forward)
    monkeypatch.setattr("folded.service.rpc", forward)
    monkeypatch.setattr(host.native, "probe", lambda *_: NativeResult("ready", "synthetic"))
    monkeypatch.setattr(host.native.vendor, "prompt_limit", lambda _: 65536)
    monkeypatch.setattr(host.native, "_send_harness", send)
    mcp = create_mcp(Client(source))

    async def submit(selection, target):
        envelope = source.store(selection).prepare(sender, target, "Synthetic delivery")
        reply = await asyncio.wait_for(
            mcp.call_tool(
                "submit_message", {"nexus_id": selection, "envelope": envelope.as_dict()}
            ),
            timeout=2,
        )
        assert not reply.is_error, reply.structured_content
        assert reply.structured_content["deliveries"][0]["state"] == "pending"
        return envelope.id

    async def status(selection, message_id):
        reply = await asyncio.wait_for(
            mcp.call_tool("delivery_status", {"nexus_id": selection, "message_id": message_id}),
            timeout=2,
        )
        assert not reply.is_error, reply.structured_content
        return reply.structured_content["deliveries"][0]

    async def check():
        original = await submit(nexus, held)
        tick = asyncio.create_task(asyncio.to_thread(service.tick))
        try:
            assert await asyncio.to_thread(started.wait, 2), (
                "delivery did not reach its native lane"
            )
            await asyncio.wait_for(asyncio.shield(tick), timeout=2)
            assert (await status(nexus, original))["state"] == "in_flight"
            competing = await submit(second_nexus, held)
            independent = await submit(nexus, other)
            # An unrelated aborted reservation must be recoverable while the live lane stays owned.
            assert source.store(nexus).reserve(other) is not None
            await asyncio.wait_for(asyncio.to_thread(service.recover), timeout=2)
            assert (await status(nexus, original))["state"] == "in_flight"
            assert (await status(nexus, independent))["state"] == "pending"
            await asyncio.wait_for(asyncio.to_thread(service.tick), timeout=2)
            for _ in range(30):
                if (await status(nexus, independent))["state"] == "delivered":
                    break
                await asyncio.sleep(0.01)
            else:
                pytest.fail("another AGY session could not deliver while the first was held")
            copy = await status(second_nexus, competing)
            assert (copy["state"], copy["attempt"]) == ("pending", None)
            assert (await status(nexus, original))["state"] == "in_flight"
            assert sends == [held, other]
        finally:
            release.set()
            await tick
            await asyncio.to_thread(service.drain_deliveries)
        assert (await status(nexus, original))["state"] == "uncertain"

    asyncio.run(check())


def test_a_delivery_is_uncertain_until_reconcile_finds_the_native_receipt(host):
    host.replies(deliver=DELIVER)
    sent = host.native._send_harness(thread(host), {}, "hello", "attempt-1", 1e12)
    assert sent.outcome == "uncertain", "DELIVERED_WITHOUT_A_RECEIPT"
    confirmed = {
        **reply(dispatch="confirmed", reason="native-input-observed"),
        "evidence": [RECEIPT],
    }
    host.replies(reconcile=confirmed)
    target = host.native.vendor.target(thread(host), {})
    response = host.native.vendor.call(
        "reconcile", target, "attempt-1", deadline=1e12, prompt="hello"
    )
    result = host.native._transport_result(response, reconciliation=True)
    assert result.outcome == "delivered", "RECEIPT_NOT_DELIVERED"


def test_agy_delivery_needs_the_shared_revival_feature(tmp_path, isolated_environment):
    host = Host(tmp_path, isolated_environment, features=())
    sent = host.native._send_harness(thread(host), {}, "hello", "attempt-1", 1e12)
    assert (sent.outcome, sent.detail, host.requests()) == (
        "pending",
        "harness-feature-unqualified:shared_revival",
        [],
    ), "DELIVERED_WITHOUT_REVIVAL_QUALIFICATION"


def record(host):
    host.machine.record_worker(thread(host).as_dict(), {"cwd": host.cwd}, None, None, "created")


@pytest.mark.parametrize("cleanup", ["ok", "not_needed"])
def test_a_verified_stop_records_stopped(host, cleanup):
    record(host)
    host.replies(stop=reply(cleanup=cleanup))
    ended = outcome(lambda: host.native.stop(thread(host)))
    assert (ended, host.machine.worker(thread(host).as_dict())["state"]) == (
        ("ok", None),
        "stopped",
    ), "VERIFIED_STOP_NOT_RECORDED"


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(reply(cleanup="failed"), id="cleanup-failed"),
        pytest.param(
            reply("unavailable", reason="agy-cleanup-unverified", cleanup="failed"),
            id="unverified",
        ),
        pytest.param(reply(cleanup="completed"), id="foreign-cleanup"),
    ],
)
def test_an_unverified_stop_never_records_stopped(host, answer):
    record(host)
    host.replies(stop=answer)
    ended = outcome(lambda: host.native.stop(thread(host)))
    assert (ended, host.machine.worker(thread(host).as_dict())["state"]) == (
        ("DeliveryError", "unavailable"),
        "created",
    ), "STOP_CLAIMED"


def test_unqualified_agy_surfaces_refuse_before_harness(host):
    rename = getattr(host.native.rename_qualified("agy"), "reason", "qualified")
    snapshot = host.native.diagnostic("snapshot", thread(host), {}, deadline=1e12)["reason"]
    attach = host.native.diagnostic("snapshot", thread(host), {}, deadline=1e12, allow_attach=True)[
        "reason"
    ]
    refused = "harness-capability-unqualified"
    assert (rename, snapshot, attach, host.requests()) == (refused, refused, refused, []), (
        "UNQUALIFIED_SURFACE_REACHED_HARNESS"
    )


def test_an_agy_update_options_accept_cli_and_refuse_daemon():
    fields = frozenset({"harness", "dry_run", "components"})
    parsed = Service._update_options({"harness": "agy", "dry_run": True}, fields)
    assert parsed["harness"] == "agy" and parsed["dry_run"] is True
    ended = outcome(
        lambda: Service._update_options(
            {"harness": "agy", "dry_run": True, "components": ["daemon"]}, fields
        )
    )
    assert ended == ("DeliveryError", "component-unqualified"), "AGY_DAEMON_UPDATE_ACCEPTED"


def test_agy_settings_and_compact_may_mutate_and_reads_do_not():
    from folded.vendor import control_may_mutate

    observed = [
        control_may_mutate("agy", op)
        for op in ("settings_update", "compact", "settings_read", "context_usage")
    ]
    assert observed == [True, True, False, False], "AGY_MUTATION_CLASS"


def test_an_exact_agy_address_resolves_through_observe(host):
    host.replies(observe=reply(data={"exists": True, "cwd": host.cwd}))
    found = host.native.resolve(thread(host))
    host.replies(observe=reply("unavailable", reason="unknown-session", data={"exists": False}))
    absent = outcome(lambda: host.native.resolve(thread(host)))
    assert (found, absent) == (
        {"route": {"cwd": host.cwd}},
        ("DeliveryError", "unknown-destination"),
    ), "AGY_ADDRESS_NOT_RESOLVED"


INVENTORY = {
    "providers": [{"vendor": "claude"}, {"vendor": "codex"}],
    "sessions": [],
    "complete": True,
    "coverage_gaps": [],
}


def evidence(host, operation, gates, fields):
    try:
        return host.native.vendor.evidence(operation, gates, fields, timeout=5, end=1e12)["status"]
    except HarnessFailure as exc:
        return exc.reason


def test_an_omitted_provider_reply_must_answer_for_claude_and_codex_only(host):
    gates = {("claude", "inventory"), ("codex", "inventory")}
    profile = json.loads((host.machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].append("inventory")
    (host.machine.root / "harness.json").write_text(json.dumps(profile))
    host.replies(inventory=reply(data=INVENTORY))
    old = evidence(host, "inventory", gates, {})
    widened = {**INVENTORY, "providers": [*INVENTORY["providers"], {"vendor": "agy"}]}
    host.replies(inventory=reply(data=widened))
    new = evidence(host, "inventory", gates, {})
    assert (old, new) == ("ok", "harness-provider-scope-unqualified"), "WIDENED_DEFAULT_REPORTED"


def test_an_explicit_agy_evidence_selection_is_reported(host):
    rows = {"components": [{"vendor": "agy", "component": "cli"}]}
    host.replies(release_check=reply("unavailable", reason="release-source-unqualified", data=rows))
    status = evidence(
        host, "release_check", {("agy", "release_check")}, {"target": {"vendor": "agy"}}
    )
    try:
        accepted = Service._evidence_options({"harness": "agy"}, frozenset({"harness"}))["harness"]
    except DeliveryError as exc:
        accepted = exc.reason
    assert (status, accepted) == ("unavailable", "agy"), "EXPLICIT_AGY_REFUSED"


def test_a_registered_agy_worker_registers_under_its_cwd_route(host):
    named = {"name": "work-agy-one", "source": "generated", "prefix": "work"}
    host.replies(
        **host.trusted(),
        worker_name=reply(data={**named, "canonical_cwd": host.cwd}),
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    service = Service(host.machine, host.native)
    nexus = service.call("nexus.create", {"name": "agy"})["nexus_id"]
    started = service.call("worker.start", {"harness": "agy", "cwd": host.cwd, **AGY}, nexus)
    assert (
        started["registration"]["state"],
        started["route"],
        host.requests()[-1]["name"],
    ) == ("registered", {"cwd": host.cwd}, "work-agy-one"), "AGY_WORKER_NOT_REGISTERED"


@pytest.mark.parametrize(
    "creation_data",
    [
        pytest.param(lambda cwd: {**creation(cwd), "extra": True}, id="extra-field"),
        pytest.param(lambda cwd: {"state": "possible", "session_id": SESSION}, id="bare-identity"),
        pytest.param(lambda cwd: creation("/another"), id="foreign-cwd"),
        pytest.param(
            lambda cwd: creation(cwd, requested_settings={"model": "x", "effort": "low"}),
            id="foreign-settings",
        ),
    ],
)
def test_an_identity_on_a_failed_creation_needs_the_complete_matching_projection(
    host, creation_data
):
    host.replies(
        **host.trusted(),
        create=reply(
            "uncertain",
            dispatch="possible",
            reason="agy-created-input-unverified",
            data={"creation": creation_data(host.cwd)},
        ),
    )
    ended = outcome(host.start)
    assert (ended, host.machine.workers()) == (("DeliveryError", "unavailable"), []), (
        "UNBOUND_IDENTITY_RECORDED"
    )


def scoped(host, *handles):
    profile = json.loads((host.machine.root / "harness.json").read_text())
    profile["qualified_operations"]["claude"].append("quiescence")
    (host.machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = host.machine.host("scope")["id"]
    store = host.machine.store(nexus)
    store.register(thread(host), "agy-worker", {"cwd": host.cwd})
    claude = Thread(host.machine.machine_id, "claude", "7f0c3c5e-4d67-4e7a-9a8a-1d2b3c4d5e6f")
    store.register(claude, "claude-worker", {"cwd": host.cwd})
    (host.env.harness / "control.json").write_text(
        json.dumps({"response": {}, "scope_states": ["idle"]})
    )
    return Service(host.machine), nexus


@pytest.mark.parametrize(
    "scope",
    [
        pytest.param({"participants": ["agy-worker"]}, id="agy-only"),
        pytest.param({"participants": ["agy-worker", "claude-worker"]}, id="mixed"),
        pytest.param({"registered": True}, id="registered"),
    ],
)
def test_an_agy_member_is_observed_in_a_quiescence_scope(host, scope):
    service, nexus = scoped(host)
    try:
        status = service.call("session.quiescence", scope, nexus)["status"]
        vendors = sorted(t["vendor"] for t in host.requests()[-1]["scope"]["targets"])
    except DeliveryError as exc:
        status, vendors = exc.reason, None
    expected = ["agy"] if scope.get("participants") == ["agy-worker"] else ["agy", "claude"]
    assert (status, vendors) == ("ok", expected), "AGY_MEMBER_REFUSED_IN_SCOPE"


def slow_trust(host, monkeypatch, seconds):
    """A trust step that takes `seconds` on the launch clock, with nothing else changed."""
    real, shift = time.monotonic, [0.0]
    monkeypatch.setattr(time, "monotonic", lambda: real() + shift[0])
    trust = host.native._trust

    def delayed(*args, **kwargs):
        result = trust(*args, **kwargs)
        shift[0] += seconds
        return result

    monkeypatch.setattr(host.native, "_trust", delayed)


def test_a_slow_trust_step_shortens_creation_instead_of_refusing_it(host, monkeypatch):
    host.replies(
        **host.trusted(),
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    slow_trust(host, monkeypatch, 15.0)
    started = outcome(host.start)
    sent = [r for r in host.requests() if r["operation"] == "create"]
    assert (started, len(sent)) == (("ok", None), 1), "SLOW_TRUST_CREATION_REFUSED"


def test_too_little_time_after_trust_refuses_before_the_launch_fence(host, monkeypatch):
    host.replies(
        **host.trusted(),
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    slow_trust(host, monkeypatch, 32.0)
    ended = outcome(host.start)
    assert ended == ("NotStarted", "unavailable"), "LATE_CREATION_NOT_REFUSED"
    assert host.native.launch_attempts() == [], "LATE_CREATION_FENCED"


def test_agy_call_refuses_when_harness_agy_hash_is_missing_or_mismatched(host):
    profile_path = host.machine.root / "harness.json"
    original = json.loads(profile_path.read_text())
    for module in ("harness_agy.py", "harness_agy_acp.py", "harness_agy_store.py"):
        profile = json.loads(json.dumps(original))
        del profile["sha256"][module]
        profile_path.write_text(json.dumps(profile))
        missing = outcome(
            lambda: host.native.vendor.call(
                "observe", {"vendor": "agy", "session_id": SESSION}, "c1", deadline=1e12
            )
        )
        assert missing == ("HarnessFailure", "harness-profile-unavailable"), (
            "MISSING_AGY_HASH_ALLOWED"
        )
        assert host.requests() == [], "HARNESS_CALLED_WITHOUT_AGY_HASH"
        profile["sha256"][module] = "0" * 64
        profile_path.write_text(json.dumps(profile))
        wrong = outcome(
            lambda: host.native.vendor.call(
                "observe", {"vendor": "agy", "session_id": SESSION}, "c2", deadline=1e12
            )
        )
        assert wrong == ("HarnessFailure", "harness-profile-unavailable"), (
            "MISMATCHED_AGY_HASH_ALLOWED"
        )
        assert host.requests() == [], "HARNESS_CALLED_WITH_BAD_AGY_HASH"


def test_agy_creation_preserves_original_creation_readback_and_flags_mode_mismatch(host):
    native = {**creation(host.cwd)["native_settings"], "execution_mode": "default"}
    host.replies(
        **host.trusted(),
        create=reply(
            dispatch="possible", data={"creation": creation(host.cwd, native_settings=native)}
        ),
    )
    started = host.start()
    assert started["launch"]["mismatches"] == [
        "execution_mode: requested 'auto', effective 'default'"
    ], "MODE_MISMATCH_HIDDEN"
    assert (
        started["launch"]["effective"]["creation"]["scope"] == "original-creation-before-input"
    ), "CREATION_ORIGIN_DROPPED"


def test_agy_settings_update_accepts_execution_mode_auto_and_refuses_other_values_or_vendors(host):
    nexus = host.machine.host("settings")["id"]
    store = host.machine.store(nexus)
    store.register(thread(host), "agy-w", {"cwd": host.cwd})
    claude = Thread(host.machine.machine_id, "claude", "7f0c3c5e-4d67-4e7a-9a8a-1d2b3c4d5e6f")
    store.register(claude, "claude-w", {"cwd": host.cwd})
    service = Service(host.machine, host.native)
    host.replies(
        settings_update=reply(
            dispatch="possible",
            data={
                "settings": {"model": "gemini-4-neon", "effort": "low", "execution_mode": "auto"}
            },
        )
    )
    updated = service.call(
        "session.control",
        {"value": "agy-w", "operation": "settings_update", "execution_mode": "auto"},
        nexus,
    )
    assert updated["status"] == "ok", "AGY_EXECUTION_MODE_UPDATE_FAILED"
    assert host.requests()[-1]["execution_mode"] == "auto", "EXECUTION_MODE_NOT_SENT"
    bad_value = outcome(
        lambda: service.call(
            "session.control",
            {"value": "agy-w", "operation": "settings_update", "execution_mode": "default"},
            nexus,
        )
    )
    bad_vendor = outcome(
        lambda: service.call(
            "session.control",
            {"value": "claude-w", "operation": "settings_update", "execution_mode": "auto"},
            nexus,
        )
    )
    assert (bad_value, bad_vendor) == (
        ("DeliveryError", "invalid-request"),
        ("DeliveryError", "invalid-request"),
    ), "INVALID_EXECUTION_MODE_ACCEPTED"
    assert len(host.requests()) == 1, "REFUSED_EXECUTION_MODE_REACHED_HARNESS"


def test_agy_cancel_reaches_harness_and_refuses_other_providers_or_uncertain_failure(host):
    nexus = host.machine.host("cancel")["id"]
    store = host.machine.store(nexus)
    store.register(thread(host), "agy-c", {"cwd": host.cwd})
    claude = Thread(host.machine.machine_id, "claude", "7f0c3c5e-4d67-4e7a-9a8a-1d2b3c4d5e6f")
    store.register(claude, "claude-c", {"cwd": host.cwd})
    service = Service(host.machine, host.native)
    host.replies(cancel=reply(data={"activity": "idle", "observed_at": "2026-12-02T00:00:00Z"}))
    ok = service.call("session.cancel", {"value": "agy-c"}, nexus)
    assert (ok["status"], ok["operation"], host.requests()[-1]["operation"]) == (
        "ok",
        "cancel",
        "cancel",
    ), "AGY_CANCEL_FAILED"
    host.replies(cancel=reply("unavailable", reason="agy-frontend-unavailable"))
    closed = service.call("session.cancel", {"value": "agy-c"}, nexus)
    assert (closed["status"], closed["reason"]) == (
        "unavailable",
        "agy-frontend-unavailable",
    ), "CLOSED_CANCEL_NOT_UNAVAILABLE"
    (host.env.harness / "control.json").write_text(json.dumps({"invalid": True}))
    lost = service.call("session.cancel", {"value": "agy-c"}, nexus)
    assert (lost["status"], lost["dispatch"]) == ("uncertain", "possible"), (
        "LOST_CANCEL_NOT_UNCERTAIN"
    )
    refused_claude = outcome(lambda: service.call("session.cancel", {"value": "claude-c"}, nexus))
    assert refused_claude == ("DeliveryError", "invalid-request"), "NON_AGY_CANCEL_ACCEPTED"


def test_agy_activity_and_session_list_surface_read_only_permissions_and_scrub_secrets(host):
    nexus = host.machine.host("perms")["id"]
    store = host.machine.store(nexus)
    store.register(thread(host), "agy-p", {"cwd": host.cwd})
    service = Service(host.machine, host.native)
    perms = {
        "schema": "harness.agy-permissions.v1",
        "session_id": SESSION,
        "generation": "gen-1",
        "state": "observed",
        "observed_count": 1,
        "omitted_count": 0,
        "requests": [
            {
                "request_id": "req-1",
                "request_sha256": "a" * 64,
                "observed_at": "2026-12-02T00:00:00Z",
                "action": {"command": "Authorization: Bearer super-secret-tok"},
                "action_complete": True,
            }
        ],
        "observed_at": "2026-12-02T00:00:00Z",
        "resolution": "unavailable",
        "reason": "authenticated-human-route-unavailable",
    }
    obs_data = {
        "exists": True,
        "state": "running",
        "activity": {"state": "awaiting_approval"},
        "permissions": perms,
    }
    host.replies(activity=reply(data=obs_data), observe=reply(data=obs_data))
    act = service.call("session.activity", {"value": "agy-p"}, nexus)
    assert act["data"]["activity"]["state"] == "awaiting_approval", "AWAITING_APPROVAL_LOST"
    assert act["data"]["permissions"]["resolution"] == "unavailable", "PERMISSIONS_NOT_READ_ONLY"
    assert "super-secret-tok" not in json.dumps(act), "PERMISSIONS_SECRET_UNSCRUBBED"
    listed = service.call("session.list", {}, nexus)
    row = listed["sessions"][0]
    assert (row["native"].get("permissions") or {}).get("schema") == (
        "harness.agy-permissions.v1"
    ), "SESSION_LIST_DROPPED_PERMISSIONS"
    assert row["native"]["permissions"]["resolution"] == "unavailable", (
        "SESSION_LIST_PERMISSIONS_NOT_READ_ONLY"
    )
    assert "super-secret-tok" not in json.dumps(listed), "SESSION_LIST_PERMISSIONS_UNSCRUBBED"
    unavailable_perms = {
        "schema": "harness.agy-permissions.v1",
        "state": "unavailable",
        "observed_count": None,
        "omitted_count": None,
        "requests": [],
        "resolution": "unavailable",
        "reason": "agy-frontend-unavailable",
    }
    host.replies(
        activity=reply(data={"activity": {"state": "unknown"}, "permissions": unavailable_perms})
    )
    closed = service.call("session.activity", {"value": "agy-p"}, nexus)
    assert closed["data"]["permissions"]["state"] == "unavailable", (
        "CLOSED_PERMISSIONS_NOT_UNAVAILABLE"
    )


def test_agy_reconcile_confirms_agy_user_request_v1_receipt_with_null_native_item_id(host):
    receipt_v1 = {
        **RECEIPT,
        "submitted_content_sha256": hashlib.sha256(b"hello").hexdigest(),
        "native_text_sha256": hashlib.sha256(b"<USER_REQUEST>\nhello\n</USER_REQUEST>").hexdigest(),
        "payload_transform": "agy-user-request-v1",
        "observed_at": "2026-12-02T00:00:00Z",
    }
    host.replies(
        reconcile={
            **reply(dispatch="confirmed", reason="native-input-observed"),
            "evidence": [receipt_v1],
        }
    )
    target = host.native.vendor.target(thread(host), {})
    response = host.native.vendor.call(
        "reconcile", target, "attempt-v1", deadline=1e12, prompt="hello"
    )
    result = host.native._transport_result(response, reconciliation=True)
    assert (
        result.outcome,
        result.evidence.get("payload_transform"),
        result.evidence.get("native_item_id"),
    ) == ("delivered", "agy-user-request-v1", None), "AGY_USER_REQUEST_V1_NOT_CONFIRMED"


def test_agy_sessions_discovery_returns_keyset_page_with_folded_annotations(host):
    profile_path = host.machine.root / "harness.json"
    profile = json.loads(profile_path.read_text())
    profile["qualified_features"]["agy"].append("keyset_sessions")
    profile_path.write_text(json.dumps(profile))
    nexus = host.machine.host("disc")["id"]
    service = Service(host.machine, host.native)
    page = {
        "sessions": [
            {
                "session_id": SESSION,
                "name": "agy-external",
                "cwd": host.cwd,
                "state": "saved",
                "updated_at": "2026-12-02T00:00:00Z",
                "created_at": None,
                "managed": False,
            }
        ],
        "next_cursor": None,
        "complete": True,
        "total_candidates": 1,
        "total_matched": 1,
        "skipped": {
            "not_session": 0,
            "duplicate": 0,
            "identity_mismatch": 0,
            "unverified": 0,
            "unreadable": 0,
            "decompressor_unavailable": 0,
            "decompression_failed": 0,
        },
        "unsupported_fields": [],
    }
    host.replies(sessions=reply(data=page))
    found = service.call("session.discover", {"harness": "agy", "all": True}, nexus)
    row = found["data"]["sessions"][0]
    assert (found["status"], row["managed"], row["folded"]["registered"]) == (
        "ok",
        False,
        False,
    ), "AGY_DISCOVERY_NOT_ANNOTATED"


def test_core_sibling_module_hash_is_required_before_calling_harness(host):
    profile_path = host.machine.root / "harness.json"
    original = json.loads(profile_path.read_text())
    core_modules = (
        "harness_core.py",
        "harness_worker.py",
        "harness_storage.py",
        "harness_providers.py",
        "harness_controls.py",
        "harness_maintenance.py",
    )
    for module in core_modules:
        profile = json.loads(json.dumps(original))
        del profile["sha256"][module]
        profile_path.write_text(json.dumps(profile))
        refused = outcome(
            lambda: host.native.vendor.call(
                "observe", {"vendor": "claude", "session_id": SESSION}, "c-core", deadline=1e12
            )
        )
        assert refused == ("HarnessFailure", "harness-profile-unavailable"), (
            "MISSING_CORE_MODULE_HASH_ALLOWED"
        )
    assert host.requests() == [], "HARNESS_CALLED_WITHOUT_CORE_MODULE_HASH"


def test_observe_and_snapshot_requests_omit_limit_while_trace_sends_it(host):
    nexus = host.machine.host("fields")["id"]
    store = host.machine.store(nexus)
    claude = Thread(host.machine.machine_id, "claude", "7f0c3c5e-4d67-4e7a-9a8a-1d2b3c4d5e6f")
    store.register(claude, "claude-worker", {"cwd": host.cwd})
    service = Service(host.machine, host.native)
    host.replies(
        observe=reply(data={"exists": True, "state": "idle", "managed": True}),
        snapshot=reply(data={"text": "ok", "source": "synthetic"}),
        trace=reply(data={"records": []}),
    )
    service.call("session.list", {"limit": 5}, nexus)
    service.call("session.snapshot", {"value": "claude-worker"}, nexus)
    service.call("session.trace", {"value": "claude-worker", "limit": 5}, nexus)
    by_op = {req["operation"]: req for req in host.requests()}
    assert (
        "limit" in by_op["observe"],
        "limit" in by_op["snapshot"],
        by_op["trace"].get("limit"),
    ) == (False, False, 5), "FORBIDDEN_LIMIT_SENT_TO_HARNESS"


def test_malformed_route_refuses_before_trust_and_short_stop_deadline_refuses_before_harness(host):
    host.replies(
        **host.trusted(),
        create=reply(dispatch="possible", data={"creation": creation(host.cwd)}),
    )
    bad = outcome(
        lambda: host.native.start(
            "agy", host.cwd, {"extra": True}, "Wait.", dict(AGY), name="work-bad-route"
        )
    )
    assert (bad, host.requests()) == (("NotStarted", "invalid-request"), []), (
        "MALFORMED_ROUTE_MUTATED_TRUST_OR_STRANDED_RESERVATION"
    )
    record(host)
    short = outcome(
        lambda: host.native._stop_agy(
            host.machine.worker(thread(host).as_dict()), thread(host), time.monotonic() + 0.5
        )
    )
    assert (short, host.requests()) == (("DeliveryError", "unavailable"), []), (
        "NEGATIVE_STOP_TIMEOUT_REACHED_HARNESS"
    )


def test_client_session_cancel_uses_outlasting_timeout_and_returns_lost_reply_contract(
    host, monkeypatch
):
    from folded import client as client_mod
    from folded import contracts
    from folded.client import Client, RpcUnavailable

    nexus = host.machine.host("cancel-client")["id"]
    timeouts = []

    def fake_rpc(url, operation, arguments=None, nexus_id=None, *, timeout=30):
        timeouts.append((operation, timeout))
        if operation == "session.cancel":
            raise RpcUnavailable("reply lost", may_have_sent=True)
        return {"status": "ok", "data": {"sessions": []}}

    monkeypatch.setattr(client_mod, "rpc", fake_rpc)
    cli = Client(host.machine)
    cancelled = cli.call("session.cancel", {"value": "agy-worker", "timeout_seconds": 25}, nexus)
    cli.call("session.discover", {"harness": "agy", "all": True, "timeout_seconds": 25}, nexus)
    assert timeouts[0][1] >= 60 and timeouts[1][1] >= 35, "CANCEL_OR_DISCOVER_CLIENT_TIMEOUT_SHORT"
    assert (
        cancelled.get("status"),
        cancelled.get("dispatch"),
        cancelled.get("reason"),
        cancelled.get("operation"),
    ) == ("uncertain", "possible", "cancel-reply-lost", "cancel"), "CANCEL_LOST_REPLY_NOT_CONTRACT"
    contracts.SessionCancel.model_validate(cancelled)


def test_agy_fenric_availability_gating_push_notification_and_update_revival(host):
    from folded.model import UPDATABLE_HARNESSES, Coordinator
    from folded.vendor import REVIVAL_OPERATIONS

    assert "agy" in UPDATABLE_HARNESSES
    assert "compact" in REVIVAL_OPERATIONS["agy"]

    nexus = host.machine.host("fenric-push")["id"]
    store = host.machine.store(nexus)
    coord = Coordinator("33333333-3333-4333-8333-333333333333")
    store.register(coord, "chief")
    worker = thread(host)
    store.register(worker, "agy-w", {"cwd": host.cwd})
    service = Service(host.machine, host.native)

    perms_with_fenric = {
        "schema": "harness.agy-permissions.v1",
        "session_id": SESSION,
        "generation": "gen-1",
        "state": "observed",
        "observed_count": 1,
        "omitted_count": 0,
        "requests": [
            {
                "request_id": 7,
                "request_sha256": "a" * 64,
                "action_complete": True,
                "auto_review": {"decision": "escalate", "reason": "outside-workspace"},
                "availability": {
                    "schema": "fenric.availability.v1",
                    "interaction_id": "int-123",
                    "url": "https://fenric.tail.ts.net/d/abc123",
                    "expires_at_ms": 1999999999000,
                    "host_label": "MAIN",
                },
            }
        ],
        "resolution": "external-operator-channel",
        "reason": "fenric-remote-available",
        "observed_at": "2026-12-31T00:00:00Z",
    }
    host.replies(
        activity=reply(
            data={
                "exists": True,
                "session_id": SESSION,
                "activity": {"state": "awaiting_approval"},
                "permissions": perms_with_fenric,
            }
        )
    )
    # Without fenric_availability qualified, availability URL is stripped and resolution degrades.
    stripped = service.call("session.activity", {"value": "agy-w"}, nexus)
    assert stripped["data"]["permissions"]["resolution"] == "unavailable"
    assert stripped["data"]["permissions"]["reason"] == "fenric-availability-unqualified"
    assert "availability" not in stripped["data"]["permissions"]["requests"][0]
    assert store.inbox(coord) == []

    # With fenric_availability qualified, URL is preserved and pushed once to coordinator inbox.
    profile_path = host.machine.root / "harness.json"
    profile = json.loads(profile_path.read_text())
    profile["qualified_features"]["agy"].append("fenric_availability")
    profile_path.write_text(json.dumps(profile))
    observed = service.call("session.activity", {"value": "agy-w"}, nexus)
    assert observed["data"]["permissions"]["resolution"] == "external-operator-channel"
    assert (
        observed["data"]["permissions"]["requests"][0]["availability"]["url"]
        == "https://fenric.tail.ts.net/d/abc123"
    )
    inbox = store.inbox(coord)
    assert len(inbox) == 1
    assert inbox[0]["envelope"]["topic"] == "approvals/fenric"
    assert "https://fenric.tail.ts.net/d/abc123" in inbox[0]["envelope"]["body"]

    # Repeated observation of the same interaction_id does not duplicate the push.
    service.call("session.activity", {"value": "agy-w"}, nexus)
    assert len(store.inbox(coord)) == 1

    # Proactive tick() pushes a newly observed interaction_id to the coordinator inbox.
    perms_second = copy.deepcopy(perms_with_fenric)
    perms_second["requests"][0]["availability"]["interaction_id"] = "int-456"
    perms_second["requests"][0]["availability"]["url"] = "https://fenric.tail.ts.net/d/def456"
    host.replies(
        observe=reply(
            data={
                "exists": True,
                "session_id": SESSION,
                "activity": {"state": "awaiting_approval"},
                "permissions": perms_second,
            }
        )
    )
    service.tick()
    inbox2 = store.inbox(coord)
    assert len(inbox2) == 2
    assert "https://fenric.tail.ts.net/d/def456" in inbox2[1]["envelope"]["body"]

    # Once idle, tick() unwatches the worker so idle historical workers incur zero probes.
    service._approval_probe_next.clear()
    host.replies(
        observe=reply(
            data={
                "exists": True,
                "session_id": SESSION,
                "activity": {"state": "idle"},
            }
        )
    )
    service.tick()
    assert (nexus, SESSION) not in service._active_agy_approvals
