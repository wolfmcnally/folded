"""A new Claude worker's exact workspace is trusted once through Harness before it launches,
or the start refuses before any effect, or an uncertain write launches nothing."""

import hashlib
import json
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

from folded.machine import Machine
from folded.model import DeliveryError
from folded.native import Native, NotStarted, TrustUncertain, trust_correlation
from folded.service import Service
from folded.vendor import HarnessFailure, trust_plan_digest

# Independent vectors: the digest from the producer's own derivation (Harness
# project/harness_api.py, worker trust plan), the correlation from shasum over the bytes
# "folded.worker-trust.v1\0nexus-a\0token-b".
PRODUCER_PLAN = {
    "schema": "harness.worker-trust-plan.v1",
    "canonical_cwd": "/work/caf\u00e9",
    "directory_identity": {"device": 11, "inode": 22},
    "config_directory": {"path": "/home/u/.claude", "device": 33, "inode": 44},
    "file": "/home/u/.claude/.claude.json",
    "key": ["projects", "/work/caf\u00e9", "hasTrustDialogAccepted"],
    "before": None,
    "after": True,
    "changed": True,
}
PRODUCER_DIGEST = "87d28f0c7fd832d841f7cd1ad9a3cef225eb9ca950718e05d25631176ddad933"
CORRELATION_VECTOR = "6bfa785d912ba52c6300b97b533fe17b828131822c0365036a671715633b8aa2"

CLAUDE = {"model": "opus", "effort": "medium"}
CODEX = {"model": "gpt-6.1-sol", "effort": "high"}
SUBDIR = "trust-management-repo-subdirectory"


def plan(cwd, config, before):
    body = {
        "schema": "harness.worker-trust-plan.v1",
        "canonical_cwd": cwd,
        "directory_identity": {"device": 1, "inode": 2},
        "config_directory": {"path": config, "device": 3, "inode": 4},
        "file": str(Path(config) / ".claude.json"),
        "key": ["projects", cwd, "hasTrustDialogAccepted"],
        "before": before,
        "after": True,
        "changed": before is not True,
    }
    return sealed(body)


def sealed(body):
    """The test's own digest (the producer's rule), never the code under test."""
    body = {k: v for k, v in body.items() if k != "plan_sha256"}
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return {**body, "plan_sha256": hashlib.sha256(encoded.encode("utf-8")).hexdigest()}


def reply(status="ok", dispatch="not_started", reason="observed", data=None, cleanup="not_needed"):
    return {
        "status": status,
        "dispatch": dispatch,
        "reason": reason,
        "cleanup": cleanup,
        "data": {} if data is None else data,
        "observed_at": "2026-11-24T00:00:00Z",
    }


def effect(cwd, applied=True, before=None):
    return {
        "cwd": cwd,
        "applied": applied,
        "unchanged": not applied,
        "before_observed": before,
        "after_observed": True,
        "receipt": "/receipts/" + uuid4().hex + ".json",
    }


class Trust:
    """Harness worker_trust: a dry-run answer, then an apply answer, recording each call and
    how many native launches had happened when it arrived."""

    def __init__(self, fake, dry, apply=None):
        self.fake, self.dry, self.apply, self.calls = fake, dry, apply, []

    def __call__(self, cwd, *, expected_plan_sha256=None, correlation=None, timeout, end):
        self.calls.append(
            {
                "cwd": cwd,
                "expected": expected_plan_sha256,
                "correlation": correlation,
                "launches_before": len(launches(self.fake)),
            }
        )
        answer = self.dry if expected_plan_sha256 is None else self.apply
        if isinstance(answer, Exception):
            raise answer
        return answer(cwd) if callable(answer) else answer


class Names:
    def __init__(self):
        self.count = 0

    def __call__(self, harness, cwd, project, name, *, timeout, end):
        self.count += 1
        chosen = name or f"work-trust-{self.count}"
        source = "explicit" if name else "generated"
        prefix = None if name else "work"
        data = {"name": chosen, "source": source, "prefix": prefix, "canonical_cwd": cwd}
        return {"status": "ok", "reason": "", "data": data}


def launches(fake):
    return [call for call in fake.calls() if "--bg" in call]


def host(tmp_path, fake, *, trust=None, apply=False):
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.worker_name = Names()
    if trust is not None:
        native.vendor.worker_trust = trust
    native.vendor.trust_apply = lambda: apply
    claims = []
    original = native.launches.claim_reservation

    def claim(token):
        claims.append((token, len(getattr(native.vendor.worker_trust, "calls", []))))
        original(token)

    native.launches.claim_reservation = claim
    service = Service(native.machine, native)
    nexus = service.call("nexus.create", {"name": "trust"})["nexus_id"]
    return native, service, nexus, claims


def start(service, nexus, cwd, **extra):
    return service.call("worker.start", {"harness": "claude", "cwd": cwd, **CLAUDE, **extra}, nexus)


def config(fake):
    return str(fake.root.resolve())


def released(service, nexus, name):
    return not service.machine.store(nexus).handle_taken(name)


def test_the_digest_and_correlation_match_independent_vectors():
    assert trust_plan_digest(PRODUCER_PLAN) == PRODUCER_DIGEST, "PLAN_DIGEST_NOT_THE_PRODUCERS"
    assert trust_correlation("nexus-a", "token-b") == CORRELATION_VECTOR, "CORRELATION_DOMAIN"


def test_an_already_trusted_workspace_launches_with_no_write(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = fake.route()["cwd"]
    trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, config(fake), True)}),
        lambda c: reply(dispatch="possible", data={"trust": effect(c)}),
    )
    native, service, nexus, claims = host(tmp_path, fake, trust=trust, apply=True)
    started = start(service, nexus, cwd)
    assert [c["expected"] for c in trust.calls] == [None], "TRUSTED_WORKSPACE_WAS_WRITTEN"
    assert started["trust"]["state"] == "trusted", "TRUSTED_WORKSPACE_NOT_REPORTED"


def test_an_untrusted_workspace_is_trusted_once_after_the_claim_then_launches(
    tmp_path, fake_claude
):
    fake = fake_claude()
    cwd = fake.route()["cwd"]
    trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, config(fake), None)}),
        lambda c: reply(dispatch="possible", data={"trust": effect(c)}),
    )
    native, service, nexus, claims = host(tmp_path, fake, trust=trust, apply=True)
    started = start(service, nexus, cwd)
    digest = plan(str(Path(cwd).resolve()), config(fake), None)["plan_sha256"]
    ((token, calls_at_claim),) = claims
    assert calls_at_claim == 0, "TRUST_RAN_BEFORE_THE_RESERVATION_CLAIM"
    dry, apply = trust.calls
    assert apply["expected"] == digest, "APPLY_NOT_BOUND_TO_THE_PLAN"
    assert apply["correlation"] == trust_correlation(nexus, token), "APPLY_CORRELATION_NOT_EXACT"
    assert apply["launches_before"] == 0, "LAUNCH_BEFORE_TRUST"
    assert (started["trust"]["state"], started["trust"]["correlation"]) == (
        "applied",
        apply["correlation"],
    ), "APPLIED_TRUST_NOT_REPORTED"


@pytest.mark.parametrize("reason", ["trust-topology-unqualified", "trust-protected-scope"])
def test_a_scope_refusal_refuses_before_any_effect(tmp_path, fake_claude, reason):
    fake = fake_claude()
    trust = Trust(fake, reply("unavailable", reason=reason))
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"], name="work-scope")
    assert (refused.value.reason, reason in refused.value.detail) == (
        "invalid-request",
        True,
    ), "SCOPE_REFUSAL_NOT_INVALID_REQUEST"
    assert released(service, nexus, "work-scope"), "SCOPE_REFUSAL_KEPT_THE_NAME"


def test_a_repository_subdirectory_launches_unchanged_and_only_that_exact_case(
    tmp_path, fake_claude
):
    fake = fake_claude()
    cwd = fake.route()["cwd"]
    trust = Trust(fake, reply("unavailable", reason=SUBDIR))
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    started = start(service, nexus, cwd)
    assert started["trust"] == {"state": "not-checked", "reason": SUBDIR}, "SUBDIR_NOT_UNCHANGED"
    assert len(trust.calls) == 1, "SUBDIR_WROTE"
    for near in (
        reply("unavailable", reason=SUBDIR, cleanup="failed"),
        reply("unavailable", reason=SUBDIR, data={"plan": {}}),
        reply("unavailable", "possible", reason=SUBDIR),
        reply("uncertain", "possible", reason=SUBDIR),
    ):
        trust.dry = near
        with pytest.raises(DeliveryError):
            start(service, nexus, cwd)
    trust.dry = lambda c: reply(data={"plan": plan(c, config(fake), False)})
    trust.apply = reply("unavailable", reason=SUBDIR)
    with pytest.raises(DeliveryError):
        start(service, nexus, cwd)


def test_claude_refusing_an_untrusted_subdirectory_passes_through_unchanged(tmp_path, fake_claude):
    outcomes = []
    unqualified = HarnessFailure("harness-capability-unqualified")
    for dry in (reply("unavailable", reason=SUBDIR), unqualified):
        fake = fake_claude()
        native, service, nexus, _ = host(tmp_path / uuid4().hex, fake, trust=Trust(fake, dry))
        native_claude = native._claude

        def untrusted(args, cwd, deadline, native_claude=native_claude):
            if "--bg" in args:
                return subprocess.CompletedProcess(args, 1, "", "Workspace not trusted")
            return native_claude(args, cwd, deadline)

        native._claude = untrusted
        try:
            pending = start(service, nexus, fake.route()["cwd"])
            outcomes.append((pending["creation"]["state"], pending["creation"]["reason"]))
        except DeliveryError as exc:
            outcomes.append(("refused", exc.reason))
    assert outcomes[0] == outcomes[1], "SUBDIR_CHANGED_THE_NATIVE_REFUSAL"


def uncertain_cases(cwd):
    return [
        reply("uncertain", "possible", reason="trust-write-unverified"),
        HarnessFailure("harness-deadline", possible=True),
        reply("unavailable", reason="trust-receipt-invalid"),
        reply("unavailable", reason="trust-receipt-mismatch"),
        reply("unavailable", reason="worker-receipt-unavailable", data={"trust": effect(cwd)}),
        reply("ok", "possible", reason="observed", data={"trust": effect(cwd)}, cleanup="failed"),
        reply("ok", "possible", reason="observed", data={"trust": effect(cwd)}, cleanup="unknown"),
    ]


def test_an_uncertain_write_launches_nothing_and_keeps_the_name(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = str(Path(fake.route()["cwd"]).resolve())
    trust = Trust(fake, lambda c: reply(data={"plan": plan(c, config(fake), False)}))
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    for index, case in enumerate(uncertain_cases(cwd)):
        trust.apply = case
        name = f"work-uncertain-{index}"
        try:
            pending = start(service, nexus, cwd, name=name)
        except DeliveryError as exc:
            pending = {"creation": {"state": "refused"}, "trust": {}, "reason": exc.reason}
        assert pending["creation"]["state"] == "not-started", ("UNCERTAIN_LAUNCHED", case)
        assert pending["trust"]["state"] == "uncertain", ("UNCERTAINTY_NOT_REPORTED", case)
        assert not released(service, nexus, name), ("UNCERTAIN_WRITE_FREED_THE_NAME", case)


def test_a_dry_run_without_a_clean_cleanup_refuses(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = fake.route()["cwd"]
    trust = Trust(
        fake, lambda c: reply(data={"plan": plan(c, config(fake), True)}, cleanup="failed")
    )
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, cwd)
    assert refused.value.reason == "unavailable", "UNCLEAN_DRY_RUN_NOT_UNAVAILABLE"


def test_a_failed_launch_after_a_write_reports_the_whole_receipt(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = str(Path(fake.route()["cwd"]).resolve())
    applied = effect(cwd)
    trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, config(fake), None)}),
        reply(dispatch="possible", data={"trust": applied}),
    )
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)

    def roster_down(route, deadline):
        raise OSError("Native session liveness is unavailable")

    native._agents = roster_down
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, cwd)
    digest = plan(cwd, config(fake), None)["plan_sha256"]
    detail = refused.value.detail
    assert all(
        part in detail for part in (digest, trust.calls[1]["correlation"], applied["receipt"])
    ), "APPLIED_TRUST_RECEIPT_LOST"


def test_a_lost_reply_write_is_never_followed_by_a_launch_on_its_reservation(tmp_path, fake_claude):
    fake = fake_claude()
    native = fake.native(Machine.create(tmp_path / "machine"))
    native.vendor.trust_apply = lambda: True
    cwd, token, nexus = fake.route()["cwd"], str(uuid4()), str(uuid4())
    native.vendor.worker_trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, config(fake), None)}),
        HarnessFailure("harness-deadline", possible=True),
    )
    with pytest.raises(TrustUncertain):
        native.start("claude", cwd, {}, "go", CLAUDE, "work-lost", token, nexus)
    # The write landed after all: a later dry run finds the setting true.
    native.vendor.worker_trust.dry = lambda c: reply(data={"plan": plan(c, config(fake), True)})
    with pytest.raises(NotStarted) as refused:
        native.start("claude", cwd, {}, "go", CLAUDE, "work-lost", token, nexus)
    assert refused.value.reason == "stale-attempt", "REPEATED_RESERVATION_NOT_REFUSED"


def test_a_replay_never_reapplies_or_launches(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = str(Path(fake.route()["cwd"]).resolve())
    replay = reply(
        dispatch="possible",
        reason="trust-receipt-exists",
        data={"trust": effect(cwd), "receipt_outcome": {"status": "ok", "reason": "observed"}},
    )
    trust = Trust(fake, lambda c: reply(data={"plan": plan(c, config(fake), False)}), replay)
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, cwd, name="work-replay")
    assert refused.value.reason == "stale-attempt", "REPLAY_NOT_REFUSED"
    assert not released(service, nexus, "work-replay"), "REPLAY_FREED_THE_NAME"


def test_a_harness_failure_on_a_qualified_machine_refuses(tmp_path, fake_claude):
    fake = fake_claude()
    for dry in (HarnessFailure("harness-deadline"), reply("unavailable", reason="trust-new-kind")):
        trust = Trust(fake, dry)
        native, service, nexus, _ = host(tmp_path / uuid4().hex, fake, trust=trust, apply=True)
        with pytest.raises(DeliveryError) as refused:
            start(service, nexus, fake.route()["cwd"], name="work-failed")
        assert refused.value.reason == "unavailable", ("FAILURE_NOT_UNAVAILABLE", dry)
        assert released(service, nexus, "work-failed"), ("FAILURE_KEPT_THE_NAME", dry)


def test_an_unqualified_machine_launches_as_before_and_gated_apply_asks(tmp_path, fake_claude):
    fake = fake_claude()
    cwd = fake.route()["cwd"]
    native, service, nexus, _ = host(tmp_path, fake)
    native.vendor.trust_apply = type(native.vendor).trust_apply.__get__(native.vendor)
    started = start(service, nexus, cwd)
    assert started["trust"] == {"state": "not-checked"}, "UNQUALIFIED_MACHINE_CHANGED"
    trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, config(fake), None)}),
        lambda c: reply(dispatch="possible", data={"trust": effect(c)}),
    )
    native.vendor.worker_trust = trust
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, cwd, name="work-gated")
    digest = plan(str(Path(cwd).resolve()), config(fake), None)["plan_sha256"]
    assert refused.value.reason == "approval-needed", "GATED_APPLY_NOT_APPROVAL_NEEDED"
    detail = refused.value.detail
    assert digest in detail and str(Path(cwd).resolve()) in detail, "APPROVAL_DETAIL_INCOMPLETE"


def test_another_configuration_than_the_launch_reads_refuses(tmp_path, fake_claude):
    fake = fake_claude()
    trust = Trust(
        fake,
        lambda c: reply(data={"plan": plan(c, "/elsewhere", None)}),
        lambda c: reply(dispatch="possible", data={"trust": effect(c)}),
    )
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    with pytest.raises(DeliveryError) as refused:
        start(service, nexus, fake.route()["cwd"])
    assert refused.value.reason == "integrity-conflict", "CONFIGURATION_SELECTION_NOT_CHECKED"


def test_codex_creation_makes_no_trust_call(tmp_path, fake_codex):
    native = Native(Machine.create(tmp_path / "machine"))
    calls = []

    def recorded(*args, **kwargs):
        calls.append(args)
        raise HarnessFailure("harness-capability-unqualified")

    native.vendor.worker_trust = recorded
    route = {"app_server_endpoint": fake_codex.endpoint}
    created = native.start("codex", str(tmp_path), route, "", CODEX, name="work-codex")
    assert calls == [] and "trust" not in created, "CODEX_CREATION_TOUCHED_TRUST"


def qualify(machine):
    profile = json.loads((machine.root / "harness.json").read_text())
    profile["qualified_operations"]["claude"].append("worker_trust")
    (machine.root / "harness.json").write_text(json.dumps(profile))


def answer(isolated_environment, response):
    (isolated_environment.harness / "control.json").write_text(json.dumps({"response": response}))


def sent(isolated_environment):
    lines = (isolated_environment.harness / "requests.jsonl").read_text().splitlines()
    return json.loads(lines[-1])


@pytest.fixture
def reader(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    qualify(machine)
    native = Native(machine)
    (tmp_path / "work").mkdir()
    cwd = str((tmp_path / "work").resolve())
    good = plan(cwd, str(isolated_environment.claude.resolve()), None)
    return native.vendor, cwd, good


def test_the_pinned_requests_are_exact(reader, isolated_environment):
    vendor, cwd, good = reader
    answer(isolated_environment, {"data": {"plan": good}})
    vendor.worker_trust(cwd, timeout=5, end=1e12)
    request = sent(isolated_environment)
    fields = ("operation", "target", "cwd", "managed_directory", "dry_run", "max_bytes")
    assert {k: request[k] for k in fields} == {
        "operation": "worker_trust",
        "target": {"vendor": "claude"},
        "cwd": cwd,
        "managed_directory": cwd,
        "dry_run": True,
        "max_bytes": 32768,
    }, "DRY_RUN_REQUEST_NOT_EXACT"
    assert "expected_plan_sha256" not in request, "DRY_RUN_CARRIED_A_DIGEST"
    answer(isolated_environment, {"dispatch": "possible", "data": {"trust": effect(cwd)}})
    vendor.worker_trust(
        cwd, expected_plan_sha256=good["plan_sha256"], correlation="c-1", timeout=5, end=1e12
    )
    request = sent(isolated_environment)
    assert (request["dry_run"], request["correlation"], request["expected_plan_sha256"]) == (
        False,
        "c-1",
        good["plan_sha256"],
    ), "APPLY_REQUEST_NOT_EXACT"


def test_valid_replies_are_read(reader, isolated_environment):
    vendor, cwd, good = reader

    def read(response):
        answer(isolated_environment, response)
        try:
            result = vendor.worker_trust(
                cwd,
                expected_plan_sha256=good["plan_sha256"],
                correlation="c-1",
                timeout=5,
                end=1e12,
            )
        except HarnessFailure as exc:
            return exc.reason
        return result["reason"]

    first = read({"dispatch": "possible", "data": {"trust": effect(cwd)}})
    assert first == "observed", "ABSENT_SETTING_SUCCESS_LOST"
    replay = {"trust": effect(cwd), "receipt_outcome": {"status": "ok", "reason": "observed"}}
    replayed = read({"dispatch": "possible", "reason": "trust-receipt-exists", "data": replay})
    assert replayed == "trust-receipt-exists", "OK_REPLAY_LOST"


@pytest.mark.parametrize(
    "case",
    ["digest", "key", "canonical_cwd", "extra", "changed"],
)
def test_a_nonconforming_plan_refuses(reader, isolated_environment, case):
    vendor, cwd, good = reader
    bad = {
        "digest": {**good, "plan_sha256": "0" * 64},
        "key": sealed({**good, "key": ["projects", "/elsewhere", "hasTrustDialogAccepted"]}),
        "canonical_cwd": sealed({**good, "canonical_cwd": "/elsewhere"}),
        "extra": sealed({**good, "extra": True}),
        "changed": sealed({**good, "changed": False}),
    }[case]
    answer(isolated_environment, {"data": {"plan": bad}})
    try:
        vendor.worker_trust(cwd, timeout=5, end=1e12)
        outcome = "accepted"
    except HarnessFailure as exc:
        outcome = exc.reason
    assert outcome == "harness-response-invalid", ("PLAN_NOT_STRICT", case)


TOPOLOGY = "trust-topology-unqualified"


def observation(cwd, config, before):
    return {
        "schema": "harness.worker-trust-observation.v1",
        "canonical_cwd": cwd,
        "directory_identity": {"device": 1, "inode": 2},
        "config_directory": {"path": config, "device": 3, "inode": 4},
        "key": ["projects", cwd, "hasTrustDialogAccepted"],
        "before": before,
    }


def observed(fake, before=True, config=None, **envelope):
    def answer(cwd):
        seen = observation(cwd, config or str(fake.root.resolve()), before)
        return {**reply("unavailable", reason=TOPOLOGY, data={"observation": seen}), **envelope}

    return answer


def test_an_observed_trusted_submodule_or_nested_repository_launches_unchanged(
    tmp_path, fake_claude
):
    fake = fake_claude()
    trust = Trust(
        fake, observed(fake), lambda c: reply(dispatch="possible", data={"trust": effect(c)})
    )
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    try:
        started = start(service, nexus, fake.route()["cwd"])
        state = (started["trust"]["state"], started["trust"].get("reason"))
    except DeliveryError as exc:
        state = ("refused", exc.reason)
    assert state == ("observed-existing", TOPOLOGY), "OBSERVED_TOPOLOGY_NOT_REPORTED"
    assert [c["expected"] for c in trust.calls] == [None], "OBSERVED_TOPOLOGY_WROTE"


@pytest.mark.parametrize(
    "case", ["false", "absent", "other-config", "cleanup", "dispatch", "protected"]
)
def test_an_observation_that_is_not_exactly_true_refuses(tmp_path, fake_claude, case):
    fake = fake_claude()
    dry = {
        "false": observed(fake, before=False),
        "absent": observed(fake, before=None),
        "other-config": observed(fake, config="/elsewhere"),
        "cleanup": observed(fake, cleanup="failed"),
        "dispatch": observed(fake, dispatch="possible"),
        "protected": observed(fake, reason="trust-protected-scope"),
    }[case]
    trust = Trust(fake, dry, lambda c: reply(dispatch="possible", data={"trust": effect(c)}))
    native, service, nexus, _ = host(tmp_path, fake, trust=trust, apply=True)
    try:
        start(service, nexus, fake.route()["cwd"])
        outcome = "launched"
    except DeliveryError as exc:
        outcome = exc.reason
    assert outcome != "launched" and len(trust.calls) == 1, ("OBSERVATION_NOT_EXACT", case)


@pytest.mark.parametrize("case", ["extra", "schema", "canonical_cwd", "key", "alongside", "apply"])
def test_a_nonconforming_observation_is_refused_by_the_reader(reader, isolated_environment, case):
    vendor, cwd, good = reader
    seen = observation(cwd, str(isolated_environment.claude.resolve()), True)
    data = {
        "extra": {"observation": {**seen, "extra": True}},
        "schema": {"observation": {**seen, "schema": "harness.worker-trust-observation.v0"}},
        "canonical_cwd": {"observation": {**seen, "canonical_cwd": "/elsewhere"}},
        "key": {
            "observation": {**seen, "key": ["projects", "/elsewhere", "hasTrustDialogAccepted"]}
        },
        "alongside": {"observation": seen, "plan": good},
        "apply": {"observation": seen},
    }[case]
    answer(isolated_environment, {"status": "unavailable", "reason": TOPOLOGY, "data": data})
    extra = (
        {"expected_plan_sha256": good["plan_sha256"], "correlation": "c-2"}
        if case == "apply"
        else {}
    )
    try:
        vendor.worker_trust(cwd, timeout=5, end=1e12, **extra)
        outcome = "accepted"
    except HarnessFailure as exc:
        outcome = exc.reason
    assert outcome == "harness-response-invalid", ("OBSERVATION_NOT_STRICT", case)


def test_a_conforming_observation_is_read(reader, isolated_environment):
    vendor, cwd, good = reader
    seen = observation(cwd, str(isolated_environment.claude.resolve()), True)
    response = {"status": "unavailable", "reason": TOPOLOGY, "data": {"observation": seen}}
    answer(isolated_environment, response)
    try:
        outcome = vendor.worker_trust(cwd, timeout=5, end=1e12)["data"].get("observation")
    except HarnessFailure as exc:
        outcome = exc.reason
    assert outcome == seen, "CONFORMING_OBSERVATION_REFUSED"


VECTORS = json.loads(Path(__file__).with_name("worker_trust_vectors.json").read_text())["vectors"]


@pytest.mark.parametrize("vector", VECTORS, ids=["true", "false"])
def test_the_producers_topology_vectors_decide_exactly(tmp_path, isolated_environment, vector):
    wire = json.loads(vector["wire_utf8"])
    machine = Machine.create(tmp_path / "machine")
    qualify(machine)
    config = wire["data"]["observation"]["config_directory"]["path"]
    native = Native(machine, claude_config=Path(config))
    fields = ("status", "dispatch", "cleanup", "reason", "data", "observed_at")
    answer(isolated_environment, {k: wire[k] for k in fields})
    read = native.vendor.worker_trust(vector["cwd"], timeout=5, end=1e12)
    native.vendor.worker_trust = lambda *args, **kwargs: read
    try:
        outcome = native._trust(vector["cwd"], "nexus-v", str(uuid4()))["state"]
    except NotStarted as exc:
        outcome = exc.reason
    expected = "observed-existing" if wire["data"]["observation"]["before"] else "invalid-request"
    assert outcome == expected, ("PRODUCER_VECTOR_MISDECIDED", outcome)
