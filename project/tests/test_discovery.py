"""Native session discovery through Harness keyset enumeration, without custody side effects."""

import json
from uuid import uuid4

import pytest
from producer_shapes import SESSION_PAGE_SKIPPED

from folded.client import Client
from folded.machine import Machine
from folded.model import DeliveryError, Thread
from folded.service import Service


def keyset_page(*session_ids, cursor=None, complete=True):
    return {
        "sessions": [
            {
                "session_id": sid,
                "name": "worker-" + sid[:4],
                "cwd": "/work",
                "state": "saved",
                "updated_at": "2026-11-06T00:00:00+00:00",
                "created_at": None,
                "managed": None,
            }
            for sid in session_ids
        ],
        "next_cursor": cursor,
        "complete": complete,
        "total_candidates": len(session_ids),
        "total_matched": len(session_ids) if complete else None,
        "skipped": dict.fromkeys(SESSION_PAGE_SKIPPED, 0),
        "unsupported_fields": [],
    }


@pytest.fixture
def discovery(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    profile = json.loads((machine.root / "harness.json").read_text())
    for vendor in ("claude", "codex"):
        profile["qualified_operations"][vendor].append("sessions")
        profile.setdefault("qualified_features", {}).setdefault(vendor, []).append(
            "keyset_sessions"
        )
    (machine.root / "harness.json").write_text(json.dumps(profile))
    nexus = machine.host("discovery")["id"]
    harness = isolated_environment.harness
    return machine, nexus, Service(machine), harness / "control.json", harness / "requests.jsonl"


def requests(journal):
    return (
        [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
    )


def test_discovery_pages_faithfully_and_annotates_without_custody_change(tmp_path, discovery):
    machine, nexus, service, control, journal = discovery
    registered, unregistered = str(uuid4()), str(uuid4())
    store = machine.store(nexus)
    store.register(Thread(machine.machine_id, "claude", registered), "known", {"cwd": "/work"})
    before = (store.participants(), machine.workers(), service.native.launch_attempts())
    control.write_text(
        json.dumps(
            {
                "response": {
                    "data": keyset_page(registered, unregistered, cursor="opaque", complete=False),
                    "truncated": True,
                }
            }
        )
    )
    page = service.call(
        "session.discover",
        {
            "harness": "claude",
            "query": "worker",
            "sort": "updated_at",
            "descending": True,
            "since": "2026-11-01T00:00:00Z",
            "limit": 2,
            "max_bytes": 4096,
        },
        nexus,
    )
    (sent,) = requests(journal)
    assert sent["operation"] == "sessions" and sent["target"] == {"vendor": "claude"}, (
        "SESSIONS_TARGET_NOT_VENDOR_ONLY"
    )
    assert {
        k: sent.get(k) for k in ("query", "sort", "descending", "since", "limit", "max_bytes")
    } == {
        "query": "worker",
        "sort": "updated_at",
        "descending": True,
        "since": "2026-11-01T00:00:00Z",
        "limit": 2,
        "max_bytes": 4096,
    }, "DISCOVERY_PARAMETERS_NOT_FORWARDED_FAITHFULLY"
    assert page["data"]["next_cursor"] == "opaque" and page["data"]["complete"] is False, (
        "INCOMPLETE_PAGE_REPORTED_COMPLETE"
    )
    assert page["truncated"] is True, "OUTPUT_BOUND_TRUNCATION_HIDDEN"
    marks = {row["session_id"]: row["folded"] for row in page["data"]["sessions"]}
    assert marks[registered]["registered"] and marks[registered]["handle"] == "known", (
        "REGISTERED_SESSION_NOT_MARKED"
    )
    assert not marks[unregistered]["registered"], "UNREGISTERED_NATIVE_SESSION_HIDDEN_OR_MISLABELED"
    assert (store.participants(), machine.workers(), service.native.launch_attempts()) == before, (
        "DISCOVERY_CHANGED_REGISTRATION_OR_WORKER_CUSTODY"
    )
    control.write_text(json.dumps({"response": {"data": keyset_page(str(uuid4()))}}))
    service.call(
        "session.discover", {"harness": "claude", "query": "worker", "cursor": "opaque"}, nexus
    )
    assert requests(journal)[-1]["cursor"] == "opaque", "CURSOR_NOT_RETURNED_OPAQUELY"


def test_pre_keyset_artifact_is_refused_not_advertised(discovery):
    machine, nexus, service, control, journal = discovery
    old_page = {"sessions": [], "total_matched": 0, "unsupported_fields": ["updated_at"]}
    control.write_text(json.dumps({"response": {"data": old_page}}))
    page = service.call("session.discover", {"harness": "codex", "all": True}, nexus)
    assert page["status"] == "unavailable" and page["reason"] == "harness-response-invalid", (
        "PRE_KEYSET_PAGE_PASSED_AS_ENHANCED_DISCOVERY"
    )
    profile = json.loads((machine.root / "harness.json").read_text())
    profile["qualified_features"]["codex"].remove("keyset_sessions")
    (machine.root / "harness.json").write_text(json.dumps(profile))
    calls = len(requests(journal))
    page = service.call("session.discover", {"harness": "codex", "all": True}, nexus)
    assert page["reason"] == "harness-feature-unqualified:keyset_sessions", (
        "UNQUALIFIED_ARTIFACT_NOT_REFUSED"
    )
    assert len(requests(journal)) == calls, "UNQUALIFIED_ARTIFACT_WAS_INVOKED"


def test_harness_refusals_and_partial_pages_keep_their_meaning(discovery):
    _machine, nexus, service, control, _journal = discovery
    control.write_text(
        json.dumps(
            {
                "response": {
                    "status": "invalid",
                    "reason": "invalid-request",
                    "target": None,
                    "correlation": None,
                    "data": {},
                },
                # The real Harness exits 2 exactly when it returns status invalid.
                "exit_after_response": 2,
            }
        )
    )
    page = service.call(
        "session.discover", {"harness": "claude", "all": True, "cursor": "e30"}, nexus
    )
    assert page["status"] == "invalid" and page["reason"] == "invalid-request", (
        "INVALID_CURSOR_REFUSAL_MISREPORTED"
    )
    control.write_text(json.dumps({"response": {"data": keyset_page()}, "exit_after_response": 3}))
    page = service.call("session.discover", {"harness": "claude", "all": True}, nexus)
    assert page["status"] == "unavailable" and page["reason"] == "harness-process-failed", (
        "UNCLASSIFIED_NONZERO_EXIT_ACCEPTED"
    )
    control.write_text(
        json.dumps(
            {"response": {"partial": True, "data": keyset_page(cursor="resume", complete=False)}}
        )
    )
    page = service.call("session.discover", {"harness": "codex", "all": True}, nexus)
    assert page["status"] == "ok" and page["partial"] and page["data"]["next_cursor"] == "resume", (
        "PARTIAL_PAGE_MEANING_LOST"
    )
    with pytest.raises(DeliveryError, match="Unknown discovery fields"):
        service.call(
            "session.discover", {"harness": "claude", "all": True, "register": True}, nexus
        )


def test_listing_everything_is_an_explicit_request(discovery):
    _machine, nexus, service, control, journal = discovery
    for args in ({}, {"query": ""}, {"descending": True, "limit": 5}):
        with pytest.raises(DeliveryError, match="all: true"):
            service.call("session.discover", {"harness": "claude", **args}, nexus)
    assert requests(journal) == [], "UNSCOPED_DISCOVERY_REACHED_HARNESS_WITHOUT_ALL"
    control.write_text(json.dumps({"response": {"data": keyset_page(str(uuid4()))}}))
    service.call("session.discover", {"harness": "claude", "all": True}, nexus)
    service.call("session.discover", {"harness": "claude", "state": "running"}, nexus)
    sent = requests(journal)
    assert len(sent) == 2 and all("all" not in request for request in sent), (
        "FOLDED_INTENT_FIELD_LEAKED_TO_HARNESS"
    )


def test_incomplete_or_mistyped_keyset_pages_refuse(discovery):
    _machine, nexus, service, control, _journal = discovery

    def answer(data):
        control.write_text(json.dumps({"response": {"data": data}}))
        return service.call("session.discover", {"harness": "claude", "all": True}, nexus)

    nulls = keyset_page(str(uuid4()))
    nulls["sessions"][0].update(name=None, cwd=None, state=None, updated_at=None)
    assert answer(nulls)["status"] == "ok", "NULL_AS_UNKNOWN_ROW_REFUSED"
    for label, damage in (
        ("next_cursor", lambda page: page.pop("next_cursor")),
        ("total_matched", lambda page: page.pop("total_matched")),
        ("cwd", lambda page: page["sessions"][0].update(cwd={"path": "/work"})),
        ("managed", lambda page: page["sessions"][0].update(managed="yes")),
    ):
        page = keyset_page(str(uuid4()))
        damage(page)
        refused = answer(page)
        assert (refused["status"], refused["reason"]) == (
            "unavailable",
            "harness-response-invalid",
        ), "MALFORMED_PAGE_ACCEPTED:" + label


def test_client_binds_discovery_to_its_own_machine_by_default(tmp_path, monkeypatch):
    machine = Machine.create(tmp_path / "satellite")
    nexus = machine.host("discovery")["id"]
    sent = []
    monkeypatch.setattr(
        "folded.client.rpc", lambda url, operation, arguments, nexus_id: sent.append(arguments)
    )
    Client(machine).call("session.discover", {"harness": "claude", "all": True}, nexus)
    assert sent[-1].get("machine_id") == machine.machine_id, "DISCOVERY_DEFAULTED_TO_NEXUS_HOST"
    other = str(uuid4())
    Client(machine).call("session.discover", {"harness": "claude", "machine_id": other}, nexus)
    assert sent[-1].get("machine_id") == other, "EXPLICIT_DISCOVERY_MACHINE_OVERRIDDEN"


def test_a_page_without_the_decompressor_counts_refuses():
    from folded.vendor import validate_session_page

    page = {
        "sessions": [],
        "next_cursor": None,
        "complete": True,
        "total_candidates": 0,
        "total_matched": 0,
        "skipped": dict.fromkeys(SESSION_PAGE_SKIPPED[:5], 0),
        "unsupported_fields": [],
    }
    with pytest.raises(ValueError, match="pre-keyset or malformed session page"):
        validate_session_page(page)
    page["skipped"] = dict.fromkeys(SESSION_PAGE_SKIPPED, 0)
    validate_session_page(page)
