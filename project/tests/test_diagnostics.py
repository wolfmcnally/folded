"""Registered nexus scope and bounded observational diagnostics, without native input."""

import json
from uuid import uuid4

import pytest

from folded.machine import Machine
from folded.model import Coordinator, DeliveryError, Thread, canonical
from folded.service import Service


@pytest.fixture
def diagnostic_session(tmp_path, isolated_environment):
    machine = Machine.create(tmp_path / "machine")
    nexus = machine.host("diagnostics")["id"]
    store = machine.store(nexus)
    thread = Thread(machine.machine_id, "claude", str(uuid4()))
    store.register(thread, "selected", {"cwd": str(tmp_path)})
    return (
        machine,
        nexus,
        store,
        thread,
        Service(machine),
        isolated_environment.harness / "control.json",
    )


def test_exact_registered_diagnostics_are_bounded_filtered_and_never_mutate(
    isolated_environment, diagnostic_session
):
    machine, nexus, store, thread, service, control = diagnostic_session
    store.register(Coordinator(str(uuid4())), "coordinator")
    control.write_text(
        json.dumps(
            {
                "response": {
                    "data": {
                        "text": 'Authorization: secret-token\n\x1b[31m "password": "json-secret"\n'
                        * 100,
                        "source": "native-terminal-log",
                    },
                    "partial": True,
                }
            }
        )
    )
    snapshot = service.call("session.snapshot", {"value": "selected", "max_bytes": 1024}, nexus)
    encoded = canonical(snapshot)
    assert len(encoded.encode()) <= 1024 and snapshot["truncated"] and snapshot["partial"], (
        "DIAGNOSTIC_WRAPPER_ESCAPED_BOUND"
    )
    assert (
        "secret-token" not in encoded and "json-secret" not in encoded and "\\u001b" not in encoded
    ), "KNOWN_CREDENTIAL_OR_TERMINAL_CONTROL_EXPOSED"
    with pytest.raises(DeliveryError):
        service.call("session.trace", {"value": "coordinator"}, nexus)
    with pytest.raises(DeliveryError):
        service.call(
            "session.trace",
            {"value": Thread(machine.machine_id, "claude", str(uuid4())).as_dict()},
            nexus,
        )
    control.write_text(
        json.dumps(
            {
                "response": {
                    "data": {
                        "exists": True,
                        "state": "running",
                        "managed": True,
                        "native_id": "short",
                        "start_identity": "123",
                    }
                }
            }
        )
    )
    listed = service.call("session.list", {"query": "selected"}, nexus)
    assert [r["address"] for r in listed["sessions"]] == [thread.as_dict()], (
        "DIAGNOSTIC_ENUMERATION_ESCAPED_REGISTERED_SCOPE"
    )
    assert listed["sessions"][0]["updated_at"] is None, "OBSERVATION_INVENTED_BUSINESS_ACTIVITY"
    with machine.db() as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0, (
            "OBSERVATION_CREATED_DELIVERY_ATTEMPT"
        )
    assert (
        json.loads((isolated_environment.claude / "fake-state.json").read_text())["calls"] == []
    ), "DIAGNOSTIC_STARTED_VENDOR_SESSION"

    calls = [
        json.loads(line)["operation"]
        for line in (isolated_environment.harness / "requests.jsonl").read_text().splitlines()
    ]
    # The unconfirmed unregistered trace made one read-only adoption observation and no row.
    assert calls == ["snapshot", "observe", "observe"], "OBSERVATION_DELIVERED_OR_REVIVED_INPUT"
    assert len(store.participants()) == 2, "UNCONFIRMED_TRACE_ADOPTED_A_SESSION"


def test_registered_remote_diagnostics_use_selected_machine_and_nexus(
    tmp_path, isolated_environment, running_service
):
    from folded.client import Client

    host, satellite = Machine.create(tmp_path / "host"), Machine.create(tmp_path / "satellite")
    with running_service(host), running_service(satellite):
        local, remote = Client(host), Client(satellite)
        nexus = local.call("nexus.create", {"name": "selected"})["nexus_id"]
        foreign = local.call("nexus.create", {"name": "foreign"})["nexus_id"]
        remote.call("nexus.join", {"nexus_id": nexus, "url": host.info()["server_url"]})
        thread = Thread(satellite.machine_id, "claude", str(uuid4()))
        local.call(
            "register",
            {"address": thread.as_dict(), "handle": "remote", "route": {"cwd": str(tmp_path)}},
            nexus,
        )
        control = isolated_environment.harness / "control.json"
        control.write_text(
            json.dumps(
                {
                    "response": {
                        "data": {"text": "REMOTE_SELECTED_ONLY", "source": "native-terminal-log"},
                        "partial": True,
                    }
                }
            )
        )
        observed = local.call("session.snapshot", {"value": "remote"}, nexus)
        assert (
            observed["target"]["session_id"] == thread.session_id
            and observed["data"]["text"] == "REMOTE_SELECTED_ONLY"
        ), "REMOTE_DIAGNOSTIC_USED_WRONG_MACHINE_OR_SESSION"
        assert local.call("session.list", {}, foreign)["sessions"] == [], (
            "DIAGNOSTIC_ENUMERATION_MERGED_NEXUSES"
        )
        # An optional viewer stays exact-route and requires separate machine qualification.
        refused = local.call("session.snapshot", {"value": "remote", "allow_attach": True}, nexus)
        assert refused["status"] == "unavailable" and refused["reason"].startswith(
            "harness-feature-unqualified"
        ), "UNQUALIFIED_SNAPSHOT_VIEWER_WAS_INVOKED"
        profile_path = satellite.root / "harness.json"
        profile = json.loads(profile_path.read_text())
        profile["qualified_features"]["claude"].append("attach_snapshot")
        profile_path.write_text(json.dumps(profile))
        attached = local.call(
            "session.snapshot",
            {"value": "remote", "allow_attach": True, "rows": 30, "cols": 90},
            nexus,
        )
        requests = [
            json.loads(line)
            for line in (isolated_environment.harness / "requests.jsonl").read_text().splitlines()
        ]
        request = requests[-1]
        assert (
            attached["data"]["text"] == "REMOTE_SELECTED_ONLY"
            and request["target"]["session_id"] == thread.session_id
            and request["allow_attach"] is True
            and request["rows"] == 30
            and request["cols"] == 90
            and 0 < request["timeout_seconds"] < 10
        ), "REMOTE_SNAPSHOT_OPTIONS_OR_REMAINING_BUDGET_LOST"
        with pytest.raises(DeliveryError):
            local.call("session.snapshot", {"value": thread.as_dict()}, foreign)


@pytest.mark.parametrize(
    "case,text,secret",
    [
        ("bearer", "Authorization: Bearer SYNTHETIC-BEARER-VALUE", "SYNTHETIC-BEARER-VALUE"),
        ("basic", "Authorization: Basic SYNTHETIC-BASIC-VALUE", "SYNTHETIC-BASIC-VALUE"),
        ("environment", "GITHUB_TOKEN=SYNTHETIC-ENV-VALUE", "SYNTHETIC-ENV-VALUE"),
        (
            "private-key",
            "-----BEGIN PRIVATE KEY-----\nSYNTHETIC-PEM-VALUE\n-----END PRIVATE KEY-----",
            "SYNTHETIC-PEM-VALUE",
        ),
        ("prefix", "ghp_" + "A" * 30, "ghp_" + "A" * 30),
    ],
    ids=["bearer", "basic", "environment", "private-key", "prefix"],
)
def test_selected_diagnostic_credential_shapes_are_filtered(diagnostic_session, case, text, secret):
    _machine, nexus, _store, _thread, service, control = diagnostic_session
    control.write_text(
        json.dumps(
            {
                "response": {
                    "data": {"text": text, "source": "synthetic-selected-session"},
                    "partial": True,
                }
            }
        )
    )
    result = service.call("session.snapshot", {"value": "selected"}, nexus)
    assert result["status"] == "ok" and secret not in canonical(result), "CREDENTIAL_SHAPE_EXPOSED"


def test_diagnostic_bounds_are_enforced_by_folded_and_budget_remainder_is_explicit(
    diagnostic_session, isolated_environment, monkeypatch, tmp_path
):
    _machine, nexus, store, _thread, service, control = diagnostic_session
    for name in ("second", "third"):
        store.register(
            Thread(service.machine.machine_id, "claude", str(uuid4())), name, {"cwd": str(tmp_path)}
        )
    control.write_text(
        json.dumps(
            {
                "ignore_max_bytes": True,
                "response": {"data": {"text": "x" * 10000, "source": "synthetic"}, "partial": True},
            }
        )
    )
    snapshot = service.call("session.snapshot", {"value": "selected", "max_bytes": 1024}, nexus)
    assert (
        len(canonical(snapshot).encode()) <= 1024
        and snapshot["truncated"]
        and snapshot.get("data", {}).get("text")
    ), "CALLER_DID_NOT_BOUND_DIAGNOSTIC_BYTES"
    records = [{"role": "user", "text": str(i)} for i in range(5)]
    control.write_text(json.dumps({"response": {"data": {"records": records}}}))
    trace = service.call("session.trace", {"value": "selected", "limit": 2}, nexus)
    assert trace["data"]["records"] == records[-2:] and trace["truncated"], (
        "CALLER_DID_NOT_BOUND_DIAGNOSTIC_EVENTS"
    )
    control.write_text(
        json.dumps({"response": {"data": {"exists": True, "state": "running", "managed": True}}})
    )
    limited = service.call("session.list", {"limit": 1}, nexus)
    small = service.call("session.list", {"limit": 3, "max_bytes": 1024}, nexus)
    assert (
        len(limited["sessions"]) == 1
        and limited["truncated"]
        and len(canonical(small).encode()) <= 1024
        and small["truncated"]
    ), "CALLER_DID_NOT_BOUND_DIAGNOSTIC_ENUMERATION"
    before = (isolated_environment.harness / "requests.jsonl").read_text()
    monkeypatch.setattr("folded.service.NATIVE_BUDGET", 0.01)
    remainder = service.call("session.list", {"limit": 3}, nexus)
    assert (
        remainder["partial"]
        and len(remainder["sessions"]) == 3
        and all(row["reason"] == "diagnostic-deadline" for row in remainder["sessions"])
        and (isolated_environment.harness / "requests.jsonl").read_text() == before
    ), "DIAGNOSTIC_DEADLINE_SPAWNED_UNBOUNDED_WORK"


def test_bounded_diagnostic_trims_large_record_list_logarithmically_to_exact_maximal_fit(
    monkeypatch,
):
    from folded import service as service_mod

    records = [{"n": i, "text": "a" * 30} for i in range(500)]
    calls = 0
    real_canonical = service_mod.canonical

    def counting_canonical(value):
        nonlocal calls
        calls += 1
        return real_canonical(value)

    monkeypatch.setattr(service_mod, "canonical", counting_canonical)
    raw = {"status": "ok", "data": {"records": list(records)}, "truncated": False}
    trimmed = Service._bounded_diagnostic(raw, cap=2048, limit=500)
    kept = trimmed["data"]["records"]
    assert trimmed["truncated"] and len(real_canonical(trimmed).encode()) <= 2048
    one_more = {**trimmed, "data": {"records": records[-(len(kept) + 1) :]}}
    assert len(real_canonical(one_more).encode()) > 2048, "DIAGNOSTIC_TRIM_NOT_MAXIMAL"
    assert calls <= 20, "DIAGNOSTIC_TRIM_NOT_LOGARITHMIC"
