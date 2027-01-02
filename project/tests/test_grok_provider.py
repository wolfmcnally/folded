"""Harness-owned grok workers through the pinned Harness: trust, creation, native rename,
delivery, cancellation, stop, controls, update options, and Fenric availability relay."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from folded.machine import Machine
from folded.model import Coordinator, DeliveryError, Thread
from folded.native import Native, NotStarted
from folded.service import Service
from folded.vendor import control_may_mutate

GROK = {"model": "grok-4.6", "effort": "low"}
SESSION = "019d0000-0000-7000-8000-000000000042"
OPERATIONS = [
    "create",
    "worker_trust",
    "worker_name",
    "observe",
    "deliver",
    "reconcile",
    "rename",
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
    "update",
]


def grok_home(tmp_path: Path) -> str:
    return str(tmp_path / "home" / ".grok")


def sealed(body: dict) -> dict:
    body = {k: v for k, v in body.items() if k != "plan_sha256"}
    encoded = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return {**body, "plan_sha256": hashlib.sha256(encoded.encode("utf-8")).hexdigest()}


def grok_plan(cwd: str, config: str, before: bool) -> dict:
    return sealed(
        {
            "schema": "harness.grok-trust-plan.v1",
            "canonical_cwd": cwd,
            "directory_identity": {"device": 1, "inode": 2},
            "config_directory": {"path": config, "device": 3, "inode": 4},
            "file": str(Path(config) / "trusted_folders.toml"),
            "key": ["folders", cwd, "trusted"],
            "before": before,
            "after": True,
            "changed": not before,
        }
    )


def grok_effect(cwd: str, applied: bool) -> dict:
    return {
        "cwd": cwd,
        "applied": applied,
        "unchanged": not applied,
        "before_observed": not applied,
        "after_observed": True,
        "receipt": "/receipts/grok-trust.json",
    }


def grok_creation(where: str, **changes) -> dict:
    body = {
        "state": "created",
        "session_id": SESSION,
        "name": "grok-alpha",
        "cwd": where,
        "receipt": "/receipts/created.json",
        "reconciled": False,
        "requested_settings": dict(GROK),
        "native_settings": {
            "config_options": [],
            "observed_at": "2027-01-01T12:00:00+00:00",
            "source": "native-ACP-config-options",
            "model": "grok-4.6",
            "effort": "low",
            "scope": "current-observation",
            "generation": "gen-g1",
            "creation": {
                "config_options": [],
                "observed_at": "2027-01-01T12:00:00+00:00",
                "source": "native-ACP-config-options",
                "generation": "gen-g1",
                "scope": "original-creation-before-input",
            },
        },
        "input": {"state": "possible", "correlation": "create-input-g1"},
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


class GrokHost:
    def __init__(
        self,
        tmp_path: Path,
        env,
        *,
        operations=None,
        features=("shared_revival", "keyset_sessions", "trust_apply", "fenric_availability"),
    ):
        self.tmp_path, self.env = tmp_path, env
        self.machine = Machine.create(tmp_path / "machine")
        profile = json.loads((self.machine.root / "harness.json").read_text())
        profile["qualified_operations"]["grok"] = list(
            OPERATIONS if operations is None else operations
        )
        profile["qualified_features"]["grok"] = list(features)
        (self.machine.root / "harness.json").write_text(json.dumps(profile))
        self.native = Native(self.machine)
        self.cwd = str((tmp_path / "work").resolve())
        Path(self.cwd).mkdir(exist_ok=True)

    def replies(self, **by_operation):
        control = self.env.harness / "control.json"
        control.write_text(json.dumps({"by_operation": by_operation}))

    def start(self, **extra):
        return self.native.start("grok", self.cwd, {}, "Wait for messages.", dict(GROK), **extra)


@pytest.fixture
def grok_host(tmp_path, isolated_environment):
    return GrokHost(tmp_path, isolated_environment)


def test_grok_worker_creation_trust_cancel_stop_and_update_options(grok_host):
    plan = grok_plan(grok_host.cwd, grok_home(grok_host.tmp_path), False)
    grok_host.replies(
        **{
            "worker_trust:dry": reply(data={"plan": plan}),
            "worker_trust:apply": reply(
                dispatch="possible",
                data={"plan": plan, "trust": grok_effect(grok_host.cwd, True)},
            ),
            "create": reply(dispatch="possible", data={"creation": grok_creation(grok_host.cwd)}),
            "cancel": reply(dispatch="possible", data={"activity": "idle"}),
            "stop": reply(cleanup="ok", data={"activity": "unknown"}),
        }
    )
    started = grok_host.start(name="grok-alpha")
    assert started["address"]["harness"] == "grok"
    assert started["address"]["session_id"] == SESSION
    assert started["title"] == "confirmed"
    assert started["launch"]["effective_source"] == "grok-native-readback"
    assert started["launch"]["mismatches"] == []
    assert started["trust"]["state"] == "applied"

    thread = Thread(grok_host.machine.machine_id, "grok", SESSION)
    cancelled = grok_host.native.cancel(thread, {"cwd": grok_host.cwd}, timeout=5.0, end=1e18)
    assert cancelled["status"] == "ok"

    stopped = grok_host.native.stop(thread)
    assert stopped["state"] == "stopped"

    # Update options accept grok CLI and refuse daemon.
    fields = frozenset(
        {"harness", "dry_run", "components", "expected_executable", "timeout_seconds", "max_bytes"}
    )
    parsed = Service._update_options({"harness": "grok", "dry_run": True}, fields)
    assert parsed["harness"] == "grok"
    with pytest.raises(DeliveryError) as exc:
        Service._update_options(
            {"harness": "grok", "dry_run": True, "components": ["daemon"]}, fields
        )
    assert exc.value.reason == "component-unqualified"

    # Controls mutability classification for grok.
    for op in ("settings_update", "compact", "rename"):
        assert control_may_mutate("grok", op)
    for op in ("context_usage", "settings_read", "compact_status"):
        assert not control_may_mutate("grok", op)


def test_grok_trust_required_and_fenric_availability_gating_and_push(
    tmp_path, isolated_environment
):
    untrusted = GrokHost(tmp_path / "u", isolated_environment, features=("shared_revival",))
    with pytest.raises(NotStarted) as exc:
        untrusted.start(name="grok-no-trust")
    assert exc.value.reason == "approval-needed"

    # Fenric availability URL is stripped when fenric_availability is unqualified,
    # and pushed once under topic approvals/fenric when qualified.
    data_unqual = {
        "permissions": {
            "schema": "harness.grok-permissions.v1",
            "resolution": "external-operator-channel",
            "requests": [
                {
                    "request_id": 0,
                    "availability": {
                        "schema": "fenric.availability.v1",
                        "interaction_id": "int-g1",
                        "url": "https://main.tail.ts.net:8444/d/grok-1",
                        "expires_at_ms": 9999999999999,
                        "host_label": "MAIN",
                    },
                    "tool_meta": {"name": "shell"},
                }
            ],
        }
    }
    untrusted.native._filter_permissions(data_unqual, "grok")
    assert data_unqual["permissions"]["resolution"] == "unavailable"
    assert "availability" not in data_unqual["permissions"]["requests"][0]

    qualified = GrokHost(tmp_path / "q", isolated_environment)
    service = Service(qualified.machine)
    nexus_id = service.call("nexus.create", {"name": "grok-nx"})["nexus_id"]
    coord = service.call("coordinator.create", {"handle": "clu"}, nexus_id)
    thread = Thread(qualified.machine.machine_id, "grok", SESSION)
    qualified.machine.store(nexus_id).register(thread, "grok-alpha", {"cwd": qualified.cwd})
    perms = {
        "schema": "harness.grok-permissions.v1",
        "resolution": "external-operator-channel",
        "requests": [
            {
                "request_id": 0,
                "action": {
                    "toolCallId": "tc-g2",
                    "title": "Run shell command",
                    "rawInput": {
                        "command": "git status",
                        "description": "Check repository status",
                    },
                },
                "availability": {
                    "schema": "fenric.availability.v1",
                    "interaction_id": "int-g2",
                    "url": "https://main.tail.ts.net:8444/d/grok-2",
                    "expires_at_ms": 9999999999999,
                    "host_label": "MAIN",
                },
                "tool_meta": {"tool_name": "run_terminal_command", "read_only": False},
            }
        ],
    }
    service._notify_fenric_availability(nexus_id, thread, perms, handle=None)
    service._notify_fenric_availability(nexus_id, thread, perms, handle=None)
    inbox = service.call("inbox", {"address": coord["address"]}, nexus_id)["messages"]
    assert len(inbox) == 1
    assert inbox[0]["envelope"]["topic"] == "approvals/fenric"
    body = inbox[0]["envelope"]["body"]
    assert "Worker grok-alpha" in body
    assert "(request #0)" in body
    assert "Action: Run shell command — Check repository status — `git status`" in body
    assert "https://main.tail.ts.net:8444/d/grok-2" in body
    assert isinstance(Coordinator(coord["address"]["endpoint_id"]), Coordinator)


def test_satellite_grok_fenric_availability_push_poll_and_retry(tmp_path, isolated_environment):
    host = GrokHost(tmp_path / "host", isolated_environment)
    host_service = Service(host.machine)
    nexus_id = host_service.call("nexus.create", {"name": "sat-nx"})["nexus_id"]
    coord = host_service.call("coordinator.create", {"handle": "coord-a"}, nexus_id)

    sat = GrokHost(tmp_path / "sat", isolated_environment)
    sat.machine.join(nexus_id, "sat-nx", host.machine.machine_id, "http://127.0.0.1:47437")
    assert sat.machine.nexus(nexus_id)["path"] is None
    sat_service = Service(sat.machine)

    sat_thread = Thread(sat.machine.machine_id, "grok", SESSION)
    host.machine.store(nexus_id).register(sat_thread, "grok-sat-worker", {"cwd": sat.cwd})

    def route_to_host(nx_id, operation, arguments=None, *, deadline=None):
        return host_service.call(operation, arguments or {}, nx_id)

    sat_service._host_call = route_to_host

    perms_1 = {
        "schema": "harness.grok-permissions.v1",
        "resolution": "external-operator-channel",
        "requests": [
            {
                "request_id": 0,
                "action": {
                    "toolCallId": "tc-s1",
                    "title": "Run shell command",
                    "rawInput": {
                        "command": "git status",
                        "description": "Inspect git status",
                    },
                },
                "availability": {
                    "schema": "fenric.availability.v1",
                    "interaction_id": "int-sat-1",
                    "url": "https://secondary.tail.example:8444/d/grok-sat-1",
                    "expires_at_ms": 9999999999999,
                    "host_label": "SECONDARY",
                },
                "tool_meta": {"tool_name": "run_terminal_command", "read_only": False},
            }
        ],
    }

    # Direct push from satellite delivers once and deduplicates repeat calls.
    sat_service._notify_fenric_availability(nexus_id, sat_thread, perms_1, handle=None)
    sat_service._notify_fenric_availability(nexus_id, sat_thread, perms_1, handle=None)
    inbox = host_service.call("inbox", {"address": coord["address"]}, nexus_id)["messages"]
    assert len(inbox) == 1
    assert inbox[0]["envelope"]["topic"] == "approvals/fenric"
    body = inbox[0]["envelope"]["body"]
    assert "Worker grok-sat-worker" in body
    assert "(request #0)" in body
    assert "Action: Run shell command — Inspect git status — `git status`" in body
    assert "https://secondary.tail.example:8444/d/grok-sat-1" in body

    # Transient host RPC error does not mark the interaction_id as notified; retry delivers it.
    perms_retry = {
        "schema": "harness.grok-permissions.v1",
        "resolution": "external-operator-channel",
        "requests": [
            {
                "request_id": 1,
                "availability": {
                    "schema": "fenric.availability.v1",
                    "interaction_id": "int-sat-retry",
                    "url": "https://secondary.tail.example:8444/d/grok-sat-retry",
                    "expires_at_ms": 9999999999999,
                    "host_label": "SECONDARY",
                },
            }
        ],
    }

    def fail_accept(nx_id, operation, arguments=None, *, deadline=None):
        if operation == "accept":
            raise DeliveryError("unavailable", "transient-blip")
        return host_service.call(operation, arguments or {}, nx_id)

    sat_service._host_call = fail_accept
    sat_service._notify_fenric_availability(nexus_id, sat_thread, perms_retry, handle=None)
    assert len(host_service.call("inbox", {"address": coord["address"]}, nexus_id)["messages"]) == 1

    sat_service._host_call = route_to_host
    sat_service._notify_fenric_availability(nexus_id, sat_thread, perms_retry, handle=None)
    assert len(host_service.call("inbox", {"address": coord["address"]}, nexus_id)["messages"]) == 2

    # Background satellite tick polls tracked non-hosted workers and pushes new approvals.
    key = (nexus_id, sat_thread.session_id)
    sat_service._active_agy_approvals.add(key)
    sat_service._satellite_agy_approvals[key] = sat_thread
    perms_2 = {
        "schema": "harness.grok-permissions.v1",
        "resolution": "external-operator-channel",
        "requests": [
            {
                "request_id": 2,
                "availability": {
                    "schema": "fenric.availability.v1",
                    "interaction_id": "int-sat-2",
                    "url": "https://secondary.tail.example:8444/d/grok-sat-2",
                    "expires_at_ms": 9999999999999,
                    "host_label": "SECONDARY",
                },
            }
        ],
    }
    sat_service.native.diagnostic = lambda op, thread, route, deadline=None: {
        "status": "ok",
        "data": {"activity": {"state": "awaiting_approval"}, "permissions": perms_2},
    }
    sat_service.tick()
    inbox_after_poll = host_service.call("inbox", {"address": coord["address"]}, nexus_id)[
        "messages"
    ]
    assert len(inbox_after_poll) == 3
    assert (
        "https://secondary.tail.example:8444/d/grok-sat-2"
        in inbox_after_poll[2]["envelope"]["body"]
    )
    assert key in sat_service._active_agy_approvals

    # Once the worker returns to idle, satellite polling drops it from active tracking.
    sat_service._approval_probe_next[key] = 0.0
    sat_service.native.diagnostic = lambda op, thread, route, deadline=None: {
        "status": "ok",
        "data": {"activity": {"state": "idle"}, "permissions": None},
    }
    sat_service.tick()
    assert key not in sat_service._active_agy_approvals
    assert key not in sat_service._satellite_agy_approvals
