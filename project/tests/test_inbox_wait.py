"""Tests for coordinator inbox.wait RPC, `folded wait` CLI, and MCP wake-fallback instructions."""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from folded.cli import main as cli_main
from folded.client import Client, rpc
from folded.machine import Machine
from folded.mcp import create_mcp
from folded.model import DeliveryError
from folded.service import Service
from tests.conftest import RunningService


def _make_hosted_nexus(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    service = Service(machine)
    nexus = service.call("nexus.create", {"name": "wait-test"})
    nid = nexus["nexus_id"]
    sender = service.call("coordinator.create", {"handle": "sender"}, nid)
    receiver = service.call("coordinator.create", {"handle": "receiver"}, nid)
    return machine, service, nid, sender["address"], receiver["address"]


def _send(service: Service, nid: str, sender: dict, receiver: dict, body: str) -> dict:
    env = service.call("prepare", {"sender": sender, "to": receiver, "body": body}, nid)
    return service.call("accept", {"envelope": env}, nid)


def test_inbox_wait_returns_immediately_when_mail_is_already_pending(tmp_path):
    _machine, service, nid, sender, receiver = _make_hosted_nexus(tmp_path)
    _send(service, nid, sender, receiver, "already waiting")
    start = time.monotonic()
    result = service.call("inbox.wait", {"address": receiver, "timeout_seconds": 5.0}, nid)
    assert time.monotonic() - start < 1.0
    assert result == {"state": "ready", "pending_count": 1}
    # Waiting never reads bodies or acknowledges mail.
    inbox = service.call("inbox", {"address": receiver}, nid)["messages"]
    assert len(inbox) == 1
    assert inbox[0]["envelope"]["body"] == "already waiting"


def test_inbox_wait_wakes_immediately_on_arrival_and_times_out_when_empty(tmp_path):
    _machine, service, nid, sender, receiver = _make_hosted_nexus(tmp_path)

    timed_out = service.call("inbox.wait", {"address": receiver, "timeout_seconds": 0.15}, nid)
    assert timed_out == {"state": "timeout", "pending_count": 0}

    with ThreadPoolExecutor(max_workers=2) as pool:
        waiter = pool.submit(
            service.call, "inbox.wait", {"address": receiver, "timeout_seconds": 10.0}, nid
        )
        time.sleep(0.1)
        sent_at = time.monotonic()
        _send(service, nid, sender, receiver, "wake up now")
        result = waiter.result(timeout=5.0)
        elapsed = time.monotonic() - sent_at

    assert result == {"state": "ready", "pending_count": 1}
    assert elapsed < 1.0


def test_inbox_wait_wakes_immediately_on_service_stopping(tmp_path):
    _machine, service, nid, _sender, receiver = _make_hosted_nexus(tmp_path)
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiter = pool.submit(
            service.call, "inbox.wait", {"address": receiver, "timeout_seconds": 10.0}, nid
        )
        time.sleep(0.1)
        stop_at = time.monotonic()
        service.stopping.set()
        service.notify_inbox_waiters()
        result = waiter.result(timeout=5.0)
        elapsed = time.monotonic() - stop_at
    assert result == {"state": "stopping", "pending_count": 0}
    assert elapsed < 1.0


def test_inbox_wait_validation_and_unknown_coordinator(tmp_path):
    _machine, service, nid, _sender, receiver = _make_hosted_nexus(tmp_path)
    with pytest.raises(DeliveryError) as exc:
        service.call("inbox.wait", {"address": receiver, "timeout_seconds": 0}, nid)
    assert exc.value.reason == "invalid-request"

    with pytest.raises(DeliveryError) as exc:
        service.call("inbox.wait", {"address": receiver, "timeout_seconds": 61.0}, nid)
    assert exc.value.reason == "invalid-request"

    with pytest.raises(DeliveryError) as exc:
        service.call("inbox.wait", {"address": receiver, "timeout_seconds": True}, nid)
    assert exc.value.reason == "invalid-request"

    with pytest.raises(DeliveryError) as exc:
        service.call(
            "inbox.wait",
            {
                "address": {
                    "machine_id": _machine.machine_id,
                    "harness": "grok",
                    "session_id": "01a2d3a4-a1ca-7c12-a3f7-c73c1742518e",
                },
                "timeout_seconds": 1.0,
            },
            nid,
        )
    assert exc.value.reason == "invalid-request"

    with pytest.raises(DeliveryError) as exc:
        service.call(
            "inbox.wait",
            {
                "address": {"endpoint_id": "00000000-0000-4000-8000-000000000099"},
                "timeout_seconds": 1.0,
            },
            nid,
        )
    assert exc.value.reason == "unknown-destination"


def test_folded_wait_cli_and_joined_nexus_forwarding(tmp_path, capsys):
    host_machine = Machine.create(tmp_path / "host")
    sat_machine = Machine.create(tmp_path / "sat")
    with (
        RunningService(host_machine, None, False) as host,
        RunningService(sat_machine, None, False) as sat,
    ):
        nid = rpc(host.url, "nexus.create", {"name": "shared"})["nexus_id"]
        rpc(sat.url, "nexus.join", {"url": host.url, "nexus_id": nid})
        sender = rpc(host.url, "coordinator.create", {"handle": "alice"}, nid)["address"]
        receiver = rpc(host.url, "coordinator.create", {"handle": "bob"}, nid)["address"]

        # Timeout path through satellite (joined nexus) via CLI --url (no --state needed).
        code = cli_main(
            [
                "wait",
                "--url",
                sat.url,
                "--nexus",
                nid,
                "--endpoint",
                receiver["endpoint_id"],
                "--timeout",
                "0.2",
            ]
        )
        assert code == 124
        out = json.loads(capsys.readouterr().out)
        assert out == {
            "endpoint_id": receiver["endpoint_id"],
            "nexus_id": nid,
            "pending_count": 0,
            "state": "timeout",
        }

        # Live arrival path through satellite while message is sent on host.
        def send_later():
            time.sleep(0.15)
            env = rpc(
                host.url, "prepare", {"sender": sender, "to": receiver, "body": "secret-body"}, nid
            )
            rpc(host.url, "accept", {"envelope": env}, nid)

        t = threading.Thread(target=send_later)
        t.start()
        code = cli_main(
            [
                "wait",
                "--url",
                sat.url,
                "--nexus",
                nid,
                "--endpoint",
                receiver["endpoint_id"],
                "--timeout",
                "5.0",
            ]
        )
        t.join(timeout=5.0)
        assert code == 0
        raw_out = capsys.readouterr().out
        assert "secret-body" not in raw_out
        assert json.loads(raw_out) == {
            "endpoint_id": receiver["endpoint_id"],
            "nexus_id": nid,
            "pending_count": 1,
            "state": "ready",
        }
        # Message remains pending until explicitly read & acknowledged.
        assert len(rpc(host.url, "inbox", {"address": receiver}, nid)["messages"]) == 1


def test_mcp_instructions_sanction_folded_wait_fallback(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    mcp = create_mcp(Client(machine))
    assert "folded wait --nexus <NEXUS_ID> --endpoint <ENDPOINT_ID>" in mcp.instructions
    assert "events_status" in mcp.instructions
