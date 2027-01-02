"""Tests for durable operator-managed coordinator webhooks (e.g. per-bot Grok Bot wakeup)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time

import pytest

from folded.cli import main as cli_main
from folded.event_delivery import signature
from folded.events import EventSource
from folded.machine import Machine
from folded.model import DeliveryError
from folded.service import Service


class FakeTransport:
    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.calls: list[tuple[str, dict[str, str], bytes]] = []

    def post(self, url: str, headers: dict[str, str], body: bytes) -> tuple[int, bytes]:
        self.calls.append((url, headers, body))
        return self.status, b'{"ok":true}'


def _secret(seed: bytes) -> str:
    return "whsec_" + base64.b64encode(hashlib.sha256(seed).digest()).decode("ascii")


def _setup_two_bots(tmp_path):
    machine = Machine.create(tmp_path / "machine")
    transport = FakeTransport()
    now = [1_700_000_000.0]
    source = EventSource(machine, transport=transport, clock=lambda: now[0])
    service = Service(machine)
    nid = service.call("nexus.create", {"name": "bots"})["nexus_id"]
    clu = service.call("coordinator.create", {"handle": "clu"}, nid)["address"]
    flyn = service.call("coordinator.create", {"handle": "flyn"}, nid)["address"]
    tron = service.call("coordinator.create", {"handle": "tron"}, nid)["address"]
    return machine, service, source, transport, now, nid, clu, flyn, tron


def _send(service: Service, nid: str, sender: dict, to: dict, body: str, topic: str | None = None):
    args = {"sender": sender, "to": to, "body": body}
    if topic is not None:
        args["topic"] = topic
    env = service.call("prepare", args, nid)
    return service.call("accept", {"envelope": env}, nid)


def test_per_bot_webhook_isolation_and_standard_webhooks_signature(tmp_path):
    _m, service, source, transport, now, nid, clu, flyn, tron = _setup_two_bots(tmp_path)
    sec_flyn = _secret(b"flyn-secret")
    sec_tron = _secret(b"tron-secret")

    wh_flyn = source.add_webhook(
        nexus_id=nid,
        endpoint_id=flyn["endpoint_id"],
        url="https://hooks.grok.example/flyn",
        secret=sec_flyn,
        label="flyn",
    )
    wh_tron = source.add_webhook(
        nexus_id=nid,
        endpoint_id=tron["endpoint_id"],
        url="https://hooks.grok.example/tron",
        secret=sec_tron,
        label="tron",
    )
    assert wh_flyn["id"].startswith("wh_")
    assert wh_flyn["expires"] is None
    assert wh_flyn["kind"] == "operator-webhook"
    assert wh_flyn["label"] == "flyn"
    assert "url" not in wh_flyn and "secret" not in wh_flyn

    # Durable webhooks do not expire even 30 days later.
    now[0] += 30 * 86400

    # Message to flyn wakes ONLY flyn's webhook URL.
    accepted = _send(service, nid, clu, flyn, "hello flyn", topic="ops/test")
    source.tick()
    source.tick()
    assert len(transport.calls) == 1
    url, headers, body = transport.calls[0]
    assert url == "https://hooks.grok.example/flyn"
    expected_sig = signature(
        [sec_flyn], headers["webhook-id"], int(headers["webhook-timestamp"]), body
    )
    assert hmac.compare_digest(headers["webhook-signature"], expected_sig)
    parsed = json.loads(body)
    assert parsed["name"] == "message.created"
    assert parsed["data"]["message_id"] == accepted["message_id"]
    assert parsed["data"]["recipient"] == flyn
    assert parsed["data"]["envelope"]["body"] == "hello flyn"

    # Message to tron wakes ONLY tron's webhook URL.
    _send(service, nid, clu, tron, "hello tron")
    source.tick()
    assert len(transport.calls) == 2
    assert transport.calls[1][0] == "https://hooks.grok.example/tron"
    assert wh_tron["id"] == transport.calls[1][1]["X-MCP-Subscription-Id"]


def test_bearer_auth_mode_and_secret_rotation_and_removal_scrubs_disk(tmp_path):
    machine, service, source, transport, now, nid, clu, flyn, _tron = _setup_two_bots(tmp_path)
    sec1 = _secret(b"key-one")
    sec2 = _secret(b"key-two")

    # Standard Webhooks rotation keeps old_secret dual-signed during rotation window.
    wh = source.add_webhook(
        nexus_id=nid,
        endpoint_id=flyn["endpoint_id"],
        url="https://hooks.grok.example/flyn",
        secret=sec1,
        label="flyn",
    )
    source.add_webhook(
        nexus_id=nid,
        endpoint_id=flyn["endpoint_id"],
        url="https://hooks.grok.example/flyn",
        secret=sec2,
        label="flyn",
    )
    _send(service, nid, clu, flyn, "during rotation")
    source.tick()
    _, headers, body = transport.calls[-1]
    sigs = headers["webhook-signature"].split(" ")
    assert len(sigs) == 2
    assert sigs[0] == signature(
        [sec2], headers["webhook-id"], int(headers["webhook-timestamp"]), body
    )
    assert sigs[1] == signature(
        [sec1], headers["webhook-id"], int(headers["webhook-timestamp"]), body
    )

    # Bearer auth mode sends Authorization: Bearer without webhook-signature.
    wh_bearer = source.add_webhook(
        nexus_id=nid,
        endpoint_id=flyn["endpoint_id"],
        url="https://hooks.grok.example/flyn-bearer",
        secret="tok_super_secret_123",
        auth="bearer",
        label="flyn-bearer",
    )
    _send(service, nid, clu, flyn, "bearer ping")
    source.tick()
    source.tick()
    bearer_calls = [c for c in transport.calls if c[0] == "https://hooks.grok.example/flyn-bearer"]
    assert len(bearer_calls) == 1
    assert bearer_calls[0][1]["Authorization"] == "Bearer tok_super_secret_123"
    assert "webhook-signature" not in bearer_calls[0][1]

    # Removing scrubs URL and secret from disk and status never leaks them.
    removed = source.remove_webhook(wh["id"])
    assert removed["status"] == "unsubscribed"
    source.remove_webhook(wh_bearer["id"])
    raw_disk = (machine.root / "events" / "subscriptions.json").read_text()
    assert sec1 not in raw_disk and sec2 not in raw_disk and "tok_super_secret_123" not in raw_disk
    assert "https://hooks.grok.example/flyn" not in raw_disk

    status_text = json.dumps(source.status(nid))
    assert (
        sec1 not in status_text
        and sec2 not in status_text
        and "tok_super_secret_123" not in status_text
    )


def test_webhook_cli_add_list_remove_and_secret_file_permissions(tmp_path, capsys):
    machine, _service, _source, _transport, _now, nid, _clu, flyn, _tron = _setup_two_bots(tmp_path)
    sec = _secret(b"cli-secret")
    secret_file = tmp_path / "flyn.secret"
    secret_file.write_text(sec + "\n")
    secret_file.chmod(0o644)

    # World-readable secret file is refused.
    code = cli_main(
        [
            "webhook",
            "add",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--endpoint",
            flyn["endpoint_id"],
            "--url",
            "https://hooks.grok.example/flyn",
            "--secret-file",
            str(secret_file),
            "--label",
            "flyn",
        ]
    )
    assert code == 1
    capsys.readouterr()

    secret_file.chmod(0o600)
    code = cli_main(
        [
            "webhook",
            "add",
            "--state",
            str(machine.root),
            "--nexus",
            nid,
            "--endpoint",
            flyn["endpoint_id"],
            "--url",
            "https://hooks.grok.example/flyn",
            "--secret-file",
            str(secret_file),
            "--label",
            "flyn",
        ]
    )
    assert code == 0
    added = json.loads(capsys.readouterr().out)
    assert added["id"].startswith("wh_")
    assert added["status"] == "active"
    assert sec not in json.dumps(added)

    code = cli_main(["webhook", "list", "--state", str(machine.root), "--nexus", nid])
    assert code == 0
    listed = json.loads(capsys.readouterr().out)["webhooks"]
    assert len(listed) == 1
    assert listed[0]["id"] == added["id"]
    assert listed[0]["label"] == "flyn"
    assert sec not in json.dumps(listed)

    code = cli_main(["webhook", "remove", "--state", str(machine.root), added["id"]])
    assert code == 0
    removed = json.loads(capsys.readouterr().out)
    assert removed["status"] == "unsubscribed"


def test_webhook_validation_refuses_http_and_bad_secret(tmp_path):
    _m, _s, source, _t, _now, nid, _clu, flyn, _tron = _setup_two_bots(tmp_path)
    with pytest.raises(DeliveryError) as exc:
        source.add_webhook(
            nexus_id=nid,
            endpoint_id=flyn["endpoint_id"],
            url="http://hooks.grok.example/flyn",
            secret=_secret(b"x"),
        )
    assert exc.value.reason == "invalid-request"

    with pytest.raises(DeliveryError) as exc:
        source.add_webhook(
            nexus_id=nid,
            endpoint_id=flyn["endpoint_id"],
            url="https://hooks.grok.example/flyn",
            secret="not-a-whsec-key",
            auth="standard-webhooks",
        )
    assert exc.value.reason == "invalid-request"


def test_webhook_stale_unacked_reminders_bounded_and_stop_on_ack(tmp_path, capsys):
    machine, service, source, transport, now, nid, clu, bot_a, _bot_b = _setup_two_bots(tmp_path)
    sec = "bearer-reminder-token-001"
    wh = source.add_webhook(
        nexus_id=nid,
        endpoint_id=bot_a["endpoint_id"],
        url="https://hooks.example.test/bot-a",
        secret=sec,
        auth="bearer",
        label="bot-a",
        remind_after_seconds=300,
        max_reminders=2,
    )
    assert wh["remind_after_seconds"] == 300
    assert wh["max_reminders"] == 2

    # Send one message to bot_a (accepted_at uses utc_now; align fake clock to real epoch).
    now[0] = time.time()
    mid = _send(service, nid, clu, bot_a, "Needs follow-through")["message_id"]

    # Initial wake fires immediately.
    source.tick()
    assert len(transport.calls) == 1
    first_body = json.loads(transport.calls[0][2].decode())
    assert first_body["eventId"].startswith("evt_")
    assert "reminder" not in first_body["data"]

    # Before remind_after_seconds elapses, no reminder fires.
    now[0] += 290
    source.tick()
    assert len(transport.calls) == 1

    # After 300s unacked, reminder #1 fires.
    now[0] += 20
    source.tick()
    assert len(transport.calls) == 2
    rem1 = json.loads(transport.calls[1][2].decode())
    assert rem1["eventId"].startswith("rem_")
    assert rem1["data"]["reminder"] == 1
    assert rem1["data"]["message_id"] == mid

    # After another 300s unacked, reminder #2 fires.
    now[0] += 305
    source.tick()
    assert len(transport.calls) == 3
    rem2 = json.loads(transport.calls[2][2].decode())
    assert rem2["eventId"].startswith("rem_")
    assert rem2["data"]["reminder"] == 2

    # Bounded at max_reminders=2: no 3rd reminder fires.
    now[0] += 1000
    source.tick()
    assert len(transport.calls) == 3

    # Update reminders via CLI without re-entering secrets: raise max_reminders to 3, then ack.
    code = cli_main(
        [
            "webhook",
            "update",
            "--state",
            str(machine.root),
            wh["id"],
            "--remind-after",
            "120",
            "--max-reminders",
            "3",
        ]
    )
    assert code == 0
    updated = json.loads(capsys.readouterr().out)
    assert updated["remind_after_seconds"] == 120
    assert updated["max_reminders"] == 3
    assert sec not in json.dumps(updated)

    # Acknowledge the message -> no 3rd reminder fires even after advancing clock.
    service.call("acknowledge", {"message_id": mid, "address": bot_a}, nid)
    now[0] += 500
    source.tick()
    assert len(transport.calls) == 3

    # Disable reminders via CLI.
    code = cli_main(
        ["webhook", "update", "--state", str(machine.root), wh["id"], "--disable-reminders"]
    )
    assert code == 0
    disabled = json.loads(capsys.readouterr().out)
    assert disabled["remind_after_seconds"] is None
    assert disabled["max_reminders"] is None

    # Validation refuses out-of-range remind_after_seconds or max_reminders without remind_after.
    with pytest.raises(DeliveryError) as exc:
        source.update_webhook_reminders(wh["id"], remind_after_seconds=10)
    assert exc.value.reason == "invalid-request"
    with pytest.raises(DeliveryError) as exc:
        source.update_webhook_reminders(wh["id"], remind_after_seconds=None, max_reminders=2)
    assert exc.value.reason == "invalid-request"
