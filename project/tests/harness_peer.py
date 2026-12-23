"""Synthetic harness_library peer for Folded tests; never invokes an installed vendor CLI.

The wire-backed modes keep existing service/crash evidence independent of Folded.
They model the contract, and do not qualify the real harness vendor implementation.
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
import sys
import time
from pathlib import Path

__all__ = ("execute",)


def execute(request: dict) -> dict:
    with Path(__file__).with_name("requests.jsonl").open("a") as journal:
        journal.write(json.dumps(request) + "\n")
    target, operation = request.get("target") or {}, request.get("operation")
    sid = target.get("session_id")
    response = {key: request.get(key) for key in ("protocol", "operation", "target", "correlation")}
    response.update(
        status="ok",
        dispatch="not_started",
        evidence=[],
        cleanup="not_needed",
        reason="observed",
        observed_at="2026-11-05T00:00:00Z",
        data={},
        partial=False,
        truncated=False,
    )
    control = Path(__file__).with_name("control.json")
    mode = json.loads(control.read_text()) if control.is_file() else {}
    if mode.get("sleep"):
        time.sleep(mode["sleep"])
    # Provider update: separate dry-run and real replies; a real call may stall past its budget.
    update_mode = mode.get("update") if operation == "update" else None
    if operation == "update" and request.get("max_bytes", 32768) < 8192:
        # The producer's own request validation (35cdf742 _validate_update).
        response.update(status="invalid", reason="invalid-request", target=None, correlation=None)
        return response
    if update_mode and not request.get("dry_run") and update_mode.get("real_sleep"):
        time.sleep(update_mode["real_sleep"])
    if mode.get("stdout_bytes"):
        print("x" * mode["stdout_bytes"], flush=True)
        sys.exit(0)
    if mode.get("invalid"):
        print("{", flush=True)
        sys.exit(0)
    if mode.get("exit"):
        sys.exit(mode["exit"])

    def receipt(native_id="native-item"):
        return {
            "kind": "user-input",
            "source": "vendor-transcript",
            "session_id": sid,
            "native_item_id": native_id,
            "fingerprint": hashlib.sha256(request.get("prompt", "").encode()).hexdigest(),
        }

    def confirm(rows):
        if rows:
            response.update(dispatch="confirmed", evidence=rows)
        elif operation in ("deliver", "reconcile"):
            response.update(
                status="uncertain", dispatch="possible", reason="input-evidence-unresolved"
            )

    try:
        by_operation = mode.get("by_operation") or {}
        keyed = operation + (
            (":dry" if request.get("dry_run") else ":apply") if operation == "worker_trust" else ""
        )
        if update_mode is not None:
            response.update(update_mode["dry" if request.get("dry_run") else "real"])
        elif keyed in by_operation:
            # One controlled reply per operation (and per worker_trust phase).
            response.update(by_operation[keyed])
        elif mode.get("response") is not None:
            response.update(mode["response"])
        elif operation == "sessions" and mode.get("sessions") is not None:
            response["data"] = mode["sessions"]
        elif target["vendor"] == "codex":
            from websockets.exceptions import WebSocketException
            from websockets.sync.client import unix_connect

            try:
                with unix_connect(
                    target["endpoint"][7:],
                    open_timeout=request["timeout_seconds"],
                    close_timeout=0.1,
                ) as ws:
                    sequence = 0

                    def rpc(method, params):
                        nonlocal sequence
                        sequence += 1
                        ws.send(json.dumps({"id": sequence, "method": method, "params": params}))
                        while True:
                            value = json.loads(ws.recv(timeout=request["timeout_seconds"]))
                            if "method" in value and "id" in value:
                                raise RuntimeError("native-approval-required")
                            if value.get("id") == sequence:
                                return value["result"]

                    rpc("initialize", {})
                    ws.send(json.dumps({"method": "initialized"}))
                    if operation == "observe":
                        managed = sid in rpc("thread/loaded/list", {"limit": 100})["data"]
                        response["data"] = dict(
                            exists=True,
                            storage_exists=True,
                            managed=managed,
                            state="running" if managed else "unknown",
                        )
                        response["data"]["storage_exists"] = True
                        if not managed:
                            response.update(
                                status="unavailable", reason="native-session-not-loaded"
                            )
                    else:
                        if operation == "deliver":
                            response["dispatch"] = "possible"
                            rpc(
                                "thread/queue/add",
                                {
                                    "threadId": sid,
                                    "clientUserMessageId": request["correlation"],
                                    "input": [
                                        {
                                            "type": "text",
                                            "text": request["prompt"],
                                            "text_elements": [],
                                        }
                                    ],
                                },
                            )
                        cursor, found = None, []
                        for _ in range(8):
                            page = rpc(
                                "thread/items/list",
                                {
                                    "threadId": sid,
                                    "sortDirection": "desc",
                                    "limit": 100,
                                    "cursor": cursor,
                                },
                            )
                            for row in page.get("data", []):
                                item = row.get("item", {})
                                if item.get("type") == "userMessage" and any(
                                    c.get("text") == request.get("prompt")
                                    for c in item.get("content", [])
                                ):
                                    found.append(receipt(item["id"]))
                            cursor = page.get("nextCursor")
                            if found or not cursor:
                                break
                        confirm(found)
            except WebSocketException as exc:
                raise RuntimeError("codex-websocket-error") from exc
        else:
            root = Path(os.environ["CLAUDE_CONFIG_DIR"])
            state = json.loads((root / "fake-state.json").read_text())
            if state.get("agents_error"):
                raise RuntimeError("native-roster-unavailable")
            rows = [row for row in state["agents"] if row.get("sessionId") == sid]
            row = rows[0] if len(rows) == 1 else {}
            identity = {
                "native_id": row.get("id"),
                "start_identity": str(row.get("startedAt")) if row.get("startedAt") else None,
            }
            paths = list((root / "projects").glob("*/" + sid + ".jsonl"))
            if {"expected_identity", "require_existing_identity"} & set(request):
                # The shared same-session path takes the exact UUID only; old guards are invalid.
                response.update(status="invalid", reason="invalid-request")
            elif operation == "observe" and not (row or paths):
                response.update(status="unavailable", reason="unknown-session")
                response["data"] = {"exists": False}
            elif operation == "observe":
                response["data"] = dict(
                    exists=bool(row or paths),
                    managed=bool(row.get("pid")),
                    cwd=row.get("cwd"),
                    name=row.get("name"),
                    pid=row.get("pid"),
                    state="running" if row.get("pid") else "saved",
                    **identity,
                )
            else:
                if operation == "deliver":
                    if not row or not paths:
                        raise RuntimeError("native-identity-unavailable")
                    if not row.get("pid"):
                        raise RuntimeError("native-resumption-required")
                    registry = json.loads(
                        (root / "sessions" / (str(row["pid"]) + ".json")).read_text()
                    )
                    if registry.get("sessionId") != sid:
                        raise RuntimeError("native-identity-mismatch")
                    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
                        stream.settimeout(request["timeout_seconds"])
                        stream.connect(registry["messagingSocketPath"])
                        response["dispatch"] = "possible"
                        stream.sendall(
                            (
                                json.dumps(
                                    {
                                        "type": "user",
                                        "message": {"role": "user", "content": request["prompt"]},
                                    }
                                )
                                + "\n"
                            ).encode()
                        )
                found = []
                for path in paths:
                    for line in path.read_text().splitlines():
                        item = json.loads(line)
                        if item.get("type") == "user" and item.get("message", {}).get(
                            "content"
                        ) == request.get("prompt"):
                            found.append(receipt(item.get("uuid")))
                confirm(found)
    except (OSError, ValueError, KeyError, RuntimeError):
        if response["dispatch"] == "not_started":
            response.update(status="unavailable", reason="native-resumption-required")
        else:
            response.update(
                status="uncertain", dispatch="possible", reason="native-input-unresolved"
            )
    scope = request.get("scope")
    if scope is not None and mode.get("scope_states") is not None:
        # Model a scoped reply from the exact sent targets; modes plant one defect each.
        targets = scope["targets"]
        states = mode["scope_states"]
        members = [
            {"target": t, "state": states[i % len(states)], "reason": None, "cleanup": "ok"}
            for i, t in enumerate(targets)
        ]
        if mode.get("swap_members") and len(members) > 1:
            members[0], members[1] = members[1], members[0]
        if mode.get("short_members"):
            members = members[:-1]
        seen = {member["state"] for member in members}
        default = True if seen == {"idle"} else (False if "executing" in seen else None)
        encoded = json.dumps(targets, sort_keys=True, separators=(",", ":")).encode()
        response["data"]["scope"] = {
            "digest": "0" * 64 if mode.get("bad_digest") else hashlib.sha256(encoded).hexdigest(),
            "requested": len(targets),
            "observed": len(members),
            "quiescent": mode.get("quiescent", default),
            "members": members,
        }
        if mode.get("limit_summary"):
            response["data"]["scope"].update(members=[], quiescent=None)
            response.update(status="unavailable", partial=True, truncated=True)
    if mode.get("pad_data"):
        response["data"]["pad"] = "x" * 20000
    while (
        not mode.get("ignore_max_bytes")
        and len(json.dumps(response).encode()) > request.get("max_bytes", 32768)
        and response.get("data", {}).get("pad")
    ):
        response["data"]["pad"] = response["data"]["pad"][: len(response["data"]["pad"]) // 2]
    if mode.get("echo_target"):
        response["target"] = {"vendor": "claude"}
    if mode.get("wrong_correlation"):
        response["correlation"] = "another-attempt"
    if mode.get("wrong_endpoint"):
        response["target"] = {**target, "endpoint": "unix:///another.sock"}
    if mode.get("wrong_target"):
        response["target"] = {"vendor": target["vendor"], "session_id": "wrong"}
    while (
        not mode.get("ignore_max_bytes")
        and len(json.dumps(response).encode()) > request.get("max_bytes", 32768)
        and response.get("data", {}).get("text")
    ):
        text = response["data"]["text"]
        response["data"]["text"] = text[max(1, len(text) // 4) :]
        response["truncated"] = True
    if any(
        mode.get(key)
        for key in ("stderr_after_response", "hold_after_response", "exit_after_response")
    ):
        print(json.dumps(response, ensure_ascii=False, separators=(",", ":")), flush=True)
        if mode.get("stderr_after_response"):
            print("SYNTHETIC-PRIVATE-OUTPUT" * 1000, file=sys.stderr, flush=True)
        if mode.get("hold_after_response"):
            time.sleep(mode["hold_after_response"])
        if mode.get("exit_after_response"):
            sys.exit(mode["exit_after_response"])
        sys.exit(0)
    return response
