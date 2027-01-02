"""One machine service: hosted nexuses, satellite execution, launcher and MCP."""

from __future__ import annotations

import asyncio
import logging
import math
import sqlite3
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import uvicorn
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route

from folded.client import (
    LAUNCH_REPLY_TIMEOUT,
    NAME_DRAWS,
    WORKER_NAME_RPC_TIMEOUT,
    Client,
    RpcUnavailable,
    control_reply_lost,
    rpc,
    update_reply_lost,
)
from folded.events import EventSource
from folded.logs import BoundedLogManager
from folded.machine import Machine, server_url
from folded.model import (
    MAX_ATTACHMENT_BYTES,
    MAX_ATTACHMENTS_PER_MESSAGE,
    MAX_MESSAGE_ATTACHMENT_BYTES,
    UPDATABLE_HARNESSES,
    Coordinator,
    DeliveryError,
    Envelope,
    MessageTooLarge,
    Thread,
    _Room,
    address,
    canonical,
    identifier,
    retention_cutoff,
    utc_now,
)
from folded.native import (
    AGY_DELIVERY_BUDGET,
    MESSAGE_ARRAY_BYTES,
    NATIVE_BUDGET,
    POSTURE_FIELDS,
    Native,
    NativeResult,
    NotStarted,
    TrustUncertain,
    control_failure,
    evidence_failure,
    is_handle,
)
from folded.vendor import (
    ADOPTION_WAIT,
    CLEANUP_MARGIN,
    CONTROL_DEFAULT_TIMEOUT,
    CONTROL_MAX_TIMEOUT,
    CONTROL_OPERATIONS,
    EVIDENCE_DEFAULT_TIMEOUT,
    EVIDENCE_MAX_TIMEOUT,
    EVIDENCE_MIN_BYTES,
    LOOKUP_WAIT,
    MAX_RESPONSE,
    RENAME_DEFAULT_TIMEOUT,
    RENAME_MAX_TIMEOUT,
    UPDATE_DEFAULT_TIMEOUT,
    UPDATE_DRY_DEFAULT_TIMEOUT,
    UPDATE_DRY_MAX_TIMEOUT,
    UPDATE_MAX_TIMEOUT,
    HarnessFailure,
    control_deadline,
    control_may_mutate,
    evidence_deadline,
    rename_deadline,
    update_deadline,
)

logger = logging.getLogger("folded")

DISCOVER_FIELDS = frozenset(
    {"query", "state", "sort", "descending", "since", "until", "cursor", "limit", "max_bytes"}
)
CONTROL_FIELDS = frozenset(
    {
        "operation",
        "timeout_seconds",
        "max_bytes",
        "allow_interactive",
        "model",
        "effort",
        "execution_mode",
        "compaction",
    }
)
CANCEL_FIELDS = frozenset({"timeout_seconds", "max_bytes"})

# Read-only lifecycle evidence: nexus-host operation -> destination operation -> Harness operation.
EVIDENCE_HOST = {
    "session.activity": "native.activity",
    "session.quiescence": "native.quiescence",
    "machine.inventory": "native.inventory",
    "maintenance.release_check": "native.release_check",
    "maintenance.plan": "native.maintenance_plan",
}
EVIDENCE_HARNESS = {
    "native.activity": "activity",
    "native.quiescence": "quiescence",
    "native.inventory": "inventory",
    "native.release_check": "release_check",
    "native.maintenance_plan": "maintenance_plan",
}
EVIDENCE_COMMON = frozenset({"timeout_seconds", "max_bytes"})
EVIDENCE_FIELDS = {
    "session.activity": EVIDENCE_COMMON | {"value"},
    "session.quiescence": EVIDENCE_COMMON | {"participants", "registered", "machine_id"},
    "machine.inventory": EVIDENCE_COMMON | {"machine_id", "harness", "limit"},
    "maintenance.release_check": EVIDENCE_COMMON | {"machine_id", "harness", "components"},
    "maintenance.plan": EVIDENCE_COMMON
    | {"machine_id", "harness", "components", "participants", "registered"},
}
EVIDENCE_NATIVE_FIELDS = {
    "native.activity": EVIDENCE_COMMON | {"address"},
    "native.quiescence": EVIDENCE_COMMON | {"members"},
    "native.inventory": EVIDENCE_COMMON | {"harness", "limit"},
    "native.release_check": EVIDENCE_COMMON | {"harness", "components"},
    "native.maintenance_plan": EVIDENCE_COMMON | {"harness", "components", "members"},
}
COMPONENTS = ("cli", "daemon", "desktop")
# Provider CLI updates: one machine and one provider per call, the CLI component only.
UPDATE_FIELDS = frozenset(
    {"timeout_seconds", "max_bytes", "harness", "components", "dry_run", "expected_executable"}
)
PREPARE_FIELDS = frozenset(
    {"sender", "to", "body", "topic", "reply_to", "nonce", "sent_at", "attachments"}
)
HISTORY_FIELDS = frozenset({"to", "topic", "prefix", "after", "limit"})
NATIVE_EXECUTE_OPERATIONS = frozenset(
    {
        "native.resolve",
        "native.rename",
        "native.limits",
        "native.probe",
        "native.observe",
        "native.trace",
        "native.snapshot",
        "native.cancel",
        "native.control",
        "native.reconcile",
        "native.deliver",
    }
)
UPDATE_SUMMARY_ROW = (
    "component",
    "attempted",
    "outcome",
    "version_change",
    "restoration",
    "reason",
)
# The dry-run preflight of a real update needs only one CLI row; bound what it may return.
UPDATE_PREFLIGHT_BYTES = 32768
SCOPE_LIMIT = 50
# Seconds of reconciliation a dispatcher tick may admit after its delivery pass. An admitted
# reconciliation finishes within its own deadline; none starts once the budget is spent.
RECONCILE_BUDGET = 5.0
# A just-sent attempt whose receipt was unconfirmed gets one priority reconciliation
# this long after sending, ahead of the backlog rotation.
FRESH_RECEIPT_DELAY = 2.0
# Seconds between rolling message-deletion sweeps per hosted nexus (once per day).
RETENTION_INTERVAL = 86400.0
# Bytes reserved beyond the measured identity fields for the destination's own result fields.
WRAPPER_SLACK = 512


def cli_route(result: dict) -> str | None:
    """The executable of the one planned CLI row of an ok dry run, else None."""
    if result.get("status") != "ok":
        return None
    rows = ((result.get("data") or {}).get("update") or {}).get("rows")
    if not isinstance(rows, list) or len(rows) != 1:
        return None
    row = rows[0]
    if (
        not isinstance(row, dict)
        or row.get("component") != "cli"
        or row.get("outcome") != "planned"
    ):
        return None
    argv = (row.get("route") or {}).get("argv")
    if not isinstance(argv, list) or not argv or not isinstance(argv[0], str):
        return None
    return argv[0]


def preflight_projection(result: dict) -> dict:
    """What a real update reports about its own dry run: compact, never the whole reply."""
    rows = []
    for row in ((result.get("data") or {}).get("update") or {}).get("rows") or []:
        if not isinstance(row, dict):
            continue
        before = row.get("before") if isinstance(row.get("before"), dict) else {}
        argv = (row.get("route") or {}).get("argv") if isinstance(row.get("route"), dict) else None
        rows.append(
            {
                "component": row.get("component"),
                "outcome": row.get("outcome"),
                "argv": argv if isinstance(argv, list) else None,
                "installed_version": before.get("installed_version"),
                "executable": before.get("executable"),
                "reason": row.get("reason"),
            }
        )
    return {"status": result.get("status"), "reason": result.get("reason"), "rows": rows}


def _require(args: dict, *keys: str) -> None:
    for key in keys:
        if key not in args:
            raise DeliveryError("invalid-request", f"Missing required field: {key}")


def bounded_update(out: dict, cap: int) -> dict:
    """Keep the whole reply when it fits; otherwise a fixed summary that still says whether
    the updater was attempted, and never an empty success."""
    if len(canonical(out).encode()) <= cap:
        return out
    rows = ((out.get("data") or {}).get("update") or {}).get("rows") or []
    summary = [
        {key: row.get(key) for key in UPDATE_SUMMARY_ROW} for row in rows if isinstance(row, dict)
    ]
    attempted = out.get("dispatch") == "possible" or any(row.get("attempted") for row in summary)
    reduced = {
        key: out.get(key)
        for key in (
            "operation",
            "machine_id",
            "nexus_id",
            "harness",
            "observed_at",
            "consumer_process",
        )
    }
    reduced.update(
        status="uncertain" if attempted else "unavailable",
        dispatch=out.get("dispatch", "not_started"),
        cleanup=out.get("cleanup", "unknown"),
        reason="folded-response-limit",
        data={"update": {"rows": summary}},
        partial=True,
        truncated=True,
        evidence=[],
        attempted_any=attempted,
    )
    if "preflight" in out:
        reduced["preflight"] = {
            "status": out["preflight"].get("status"),
            "reason": out["preflight"].get("reason"),
            "rows": [],
        }
    if len(canonical(reduced).encode()) > cap:
        # Terminal form: only Folded's own identity, fixed vocabulary and the attempt flag.
        reduced = {key: out.get(key) for key in ("operation", "machine_id", "nexus_id", "harness")}
        reduced.update(
            status="uncertain" if attempted else "unavailable",
            dispatch="possible" if out.get("dispatch") == "possible" else "not_started",
            cleanup="unknown",
            reason="folded-response-limit",
            data={},
            partial=True,
            truncated=True,
            evidence=[],
            observed_at=None,
            consumer_process=None,
            attempted_any=attempted,
        )
    return reduced


def naming(
    outcome: str,
    *,
    requested_name: str | None = None,
    post_check: str = "not-run",
    result: dict | None = None,
    conflicts: list | None = None,
) -> dict:
    """The native_name outcome object; outcome describes the native operation, post_check
    whether the registry still names the same handle after it."""
    value: dict[str, Any] = {
        "outcome": outcome,
        "requested_name": requested_name,
        "post_check": post_check,
        "result": result,
    }
    if conflicts is not None:
        value["conflicts"] = conflicts
    return value


def folded_guide() -> str:
    return files("folded").joinpath("guide.md").read_text(encoding="utf-8")


# Seconds uvicorn waits for open connections after the first exit signal before cancelling them;
# the lifespan drain of the in-progress dispatcher and event ticks runs after it.
SHUTDOWN_GRACE = 3
# Cap on waiting for already-admitted operations after the first exit signal, with listeners still
# open so each replies over its own connection. Lifespan then waits for the dispatcher and
# event callback without releasing machine custody. A service manager may stop the process
# before a long operation drains, in which case restart follows the existing lost-reply rules.
ADMITTED_DRAIN = 40
# A long AGY resume may occupy its session's delivery lane without stalling the dispatcher.
# Work beyond these lanes stays pending in the existing inbox, without an executor reservation.
AGY_DELIVERY_SLOTS = 4
# Whether to back off pending mail and the exact attempt to revisit for a fresh receipt.
DeliveryProgress = tuple[bool, str | None]
# Operations that still answer while stopping: each reads only local stores, with no durable
# write, Harness process, native call or node RPC. Every other operation refuses with
# service-stopping at the entry gate, before any side effect. Nothing else raises that reason, so a
# caller may record such a refusal as not sent; the node's pre-input nested calls (lookup, status)
# are in this set, which keeps a node from relaying the refusal after native input.
STOPPING_ALLOWED = frozenset(
    {
        "health",
        "nexus.list",
        "lookup",
        "participants",
        "rooms",
        "members",
        "status",
        "inbox",
        "history",
        "topics",
    }
)


# Depth > 0 marks a call running inside an admitted operation on this thread.
_ADMISSION = threading.local()


class StoppingServer(uvicorn.Server):
    """Stop starting new work at the first exit signal, before uvicorn's connection wait."""

    def __init__(self, config: uvicorn.Config, service: Service) -> None:
        super().__init__(config)
        self.service = service

    def handle_exit(self, sig: int, frame: Any) -> None:
        # Event.set takes a non-reentrant lock that this thread may already hold (the lifespan sets
        # the flag too); is_set takes none, so a second signal never blocks here.
        if not self.service.stopping.is_set():
            self.service.stopping.set()
        super().handle_exit(sig, frame)

    async def shutdown(self, sockets: list | None = None) -> None:
        # Any exit path (should_exit without a signal included) closes the gate before draining.
        self.service.stopping.set()
        self.service.notify_inbox_waiters()
        end = time.monotonic() + ADMITTED_DRAIN
        while self.service.admitted() and not self.force_exit and time.monotonic() < end:
            await asyncio.sleep(0.1)
        remaining = self.service.admitted()
        if remaining:
            logger.error(
                "Admitted operations still running after the %s s drain cap; they end with the "
                "process and their callers keep lost-reply handling: %s",
                ADMITTED_DRAIN,
                remaining,
            )
        await super().shutdown(sockets=sockets)


# The fields a registered worker start accepts.
WORKER_START_FIELDS = frozenset(
    {"harness", "cwd", "route", "prompt", "machine_id", "name", "project", "register"}
    | set(POSTURE_FIELDS)
)
# Failures a store write may raise after a launch ran; they never hide its receipt.
POST_LAUNCH_STORAGE = (sqlite3.Error, OSError)


def kept_trust(trust: dict | None) -> str:
    """A refusal's account of a verified trust write that stays in effect: its full receipt,
    since nothing else retains it once the start is refused."""
    if not trust or trust.get("state") != "applied":
        return ""
    return (
        "; the workspace trust write was applied and is kept (plan_sha256 "
        f"{trust.get('plan_sha256')}, correlation {trust.get('correlation')}, receipt "
        f"{trust.get('receipt')})"
    )


def trust_of(exc: Exception) -> dict:
    """The trust receipt a launch failure carries after its trust step, if any."""
    trust = getattr(exc, "trust", None)
    return {"trust": trust} if trust is not None else {}


class Service:
    def __init__(self, machine: Machine, native: Native | None = None) -> None:
        self.machine = machine
        self.native = native or Native(machine)
        self.stopping = threading.Event()
        self._admitted: dict[str, int] = {}
        self._admission_lock = threading.Lock()
        self.events = EventSource(machine)
        self._waiting: dict[tuple, tuple[float, float]] = {}
        self._reconcile_cursor: tuple | None = None
        self._fresh: dict[tuple, float] = {}
        self._fresh_leads = False
        self._agy_executor = ThreadPoolExecutor(
            max_workers=AGY_DELIVERY_SLOTS, thread_name_prefix="folded-agy"
        )
        self._agy_deliveries: dict[Thread, tuple[str, Future[DeliveryProgress | None]]] = {}
        self._clock = time.monotonic
        self._wall_clock = lambda: datetime.now(UTC)
        self._retention_next: dict[str, float] = {}
        self._last_sweep: dict[str, dict[str, Any]] = {}
        self._machine_retention_next: float = 0.0
        self._machine_last_sweep: dict[str, Any] | None = None
        self._notified_approvals: set[tuple[str, str, str]] = set()
        self._active_agy_approvals: set[tuple[str, str]] = set()
        self._satellite_agy_approvals: dict[tuple[str, str], Thread] = {}
        self._approval_probe_next: dict[tuple[str, str], float] = {}
        self._inbox_cond = threading.Condition()
        self._inbox_waiters = 0
        self.log_manager: BoundedLogManager | None = None

    def notify_inbox_waiters(self) -> None:
        """Wake any blocking coordinator inbox.wait callers on mail arrival or shutdown."""
        with self._inbox_cond:
            self._inbox_cond.notify_all()

    @staticmethod
    def _wait_timeout(args: dict) -> float:
        raw = args.get("timeout_seconds", 30.0)
        if type(raw) not in {int, float} or not math.isfinite(raw) or not 0.1 <= raw <= 60.0:
            raise DeliveryError(
                "invalid-request", "inbox.wait timeout_seconds must be a number in 0.1..60"
            )
        return float(raw)

    def _inbox_wait(self, store: Any, coord: Coordinator, timeout: float) -> dict[str, Any]:
        # Validate registration and return immediately if pending mail is already waiting.
        pending = store.inbox(coord, limit=100)
        if pending:
            return {"state": "ready", "pending_count": len(pending)}
        if self.stopping.is_set():
            return {"state": "stopping", "pending_count": 0}
        with self._inbox_cond:
            if self._inbox_waiters >= 64:
                raise DeliveryError("unavailable", "Too many concurrent inbox waiters")
            self._inbox_waiters += 1
        try:
            deadline = time.monotonic() + timeout
            while True:
                if self.stopping.is_set():
                    return {"state": "stopping", "pending_count": 0}
                pending = store.inbox(coord, limit=100)
                if pending:
                    return {"state": "ready", "pending_count": len(pending)}
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {"state": "timeout", "pending_count": 0}
                with self._inbox_cond:
                    if self.stopping.is_set():
                        return {"state": "stopping", "pending_count": 0}
                    self._inbox_cond.wait(timeout=min(remaining, 2.0))
        finally:
            with self._inbox_cond:
                self._inbox_waiters -= 1

    def _nexus_info(self, row: dict) -> dict:
        label = self.machine.store(row["id"]).info()["name"] if row["path"] else row["name"]
        return {
            "nexus_id": row["id"],
            "name": label,
            "url": row["url"],
            "host_machine_id": row["host_machine"],
            "hosted": row["path"] is not None,
        }

    def _host_call(
        self, nexus_id: str, operation: str, arguments: dict, *, deadline: float | None = None
    ) -> Any:
        row = self.machine.nexus(nexus_id)
        return (
            self.call(operation, arguments, nexus_id)
            if row["path"]
            else rpc(
                row["url"],
                operation,
                arguments,
                nexus_id,
                timeout=max(0.001, deadline - time.monotonic()) if deadline else 30,
            )
        )

    def _node(
        self,
        nexus_id: str,
        thread: Thread,
        operation: str,
        arguments: dict,
        *,
        deadline: float | None = None,
    ) -> dict:
        args = {"address": thread.as_dict(), **arguments}
        if deadline is not None and operation in {
            "native.observe",
            "native.trace",
            "native.snapshot",
        }:
            remaining = deadline - time.monotonic()
            if remaining < 1.1:
                return {
                    "status": "unavailable",
                    "reason": "diagnostic-deadline",
                    "data": {},
                    "partial": True,
                    "truncated": False,
                }
            args["timeout_seconds"] = min(NATIVE_BUDGET, remaining)
        if thread.machine_id == self.machine.machine_id:
            return self.call(operation, args, nexus_id)
        if operation == "native.rename":
            try:
                return rpc(
                    self.machine.node(nexus_id, thread.machine_id),
                    operation,
                    args,
                    nexus_id,
                    timeout=rename_deadline(args["timeout_seconds"]) + 5,
                )
            except RpcUnavailable as exc:
                # A lost reply after a possible send may follow an applied rename; never repeat.
                return naming(
                    "uncertain" if exc.may_have_sent else "failed",
                    result=control_failure(
                        HarnessFailure(
                            "rename-reply-lost" if exc.may_have_sent else exc.reason,
                            possible=exc.may_have_sent,
                        )
                    ),
                    post_check="unknown" if exc.may_have_sent else "not-run",
                )
        if operation == "native.cancel":
            try:
                return rpc(
                    self.machine.node(nexus_id, thread.machine_id),
                    operation,
                    args,
                    nexus_id,
                    timeout=control_deadline(args["timeout_seconds"]) + 5,
                )
            except RpcUnavailable as exc:
                possible = exc.may_have_sent
                return control_reply_lost(
                    "cancel",
                    "cancel-reply-lost" if possible else exc.reason,
                    possible=possible,
                    address=thread.as_dict(),
                    nexus_id=nexus_id,
                )
        if operation == "native.control":
            try:
                return rpc(
                    self.machine.node(nexus_id, thread.machine_id),
                    operation,
                    args,
                    nexus_id,
                    timeout=control_deadline(args["timeout_seconds"]) + 5,
                )
            except RpcUnavailable as exc:
                # A lost reply after a possible send may follow an applied control; never
                # repeat it, and say so rather than reporting an ordinary failure.
                possible = exc.may_have_sent and control_may_mutate(
                    thread.harness, args["operation"]
                )
                return control_reply_lost(
                    args["operation"],
                    "control-reply-lost" if exc.may_have_sent else exc.reason,
                    possible=possible,
                    address=thread.as_dict(),
                    nexus_id=nexus_id,
                )
        reply_timeout = 30
        if operation == "native.deliver" and thread.harness in {"agy", "grok"}:
            reply_timeout = LOOKUP_WAIT + AGY_DELIVERY_BUDGET + CLEANUP_MARGIN
        return rpc(
            self.machine.node(nexus_id, thread.machine_id),
            operation,
            args,
            nexus_id,
            timeout=max(0.001, deadline - time.monotonic()) if deadline else reply_timeout,
        )

    @staticmethod
    def _control_options(args: dict, harness: str, allowed: frozenset) -> tuple[str, dict, float]:
        """Shape checks mirroring Harness's field admission; Harness owns the values."""
        if set(args) - allowed:
            raise DeliveryError("invalid-request", "Unknown control field")
        operation = args.get("operation")
        if operation not in CONTROL_OPERATIONS:
            raise DeliveryError("invalid-request", "Unknown control operation")
        limit = CONTROL_MAX_TIMEOUT.get(operation, 25.0)
        timeout = args.get("timeout_seconds", CONTROL_DEFAULT_TIMEOUT.get(operation, 10.0))
        if type(timeout) not in {int, float} or not 0.1 <= timeout <= limit:
            raise DeliveryError(
                "invalid-request", f"Control timeout_seconds must be 0.1..{limit:g} for {operation}"
            )
        max_bytes = args.get("max_bytes", 32768)
        if type(max_bytes) is not int or not 8192 <= max_bytes <= MAX_RESPONSE:
            raise DeliveryError("invalid-request", "Control max_bytes must be 8192..262144")
        options: dict[str, Any] = {"max_bytes": max_bytes}
        if "allow_interactive" in args:
            if type(args["allow_interactive"]) is not bool or harness != "claude":
                raise DeliveryError(
                    "invalid-request", "allow_interactive is a boolean for Claude targets only"
                )
            options["allow_interactive"] = args["allow_interactive"]
        if "execution_mode" in args:
            if operation != "settings_update":
                raise DeliveryError("invalid-request", "execution_mode belongs to settings_update")
            if harness != "agy" or args["execution_mode"] != "auto":
                raise DeliveryError(
                    "invalid-request", 'execution_mode is "auto" for agy targets only'
                )
        settings = {key: args[key] for key in ("model", "effort", "execution_mode") if key in args}
        if operation == "settings_update":
            if not settings or any(not isinstance(v, str) for v in settings.values()):
                raise DeliveryError(
                    "invalid-request",
                    "settings_update needs a model, effort and/or agy execution_mode string",
                )
            options.update(settings)
        elif settings:
            raise DeliveryError("invalid-request", "model and effort belong to settings_update")
        if operation == "compact_status":
            keys = {"turn_id", "item_id"} if harness == "codex" else {"boundary_id"}
            receipt = args.get("compaction")
            if (
                not isinstance(receipt, dict)
                or set(receipt) != keys
                or any(not isinstance(v, str) for v in receipt.values())
            ):
                raise DeliveryError(
                    "invalid-request",
                    "compact_status needs compaction with exactly " + ", ".join(sorted(keys)),
                )
            options["compaction"] = receipt
        elif "compaction" in args:
            raise DeliveryError("invalid-request", "compaction belongs to compact_status")
        return operation, options, timeout

    @staticmethod
    def _cancel_options(args: dict, allowed: frozenset) -> tuple[float, int]:
        if set(args) - allowed:
            raise DeliveryError("invalid-request", "Unknown cancel field")
        timeout = args.get("timeout_seconds", 10.0)
        if type(timeout) not in {int, float} or not 0.1 <= timeout <= 25.0:
            raise DeliveryError("invalid-request", "Cancel timeout_seconds must be 0.1..25")
        max_bytes = args.get("max_bytes", 32768)
        if type(max_bytes) is not int or not 8192 <= max_bytes <= MAX_RESPONSE:
            raise DeliveryError("invalid-request", "Cancel max_bytes must be 8192..262144")
        return float(timeout), max_bytes

    @staticmethod
    def _diagnostic_options(args: dict) -> dict:
        max_bytes, limit = args.get("max_bytes", 32768), args.get("limit", 100)
        if type(max_bytes) is not int or not 1024 <= max_bytes <= 262144:
            raise DeliveryError("invalid-request", "Diagnostic byte limit must be 1024..262144")
        if type(limit) is not int or not 1 <= limit <= 500:
            raise DeliveryError("invalid-request", "Diagnostic event/session limit must be 1..500")
        return {"max_bytes": max_bytes, "limit": limit}

    @staticmethod
    def _snapshot_options(args: dict) -> dict:
        allow_attach = args.get("allow_attach", False)
        rows, cols = args.get("rows", 40), args.get("cols", 132)
        if type(allow_attach) is not bool or type(rows) is not int or type(cols) is not int:
            raise DeliveryError(
                "invalid-request", "Snapshot attach is boolean; dimensions are integers"
            )
        if not 10 <= rows <= 200 or not 20 <= cols <= 500:
            raise DeliveryError("invalid-request", "Snapshot rows must be 10..200 and cols 20..500")
        return {"allow_attach": allow_attach, "rows": rows, "cols": cols}

    @staticmethod
    def _fit_prefix(
        result: dict, container: dict, key: str, items: list, cap: int, *, tail: bool = False
    ) -> None:
        """Keep the longest prefix (or tail) of items whose canonical wrapper fits in cap."""
        lo, hi = 0, len(items)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            container[key] = items[-mid:] if tail else items[:mid]
            if len(canonical(result).encode()) <= cap:
                lo = mid
            else:
                hi = mid - 1
        container[key] = items[-lo:] if (tail and lo) else items[:lo]

    @staticmethod
    def _bounded_diagnostic(result: dict, cap: int, limit: int = 500) -> dict:
        # Bound the entire public wrapper, not just the vendor's inner data.
        result = dict(result)
        data = result.get("data", {})
        if isinstance(data.get("records"), list) and len(data["records"]) > limit:
            data = {**data, "records": data["records"][-limit:]}
            result["data"] = data
            result["truncated"] = True
        if len(canonical(result).encode()) > cap:
            result["truncated"] = True
            if result.get("sessions"):
                Service._fit_prefix(result, result, "sessions", result["sessions"], cap)
            elif data.get("records"):
                data = dict(data)
                result["data"] = data
                Service._fit_prefix(result, data, "records", data["records"], cap, tail=True)
        while len(canonical(result).encode()) > cap:
            result["truncated"] = True
            if data.get("text"):
                cut = max(1, len(data["text"]) // 4)
                data["text"] = data["text"][cut:]
                if isinstance(data.get("style"), list):
                    # Keep the newest text and re-base its style runs onto what remains.
                    data["style"] = [
                        [max(0, run[0] - cut), run[1] - cut, *run[2:]]
                        for run in data["style"]
                        if isinstance(run, list) and len(run) == 4 and run[1] > cut
                    ]
            else:
                result = {
                    "status": "unavailable",
                    "reason": "diagnostic-response-limit",
                    "data": {},
                    "partial": True,
                    "truncated": True,
                }
        return result

    @staticmethod
    def _evidence_options(args: dict, allowed: frozenset) -> dict:
        """Shape checks for the evidence operations; Harness owns observation semantics."""
        unknown = set(args) - allowed
        if unknown:
            raise DeliveryError(
                "invalid-request", "Unknown evidence fields: " + ", ".join(sorted(unknown))
            )
        timeout = args.get("timeout_seconds", EVIDENCE_DEFAULT_TIMEOUT)
        if type(timeout) not in {int, float} or not 0.1 <= timeout <= EVIDENCE_MAX_TIMEOUT:
            raise DeliveryError("invalid-request", "Evidence timeout_seconds must be 0.1..25")
        max_bytes = args.get("max_bytes", 32768)
        if type(max_bytes) is not int or not EVIDENCE_MIN_BYTES <= max_bytes <= MAX_RESPONSE:
            raise DeliveryError("invalid-request", "Evidence max_bytes must be 8192..262144")
        options: dict[str, Any] = {"timeout_seconds": float(timeout), "max_bytes": max_bytes}
        if args.get("harness") is not None:
            if args["harness"] not in {"claude", "codex", "agy", "grok"}:
                raise DeliveryError(
                    "invalid-request", "Evidence harness is claude, codex, agy or grok"
                )
            options["harness"] = args["harness"]
        if args.get("components") is not None:
            components = args["components"]
            if (
                not isinstance(components, list)
                or not components
                or len(set(components)) != len(components)
                or any(item not in COMPONENTS for item in components)
            ):
                raise DeliveryError(
                    "invalid-request",
                    "components is a nonempty unique list of cli, daemon, desktop",
                )
            options["components"] = components
        if "limit" in allowed:
            limit = args.get("limit", 100)
            if type(limit) is not int or not 1 <= limit <= 500:
                raise DeliveryError("invalid-request", "Inventory limit must be 1..500")
            options["limit"] = limit
        return options

    @staticmethod
    def _update_options(args: dict, allowed: frozenset) -> dict:
        """Every refusal a provider update has before any Harness process: CLI only, an
        explicit dry_run, and an absolute pinned executable for a real update."""
        unknown = set(args) - allowed
        if unknown:
            raise DeliveryError(
                "invalid-request", "Unknown update fields: " + ", ".join(sorted(unknown))
            )
        if args.get("harness") not in UPDATABLE_HARNESSES:
            raise DeliveryError(
                "invalid-request", "An update needs harness claude, codex, agy or grok"
            )
        components = args.get("components")
        if components is not None and components != ["cli"]:
            raise DeliveryError(
                "component-unqualified",
                "Only the CLI component is qualified for Folded updates; daemon and desktop refuse",
            )
        dry_run = args.get("dry_run")
        if type(dry_run) is not bool:
            raise DeliveryError("invalid-request", "dry_run is required: true or false")
        maximum = UPDATE_DRY_MAX_TIMEOUT if dry_run else UPDATE_MAX_TIMEOUT
        timeout = args.get(
            "timeout_seconds", UPDATE_DRY_DEFAULT_TIMEOUT if dry_run else UPDATE_DEFAULT_TIMEOUT
        )
        if type(timeout) not in {int, float} or not 0.1 <= timeout <= maximum:
            raise DeliveryError(
                "invalid-request", f"Update timeout_seconds must be 0.1..{maximum:g}"
            )
        max_bytes = args.get("max_bytes", 32768)
        if type(max_bytes) is not int or not EVIDENCE_MIN_BYTES <= max_bytes <= MAX_RESPONSE:
            raise DeliveryError("invalid-request", "Update max_bytes must be 8192..262144")
        executable = args.get("expected_executable")
        if executable is not None and (
            not isinstance(executable, str)
            or "\x00" in executable
            or not executable.startswith("/")
            or len(executable) > 4096
        ):
            raise DeliveryError(
                "invalid-request", "expected_executable is an absolute path without NUL"
            )
        if not dry_run and executable is None:
            raise DeliveryError(
                "invalid-request",
                "A real update needs expected_executable: the route a dry run reported",
            )
        options: dict[str, Any] = {
            "harness": args["harness"],
            "components": ["cli"],
            "dry_run": dry_run,
            "timeout_seconds": float(timeout),
            "max_bytes": max_bytes,
        }
        if executable is not None:
            options["expected_executable"] = executable
        return options

    def _update(self, nexus_id: str, args: dict) -> dict:
        """Nexus host: validate, then route one update to the one machine named."""
        self.machine.nexus(nexus_id)
        machine = args.get("machine_id")
        if not isinstance(machine, str) or not machine:
            raise DeliveryError("invalid-request", "An update names its machine_id explicitly")
        options = self._update_options(
            {key: value for key, value in args.items() if key != "machine_id"}, UPDATE_FIELDS
        )
        if machine == self.machine.machine_id:
            return self.call("native.update", options, nexus_id)
        try:
            return rpc(
                self.machine.node(nexus_id, machine),
                "native.update",
                options,
                nexus_id,
                timeout=update_deadline(options["timeout_seconds"]) + 15,
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent or options["dry_run"]:
                raise
            # The destination may have run the updater; never repeat it.
            return update_reply_lost(machine, nexus_id, options["harness"])

    def _native_update(self, args: dict, nexus_id: str) -> dict:
        """Destination: one dry run, or a pinned real update preceded by its own dry run in
        the same call. One attempt; nothing is retried or written here."""
        self.machine.nexus(nexus_id)
        options = self._update_options(args, UPDATE_FIELDS)
        harness, dry_run = options["harness"], options["dry_run"]
        timeout, cap = options["timeout_seconds"], options["max_bytes"]
        identity = {
            "operation": "update",
            "machine_id": self.machine.machine_id,
            "nexus_id": nexus_id,
            "harness": harness,
        }
        lock = self.native.update_busy(harness)
        if lock is None:
            raise DeliveryError(
                "update-busy", "Another update for this provider is running on this machine"
            )
        try:
            end = time.monotonic() + update_deadline(timeout)
            reserve = len(canonical(identity).encode()) + WRAPPER_SLACK
            if dry_run:
                # Harness needs max_bytes >= 8192; the caller's cap is enforced here afterwards.
                result = self.native.update(
                    harness, True, max(EVIDENCE_MIN_BYTES, cap - reserve), timeout=timeout, end=end
                )
                out = {**identity, **result}
                if "expected_executable" in options:
                    route = cli_route(result)
                    out["executable_matches"] = (
                        None if route is None else route == options["expected_executable"]
                    )
                return bounded_update(out, cap)
            preflight_timeout = min(UPDATE_DRY_DEFAULT_TIMEOUT, timeout)
            pre = self.native.update(
                harness,
                True,
                max(EVIDENCE_MIN_BYTES, min(cap - reserve, UPDATE_PREFLIGHT_BYTES)),
                timeout=preflight_timeout,
                end=end,
            )
            projection = preflight_projection(pre)
            route = cli_route(pre)
            if route != options["expected_executable"]:
                planned = route is not None
                return bounded_update(
                    {
                        **identity,
                        "status": "unavailable",
                        "dispatch": "not_started",
                        "cleanup": pre.get("cleanup", "not_needed"),
                        "reason": "executable-mismatch"
                        if planned
                        else (
                            pre.get("reason") if pre.get("status") != "ok" else "update-unplanned"
                        ),
                        "data": {},
                        "partial": True,
                        "truncated": False,
                        "evidence": [],
                        "observed_at": pre.get("observed_at"),
                        "consumer_process": pre.get("consumer_process"),
                        "preflight": projection,
                    },
                    cap,
                )
            # The real call repeats the profile lookup and needs its cleanup margin before end.
            remaining = min(timeout, end - time.monotonic() - LOOKUP_WAIT - CLEANUP_MARGIN)
            if remaining < 0.1:
                return bounded_update(
                    {
                        **identity,
                        **evidence_failure("update-deadline"),
                        "preflight": projection,
                    },
                    cap,
                )
            reserve += len(canonical(projection).encode())
            result = self.native.update(
                harness, False, max(EVIDENCE_MIN_BYTES, cap - reserve), timeout=remaining, end=end
            )
            return bounded_update({**identity, **result, "preflight": projection}, cap)
        finally:
            lock.release()

    def _scope(self, store, args: dict) -> list[Thread] | None:
        """Exact registered native members on one machine, or None when no scope was given."""
        participants, registered = args.get("participants"), args.get("registered")
        if participants is not None and registered is not None:
            raise DeliveryError("invalid-request", "Give participants or registered, not both")
        if registered is not None:
            if registered is not True:
                raise DeliveryError("invalid-request", "registered must be true when given")
            machine = args.get("machine_id") or self.machine.machine_id
            threads = [
                Thread(**row["address"])
                for row in store.participants()
                if "session_id" in row["address"] and row["address"]["machine_id"] == machine
            ]
            if not threads:
                raise DeliveryError(
                    "invalid-request", "No registered native participants on that machine"
                )
        elif participants is not None:
            if not isinstance(participants, list) or not participants:
                raise DeliveryError("invalid-request", "participants must be a nonempty list")
            if len(participants) > SCOPE_LIMIT:
                raise DeliveryError("invalid-request", "A scope has at most 50 participants")
            threads = []
            for value in participants:
                member = address(store.lookup(value)["address"])
                if not isinstance(member, Thread):
                    raise DeliveryError(
                        "invalid-request", "A scope contains registered native participants only"
                    )
                threads.append(member)
        else:
            return None
        if len(threads) > SCOPE_LIMIT:
            raise DeliveryError(
                "invalid-request", "More than 50 registered native participants; name them instead"
            )
        if len({canonical(thread.as_dict()) for thread in threads}) != len(threads):
            raise DeliveryError("invalid-request", "A scope names the same participant twice")
        machines = sorted({thread.machine_id for thread in threads})
        if len(machines) != 1:
            raise DeliveryError(
                "invalid-request", "A scope is one machine per call; got " + ", ".join(machines)
            )
        if args.get("machine_id") not in {None, machines[0]}:
            raise DeliveryError("invalid-request", "machine_id differs from the scope's machine")
        return threads

    def _evidence(self, store, nexus_id: str, operation: str, args: dict) -> dict:
        """Nexus host: bind exact registrations, then route to the one machine observed."""
        options = self._evidence_options(args, EVIDENCE_FIELDS[operation])
        forwarded: dict[str, Any] = dict(options)
        machine = args.get("machine_id") or self.machine.machine_id
        if operation == "session.activity":
            _require(args, "value")
            self._adopt(store, nexus_id, args["value"])
            thread = address(store.lookup(args["value"])["address"])
            if not isinstance(thread, Thread):
                raise DeliveryError(
                    "invalid-request", "Activity requires a registered native participant"
                )
            machine = thread.machine_id
            forwarded["address"] = thread.as_dict()
        elif operation in {"session.quiescence", "maintenance.plan"}:
            members = self._scope(store, args)
            if members is None and operation == "session.quiescence":
                raise DeliveryError(
                    "invalid-request", "Quiescence needs participants or registered: true"
                )
            if members is not None:
                if options.get("harness") and any(
                    member.harness != options["harness"] for member in members
                ):
                    raise DeliveryError(
                        "invalid-request", "A scope member contradicts the harness filter"
                    )
                machine = members[0].machine_id
                forwarded["members"] = [member.as_dict() for member in members]
        native = EVIDENCE_HOST[operation]
        if machine == self.machine.machine_id:
            return self.call(native, forwarded, nexus_id)
        return rpc(
            self.machine.node(nexus_id, machine),
            native,
            forwarded,
            nexus_id,
            timeout=evidence_deadline(options["timeout_seconds"]) + 5,
        )

    def _native_evidence(self, operation: str, args: dict, nexus_id: str) -> dict:
        """Destination: re-read exact registrations, gate, call Harness once, bound the reply."""
        self.machine.nexus(nexus_id)
        harness_operation = EVIDENCE_HARNESS[operation]
        allowed = EVIDENCE_NATIVE_FIELDS[operation]
        if set(args) - allowed:
            raise DeliveryError("invalid-request", "Unknown evidence fields")
        bindings = {"address", "members"}
        options = self._evidence_options(
            {key: value for key, value in args.items() if key not in bindings}, allowed - bindings
        )
        timeout, cap = options["timeout_seconds"], options["max_bytes"]
        end = time.monotonic() + evidence_deadline(timeout)
        lookup_end = time.monotonic() + LOOKUP_WAIT
        identity: dict[str, Any] = {
            "operation": harness_operation,
            "machine_id": self.machine.machine_id,
            "nexus_id": nexus_id,
        }
        fields: dict[str, Any] = {}
        selected = {options["harness"]} if "harness" in options else {"claude", "codex"}
        gates = {(vendor, harness_operation) for vendor in selected}
        if harness_operation == "maintenance_plan" and "cli" in options.get(
            "components", COMPONENTS
        ):
            # A plan with the CLI component makes the release fetch release_check gates.
            gates |= {(vendor, "release_check") for vendor in selected}

        def local(value: Any) -> Thread:
            thread = address(value)
            if not isinstance(thread, Thread) or thread.machine_id != self.machine.machine_id:
                raise DeliveryError(
                    "unknown-destination", "Native execution selects this exact MachineID"
                )
            return thread

        try:
            if operation == "native.activity":
                thread = local(args.get("address"))
                endpoint = self._host_call(
                    nexus_id, "lookup", {"value": thread.as_dict()}, deadline=lookup_end
                )
                if endpoint["address"] != thread.as_dict():
                    raise DeliveryError(
                        "integrity-conflict", "Native route changed endpoint identity"
                    )
                identity.update(address=thread.as_dict(), handle=endpoint["handle"])
                fields["target"] = self.native.vendor.target(thread, endpoint["route"])
                gates = {(thread.harness, "activity")}
            elif args.get("members") is not None:
                threads = [local(value) for value in args["members"]]
                if not 1 <= len(threads) <= SCOPE_LIMIT:
                    raise DeliveryError("invalid-request", "A scope has 1..50 participants")
                rows = self._host_call(nexus_id, "participants", {}, deadline=lookup_end)
                index = {canonical(row["address"]): row for row in rows["participants"]}
                targets, members = [], []
                for thread in threads:
                    row = index.get(canonical(thread.as_dict()))
                    if row is None:
                        raise DeliveryError(
                            "integrity-conflict", "A scope member is no longer registered"
                        )
                    targets.append(self.native.vendor.target(thread, row["route"]))
                    members.append(
                        {
                            "address": thread.as_dict(),
                            "handle": row["handle"],
                            "managed": row["managed"],
                        }
                    )
                identity["members"] = members
                fields["scope"] = {"targets": targets}
                # Only an explicit filter can be contradicted; members name their own vendors.
                if "harness" in options and any(
                    thread.harness not in selected for thread in threads
                ):
                    raise DeliveryError(
                        "invalid-request", "A scope member contradicts the harness filter"
                    )
                member_gates = {(thread.harness, "quiescence") for thread in threads}
                gates = member_gates if operation == "native.quiescence" else gates | member_gates
            elif operation == "native.quiescence":
                raise DeliveryError("invalid-request", "Quiescence needs a scope")
            if harness_operation in {"inventory", "release_check", "maintenance_plan"}:
                if "harness" in options:
                    fields["target"] = {"vendor": options["harness"]}
                for key in ("components", "limit"):
                    if key in options:
                        fields[key] = options[key]
        except HarnessFailure as exc:
            return {**identity, **evidence_failure(exc.reason)}
        if time.monotonic() > lookup_end:
            return {**identity, **evidence_failure("evidence-deadline")}
        reserve = len(canonical(identity).encode()) + WRAPPER_SLACK
        if cap - reserve < EVIDENCE_MIN_BYTES:
            raise DeliveryError(
                "invalid-request", f"max_bytes is too small for this scope; need {reserve + 8192}"
            )
        fields["max_bytes"] = cap - reserve
        result = {
            **identity,
            **self.native.evidence(harness_operation, gates, fields, timeout=timeout, end=end),
        }
        if len(canonical(result).encode()) > cap:
            # Never return a trimmed scope: a cut reply keeps no members and no quiescent value.
            result = {
                **identity,
                "status": "unavailable",
                "dispatch": "not_started",
                "cleanup": result.get("cleanup", "unknown"),
                "reason": "folded-response-limit",
                "data": {},
                "partial": True,
                "truncated": True,
                "evidence": [],
                "observed_at": result.get("observed_at"),
                "consumer_process": result.get("consumer_process"),
            }
            result.pop("members", None)
        elif operation == "native.activity" and isinstance(result.get("data"), dict):
            target_thread = Thread(**identity["address"])
            if target_thread.harness in {"agy", "grok"}:
                act = result["data"].get("activity")
                act_state = act.get("state") if isinstance(act, dict) else None
                key = (nexus_id, target_thread.session_id)
                if act_state in {"executing", "awaiting_approval"}:
                    self._active_agy_approvals.add(key)
                    self._satellite_agy_approvals[key] = target_thread
                else:
                    self._active_agy_approvals.discard(key)
                    self._satellite_agy_approvals.pop(key, None)
                    self._approval_probe_next.pop(key, None)
            self._notify_fenric_availability(
                nexus_id,
                target_thread,
                result["data"].get("permissions"),
                handle=identity.get("handle"),
            )
        return result

    @staticmethod
    def _fenric_action_summary(row: dict[str, Any]) -> str | None:
        """Build a concise 1-line human-readable preview of a pending Fenric permission."""
        action = row.get("action") if isinstance(row.get("action"), dict) else {}
        tool_meta = row.get("tool_meta") if isinstance(row.get("tool_meta"), dict) else {}
        raw_input = action.get("rawInput") if isinstance(action.get("rawInput"), dict) else {}
        title = action.get("title").strip() if isinstance(action.get("title"), str) else ""
        tool_name = (
            tool_meta.get("tool_name").strip()
            if isinstance(tool_meta.get("tool_name"), str)
            else ""
        )
        desc = ""
        for key in ("description", "explanation", "summary"):
            val = raw_input.get(key)
            if isinstance(val, str) and val.strip():
                desc = " ".join(val.split())
                break
        cmd = ""
        for key in ("command", "cmd", "CommandLine"):
            val = raw_input.get(key)
            if isinstance(val, str) and val.strip():
                cmd = " ".join(val.split())
                break
        target = ""
        for key in ("path", "file_path", "target_file", "target_path", "url"):
            val = raw_input.get(key)
            if isinstance(val, str) and val.strip():
                target = " ".join(val.split())
                break
        parts: list[str] = []
        if title:
            parts.append(title)
        elif tool_name:
            parts.append(tool_name)
        if desc:
            parts.append(desc[:100] + ("…" if len(desc) > 100 else ""))
        if cmd:
            parts.append(f"`{cmd[:100] + ('…' if len(cmd) > 100 else '')}`")
        elif target:
            parts.append(target[:100] + ("…" if len(target) > 100 else ""))
        if not parts:
            return None
        summary = " — ".join(parts)
        return summary[:220] + ("…" if len(summary) > 220 else "")

    def _notify_fenric_availability(
        self, nexus_id: str, thread: Thread, permissions: Any, *, handle: str | None = None
    ) -> None:
        """Push deduplicated Fenric approval URLs to registered coordinators (inbox + webhook)."""
        if (
            thread.harness not in {"agy", "grok"}
            or not isinstance(permissions, dict)
            or permissions.get("resolution") != "external-operator-channel"
        ):
            return
        requests = permissions.get("requests")
        if not isinstance(requests, list) or not requests:
            return
        try:
            nexus = self.machine.nexus(nexus_id)
        except DeliveryError:
            return
        is_host = bool(nexus.get("path"))
        store = None
        if is_host:
            try:
                store = self.machine.store(nexus_id)
            except DeliveryError:
                return
            if handle is None:
                try:
                    endpoint = store.lookup(thread.as_dict())
                    if isinstance(endpoint, dict) and isinstance(endpoint.get("handle"), str):
                        handle = endpoint["handle"]
                except DeliveryError:
                    pass
            participant_rows = store.participants()
        else:
            try:
                participant_rows = self._host_call(
                    nexus_id, "participants", {}, deadline=time.monotonic() + 4.0
                )["participants"]
            except DeliveryError:
                return
            if handle is None:
                target_dict = thread.as_dict()
                for row in participant_rows:
                    if row.get("address") == target_dict and isinstance(row.get("handle"), str):
                        handle = row["handle"]
                        break
        coordinators = [
            Coordinator(row["address"]["endpoint_id"])
            for row in participant_rows
            if isinstance(row.get("address"), dict) and "endpoint_id" in row["address"]
        ]
        if not coordinators:
            return
        for row in requests:
            if not isinstance(row, dict):
                continue
            avail = row.get("availability")
            if (
                not isinstance(avail, dict)
                or avail.get("schema") != "fenric.availability.v1"
                or not isinstance(avail.get("url"), str)
                or not avail["url"].startswith("https://")
                or not isinstance(avail.get("interaction_id"), str)
                or not avail["interaction_id"]
            ):
                continue
            dedupe_key = (nexus_id, thread.session_id, avail["interaction_id"])
            if dedupe_key in self._notified_approvals:
                continue
            action_summary = self._fenric_action_summary(row)
            request_id = row.get("request_id")
            payload = {
                "schema": "fenric.availability.v1",
                "worker_handle": handle,
                "address": thread.as_dict(),
                "request_id": request_id,
                "interaction_id": avail["interaction_id"],
                "url": avail["url"],
                "expires_at_ms": avail.get("expires_at_ms"),
                "host_label": avail.get("host_label"),
                "action_summary": action_summary,
                "auto_review": row.get("auto_review"),
                "tool_meta": row.get("tool_meta"),
            }
            req_tag = f" (request #{request_id})" if request_id is not None else ""
            lines = [
                f"Worker {handle or thread.session_id} is awaiting one-time operator approval "
                f"via Fenric{req_tag}."
            ]
            if action_summary:
                lines.append(f"Action: {action_summary}")
            lines.append(f"Open in browser: {avail['url']}")
            lines.append(canonical(payload))
            body = "\n".join(lines)
            delivered_any = False
            for coord in coordinators:
                try:
                    if is_host and store is not None:
                        envelope = Envelope(
                            nexus_id=nexus_id,
                            sender=thread,
                            to=coord,
                            body=body,
                            sent_at=utc_now(),
                            nonce=str(uuid4()),
                            topic="approvals/fenric",
                        )
                        store.accept(envelope)
                        self.notify_inbox_waiters()
                        delivered_any = True
                    else:
                        envelope_dict = self._host_call(
                            nexus_id,
                            "prepare",
                            {
                                "sender": thread.as_dict(),
                                "to": coord.as_dict(),
                                "body": body,
                                "topic": "approvals/fenric",
                            },
                            deadline=time.monotonic() + 4.0,
                        )
                        self._host_call(
                            nexus_id,
                            "accept",
                            {"envelope": envelope_dict},
                            deadline=time.monotonic() + 4.0,
                        )
                        delivered_any = True
                except DeliveryError:
                    pass
            if delivered_any:
                if len(self._notified_approvals) >= 1024:
                    self._notified_approvals.clear()
                self._notified_approvals.add(dedupe_key)

    @staticmethod
    def _discover_options(args: dict) -> tuple[dict, float]:
        """Shape-check pass-through fields; Harness owns their exact values and bounds."""
        unknown = set(args) - DISCOVER_FIELDS - {"harness", "machine_id", "timeout_seconds", "all"}
        if unknown:
            raise DeliveryError(
                "invalid-request", "Unknown discovery fields: " + ", ".join(sorted(unknown))
            )
        options = {key: args[key] for key in DISCOVER_FIELDS if args.get(key) is not None}
        for key in ("query", "state", "sort", "since", "until", "cursor"):
            if key in options and not isinstance(options[key], str):
                raise DeliveryError("invalid-request", f"Discovery {key} must be a string")
        for key in ("limit", "max_bytes"):
            if key in options and type(options[key]) is not int:
                raise DeliveryError("invalid-request", f"Discovery {key} must be an integer")
        if "descending" in options and type(options["descending"]) is not bool:
            raise DeliveryError("invalid-request", "Discovery descending must be boolean")
        if "all" in args and type(args["all"]) is not bool:
            raise DeliveryError("invalid-request", "Discovery all must be boolean")
        if args.get("all") is not True and not any(
            options.get(key) for key in ("query", "state", "since", "until")
        ):
            raise DeliveryError(
                "invalid-request",
                "Discovery needs query, state, since or until; pass all: true to list everything",
            )
        timeout = args.get("timeout_seconds", NATIVE_BUDGET)
        if type(timeout) not in {int, float} or not 0 < timeout <= 25:
            raise DeliveryError("invalid-request", "Discovery timeout_seconds must be 0..25")
        return options, float(timeout)

    def _discover(self, store, nexus_id: str, args: dict) -> dict:
        """Native discovery on one explicit machine, annotated against this nexus registry."""
        options, timeout = self._discover_options(args)
        harness = args.get("harness")
        target = args.get("machine_id") or self.machine.machine_id
        payload = {"harness": harness, "timeout_seconds": timeout, "all": args.get("all") is True}
        payload.update(options)
        page = (
            self.call("native.discover", payload, nexus_id)
            if target == self.machine.machine_id
            else rpc(
                self.machine.node(nexus_id, target),
                "native.discover",
                payload,
                nexus_id,
                timeout=timeout + 5,
            )
        )
        registered = {
            canonical(row["address"]): row
            for row in store.participants()
            if "session_id" in row["address"]
        }
        for row in page.get("data", {}).get("sessions", []):
            native = {"harness": harness, "machine_id": target, "session_id": row["session_id"]}
            match = registered.get(canonical(native))
            row["folded"] = {
                "address": native,
                "registered": match is not None,
                "handle": match["handle"] if match else None,
            }
        return {
            "scope": "native-discovery",
            "nexus_id": nexus_id,
            "machine_id": target,
            "harness": harness,
            **page,
        }

    def _sessions(self, store, args: dict) -> dict:
        options = self._diagnostic_options(args)
        query, sort, descending = (
            args.get("query", ""),
            args.get("sort", "handle"),
            args.get("descending", False),
        )
        if (
            not isinstance(query, str)
            or len(query) > 200
            or sort not in {"handle", "session_id", "machine_id"}
            or type(descending) is not bool
        ):
            raise DeliveryError(
                "invalid-request", "Use a literal query and handle/session_id/machine_id sort"
            )
        rows = [row for row in store.participants() if "session_id" in row["address"]]
        rows = [
            row
            for row in rows
            if query.casefold()
            in (
                row["handle"]
                + " "
                + row["address"]["session_id"]
                + " "
                + row["route"].get("cwd", "")
            ).casefold()
        ]
        rows.sort(
            key=lambda row: (
                row["handle"] if sort == "handle" else row["address"][sort],
                canonical_address(Thread(**row["address"])),
            ),
            reverse=descending,
        )
        selected = rows[: options["limit"]]
        deadline = time.monotonic() + NATIVE_BUDGET
        output = []
        partial = False
        for row in selected:
            remaining = deadline - time.monotonic()
            if remaining < 1.1:
                observation = {
                    "status": "unavailable",
                    "reason": "diagnostic-deadline",
                    "data": {},
                    "partial": True,
                }
            else:
                try:
                    observation = self._node(
                        store.nexus_id,
                        Thread(**row["address"]),
                        "native.observe",
                        {
                            "timeout_seconds": remaining,
                            "max_bytes": min(options["max_bytes"], 8192),
                        },
                        deadline=deadline,
                    )
                except DeliveryError:
                    observation = {
                        "status": "unavailable",
                        "reason": "machine-unavailable",
                        "data": {},
                        "partial": True,
                    }
            partial |= observation.get("partial", False) or observation.get("status") != "ok"
            data = observation.get("data", {})
            native = {
                key: data.get(key)
                for key in (
                    "state",
                    "exists",
                    "managed",
                    "native_id",
                    "pid",
                    "start_identity",
                    "name",
                    "name_source",
                    "name_observed",
                    "name_observed_at",
                    "permissions",
                )
            }
            output.append(
                {
                    "address": row["address"],
                    "handle": row["handle"],
                    "status": observation.get("status"),
                    "reason": observation.get("reason"),
                    "native": native,
                    # Known only when Harness positively observed the native name.
                    "name_matches_handle": (
                        native["name"] == row["handle"] if native["name_observed"] is True else None
                    ),
                    "updated_at": None,
                    "updated_at_source": "unavailable",
                }
            )
        result = {
            "sessions": output,
            "partial": partial,
            "truncated": len(rows) > len(selected),
            "unsupported_fields": ["updated_at"],
            "scope": "registered-nexus-participants",
        }
        return self._bounded_diagnostic(result, options["max_bytes"])

    def _resolve(self, nexus_id: str, thread: Thread) -> dict:
        """Ask the session's own machine whether exactly one native session has this ID."""
        if thread.machine_id != self.machine.machine_id:
            try:
                self.machine.node(nexus_id, thread.machine_id)
            except DeliveryError:
                raise DeliveryError(
                    "unknown-destination", "That machine has not joined this nexus"
                ) from None
        return self._node(
            nexus_id,
            thread,
            "native.resolve",
            {},
            deadline=time.monotonic() + ADOPTION_WAIT,
        )

    def _adopt(self, store, nexus_id: str, value: Any) -> None:
        """Nexus host: the first use of an exact native address that is not registered records
        an ordinary endpoint once its own machine confirms the session exists. Existing rows
        are never rewritten and the native session name is never changed."""
        if not isinstance(value, dict) or set(value) != {"machine_id", "harness", "session_id"}:
            return
        thread = address(value)
        try:
            store.lookup(thread)
            return
        except DeliveryError as exc:
            if exc.reason != "unknown-destination":
                raise
        store.adopt(thread, self._resolve(nexus_id, thread)["route"])

    def _on_worker_machine(
        self, nexus_id: str, target: str, operation: str, args: dict, timeout: float
    ) -> dict:
        if target == self.machine.machine_id:
            return self.call(operation, args, nexus_id)
        return rpc(self.machine.node(nexus_id, target), operation, args, nexus_id, timeout=timeout)

    def _unregistered_name(self, args: dict) -> dict:
        """This machine: the native title of a worker that joins no nexus. Harness names it
        when qualified; with no qualification and no requested name or project, it keeps
        Folded's internal title. No reservation: a name is unique only within a nexus."""
        requested, project = args.get("name"), args.get("project")
        try:
            resolved = self.native.resolve_name(args["harness"], args["cwd"], project, requested)
        except DeliveryError as exc:
            if (
                exc.reason != "component-unqualified"
                or requested is not None
                or project is not None
            ):
                raise
            return {
                "state": "unreserved",
                "name": None,
                "source": "unqualified-default",
                "prefix": None,
                "draws": 0,
            }
        return {
            "state": "unreserved",
            "name": resolved["name"],
            "source": resolved["source"],
            "prefix": resolved["prefix"],
            "draws": 1,
        }

    def _start_named(self, nexus_id: str, args: dict) -> dict:
        """Nexus host: one new worker whose native title and handle are the same unique name.
        The name is reserved before any native effect; after a launch may have started,
        nothing is redrawn, relaunched or released."""
        if set(args) - WORKER_START_FIELDS:
            raise DeliveryError("invalid-request", "Unknown worker start field")
        store = self.machine.store(nexus_id)
        target = identifier(args.get("machine_id") or self.machine.machine_id)
        requested, project = args.get("name"), args.get("project")
        if requested is not None and not is_handle(requested):
            raise DeliveryError("invalid-name", "A worker name must already be a valid handle")
        if requested is not None and store.handle_taken(requested):
            raise DeliveryError("handle-in-use", "Another endpoint already has this handle")
        query = {"harness": args["harness"], "cwd": args["cwd"]}
        query.update(
            {k: v for k, v in (("project", project), ("name", requested)) if v is not None}
        )
        token = str(uuid4())
        for draw in range(1, NAME_DRAWS + 1):
            resolved = self._on_worker_machine(
                nexus_id, target, "native.worker_name", query, WORKER_NAME_RPC_TIMEOUT
            )
            try:
                store.reserve_handle(resolved["name"], token)
                break
            except DeliveryError as exc:
                if exc.reason != "handle-in-use" or requested is not None:
                    raise
        else:
            raise DeliveryError(
                "handle-in-use",
                f"No free generated worker name in {NAME_DRAWS} draws; nothing ran",
            )
        naming = {
            "state": "reserved",
            "name": resolved["name"],
            "source": resolved["source"],
            "prefix": resolved["prefix"],
            "draws": draw,
        }
        execution = {
            "harness": args["harness"],
            "cwd": resolved["cwd"],
            "route": args.get("route", {}),
            "prompt": args.get("prompt", "Wait for messages."),
            "name": resolved["name"],
            "reservation": token,
            "nexus_id": nexus_id,
            **{key: args.get(key) for key in POSTURE_FIELDS},
        }
        try:
            created = self._on_worker_machine(
                nexus_id, target, "native.start", execution, LAUNCH_REPLY_TIMEOUT
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent:
                store.release_reservation(token)
                raise DeliveryError(exc.reason, "Worker machine unreachable; nothing ran") from None
            return {
                "naming": naming,
                "creation": {"state": "uncertain", "reason": "launch-reply-lost"},
                "registration": {"state": "not-attempted"},
                "detail": "The launch may have run; the name stays reserved. Inspect the "
                "worker machine's launch attempts before any retry",
            }
        except DeliveryError as exc:
            if exc.reason == "service-stopping":
                # The worker machine refused admission and states nothing started or recorded.
                store.release_reservation(token)
                raise DeliveryError(exc.reason, exc.detail + "; the name was released") from None
            # Any other refusal does not prove the launch never ran; keep the name.
            return {
                "naming": naming,
                "creation": {"state": "uncertain", "reason": exc.reason, "detail": exc.detail},
                "registration": {"state": "not-attempted"},
                "detail": "The worker machine refused without proof that nothing ran; the name "
                "stays reserved. Inspect its launch attempts before any retry",
            }
        trust = created.pop("trust", None)
        kept = {"trust": trust} if trust is not None else {}
        if created["state"] == "trust-uncertain":
            # The trust write may have happened: no launch ran, and the name stays reserved.
            return {
                "naming": naming,
                "creation": {
                    "state": "not-started",
                    "reason": created["reason"],
                    "detail": created["detail"],
                },
                "registration": {"state": "not-attempted"},
                **kept,
                "detail": "Nothing launched; the workspace trust write is unconfirmed and is "
                "not retried, so the name stays reserved. Inspect the worker machine before "
                "any retry",
            }
        if created["state"] == "not-started":
            applied = kept_trust(trust)
            if created["reason"] != "stale-attempt":
                store.release_reservation(token)
                raise DeliveryError(
                    created["reason"], created["detail"] + applied + "; the name was released"
                )
            raise DeliveryError(
                created["reason"], created["detail"] + applied + "; the name stays reserved"
            )
        try:
            if created.get("launch_attempt_id"):
                store.bind_reservation(token, created["launch_attempt_id"])
        except POST_LAUNCH_STORAGE as exc:
            bind_error = {
                "reason": "unavailable",
                "detail": "Reservation binding failed: " + type(exc).__name__,
            }
        else:
            bind_error = None
        if created["state"] != "created":
            return {
                "naming": naming,
                "creation": created,
                "registration": {"state": "not-attempted"},
                **kept,
                "detail": "The launch is unconfirmed; the name stays reserved",
            }
        thread = address(created["address"])
        if bind_error is not None:
            registration = {"state": "failed", **bind_error}
        else:
            try:
                route = self._creation_route(nexus_id, thread, created["route"])
                endpoint = store.register_reserved(token, thread, route)
                registration = {"state": "registered", "handle": endpoint["handle"]}
            except DeliveryError as exc:
                registration = {"state": "failed", "reason": exc.reason, "detail": exc.detail}
            except POST_LAUNCH_STORAGE as exc:
                registration = {
                    "state": "failed",
                    "reason": "unavailable",
                    "detail": "Registration storage failed: " + type(exc).__name__,
                }
        return {
            **created,
            **kept,
            "naming": naming,
            "creation": {
                "state": "created",
                "title": created["title"],
                "input": created["input"],
            },
            "registration": registration,
        }

    def _creation_route(self, nexus_id: str, thread: Thread, route: dict) -> dict:
        """The route a just-created worker registers under: the one it was created on. A
        Codex thread created on the default app server takes that endpoint from Harness, and
        its management there is verified exactly as an ordinary registration verifies it."""
        route = {key: value for key, value in route.items() if value is not None}
        if thread.harness != "codex":
            return route
        if not route.get("app_server_endpoint"):
            route = {**route, **self._resolve(nexus_id, thread)["route"], "cwd": route["cwd"]}
        self._verify_codex_management(self.machine.store(nexus_id), thread, route)
        return route

    def _execute_named(self, args: dict) -> dict:
        """Worker machine: run one reserved launch. Never orchestrates or names; a refusal
        before the launch fence reports not-started, any later failure is unconfirmed."""
        token = args["reservation"]
        try:
            started = self.native.start(
                args["harness"],
                args["cwd"],
                args.get("route", {}),
                args.get("prompt", "Wait for messages."),
                {key: args.get(key) for key in POSTURE_FIELDS},
                name=args["name"],
                reservation=token,
                nexus_id=args.get("nexus_id"),
            )
            if (
                isinstance(started, dict)
                and started.get("state") == "created"
                and args.get("nexus_id")
            ):
                addr = started.get("address")
                if (
                    isinstance(addr, dict)
                    and addr.get("harness") in {"agy", "grok"}
                    and isinstance(addr.get("session_id"), str)
                ):
                    key = (identifier(args["nexus_id"]), addr["session_id"])
                    self._active_agy_approvals.add(key)
                    self._satellite_agy_approvals[key] = Thread(**addr)
                    self._approval_probe_next[key] = self._clock() + 2.0
            return started
        except TrustUncertain as exc:
            return {
                "state": "trust-uncertain",
                "reason": exc.reason,
                "detail": exc.detail,
                "trust": exc.trust,
            }
        except NotStarted as exc:
            return {
                "state": "not-started",
                "reason": exc.reason,
                "detail": exc.detail,
                **trust_of(exc),
            }
        except DeliveryError as exc:
            fenced = [
                record
                for record in self.native.launch_attempts()
                if record.get("reservation") == token
            ]
            # Beyond an explicit pre-effect refusal, only a fully readable journal proves
            # nothing ran: no dispatch record, or a launch command that could not execute.
            # A missing or unreadable record leaves the launch unconfirmed.
            record = fenced[0] if len(fenced) == 1 else {}
            readable = bool(record) and "journal_error" not in record
            spawn_failed = record.get("diagnostic", {}).get("kind") == "spawn-error"
            proven = readable and (record.get("dispatched") is False or spawn_failed)
            return {
                "state": "not-started" if proven else "unconfirmed",
                "reason": exc.reason,
                "detail": exc.detail,
                **trust_of(exc),
                **(
                    {"launch_attempt_id": record["launch_attempt_id"]}
                    if record.get("launch_attempt_id")
                    else {}
                ),
            }

    def _verify_codex_management(self, store, endpoint: Thread, route: dict) -> None:
        """The one Codex management check every registration path uses: a ready probe at the
        route, and either live management there or the default endpoint for a saved thread."""
        # Registration asserts live endpoint management; delivery readiness is existence.
        observed = self._node(store.nexus_id, endpoint, "native.probe", {"route": route})
        seen = (observed.get("evidence") or {}).get("harness_observation") or {}
        if observed["outcome"] != "ready":
            raise DeliveryError("management-unverified", seen.get("reason") or observed["detail"])
        if (seen.get("data") or {}).get("managed") is not True:
            # A saved thread not loaded here is resumable only on the default endpoint
            # Harness reports, and never re-registers a known-unmanaged row.
            try:
                known = store.lookup(endpoint)
            except DeliveryError:
                known = None
            if known is not None and not known["managed"]:
                raise DeliveryError(
                    "unmanaged", "Known unmanaged Codex session; it is not loaded there"
                )
            resolved = self._resolve(store.nexus_id, endpoint)["route"]
            if resolved.get("app_server_endpoint") != route.get("app_server_endpoint"):
                raise DeliveryError(
                    "management-unverified",
                    "A Codex thread not loaded at that endpoint registers only at the "
                    "default app-server endpoint Harness reports",
                )

    def _register(self, store, args: dict) -> dict:
        if set(args) - {"address", "handle", "route"}:
            raise DeliveryError(
                "invalid-request",
                "Registration accepts address, handle and observed route; no managed flag",
            )
        _require(args, "address", "handle")
        endpoint = address(args["address"])
        route = args.get("route") or {}
        if not isinstance(route, dict) or set(route) - {"cwd", "app_server_endpoint"}:
            raise DeliveryError("invalid-request", "Route fields are cwd and app_server_endpoint")
        if isinstance(endpoint, Coordinator):
            return store.register(endpoint, args["handle"])
        if not isinstance(route.get("cwd"), str) or not Path(route["cwd"]).is_absolute():
            raise DeliveryError(
                "invalid-request", "Native routes require an absolute destination-machine cwd"
            )
        managed = None
        if endpoint.harness == "codex":
            self._verify_codex_management(store, endpoint, route)
            managed = True
        registered = store.register(endpoint, args["handle"], route, managed)
        self._waiting.pop((store.nexus_id, canonical_address(endpoint)), None)
        return registered

    @staticmethod
    def _rename_timeout(args: dict) -> float:
        timeout = args.get("timeout_seconds", RENAME_DEFAULT_TIMEOUT)
        if type(timeout) not in {int, float} or not 0.1 <= timeout <= RENAME_MAX_TIMEOUT:
            raise DeliveryError(
                "invalid-request", f"Naming timeout_seconds must be 0.1..{RENAME_MAX_TIMEOUT:g}"
            )
        return float(timeout)

    def _native_rename(self, nexus_id: str, thread: Thread, args: dict) -> dict:
        """Destination: set the exact session's native name to its current handle, once."""
        if set(args) - {"address", "timeout_seconds", "expected_handle"}:
            raise DeliveryError("invalid-request", "Naming takes no name or other field")
        timeout = self._rename_timeout(args)
        expected = args.get("expected_handle")
        if expected is not None and not isinstance(expected, str):
            raise DeliveryError("invalid-request", "expected_handle must be a handle")
        end = time.monotonic() + rename_deadline(timeout)
        unqualified = self.native.rename_qualified(thread.harness)
        if unqualified is not None:
            outcome = (
                "unsupported"
                if unqualified.reason == "harness-capability-unqualified"
                else "failed"
            )
            return naming(outcome, result=control_failure(unqualified))

        def lookup(target: str, deadline: float) -> dict:
            return self._host_call(target, "lookup", {"value": thread.as_dict()}, deadline=deadline)

        def prepare() -> dict:
            stage = time.monotonic() + LOOKUP_WAIT
            try:
                endpoint = lookup(nexus_id, stage)
            except DeliveryError as exc:
                return {
                    "refusal": naming("failed", result=control_failure(HarnessFailure(exc.reason)))
                }
            if endpoint["address"] != thread.as_dict():
                failure = control_failure(HarnessFailure("integrity-conflict"))
                return {"refusal": naming("failed", result=failure)}
            handle = endpoint["handle"]
            if expected is not None and handle != expected:
                return {"refusal": naming("superseded", requested_name=handle)}
            conflicts, unknown = [], False
            for row in self.machine.nexuses():
                if row["id"] == nexus_id:
                    continue
                if time.monotonic() >= stage:
                    unknown = True
                    break
                try:
                    other = lookup(row["id"], stage)
                except DeliveryError as exc:
                    unknown |= exc.reason != "unknown-destination"
                    continue
                if other["handle"] != handle:
                    conflicts.append({"nexus_id": row["id"], "handle": other["handle"]})
            if conflicts or unknown:
                reason = "name-conflict" if conflicts else "name-conflict-unknown"
                return {
                    "refusal": naming(
                        "conflict",
                        requested_name=handle,
                        conflicts=conflicts,
                        result=control_failure(HarnessFailure(reason)),
                    )
                }
            if time.monotonic() > stage:
                # The registry checks have their own bound; they never borrow Harness time.
                failure = control_failure(HarnessFailure("control-deadline"))
                return {"refusal": naming("failed", requested_name=handle, result=failure)}
            options: dict[str, Any] = {"name": handle}
            if thread.harness == "claude":
                options["allow_interactive"] = True
            return {"name": handle, "route": endpoint["route"], "options": options}

        prepared, result = self.native.rename(thread, prepare, timeout=timeout, end=end)
        if prepared is None:
            return naming("failed", result=result)
        if "refusal" in prepared:
            return prepared["refusal"]
        rename = (result.get("data") or {}).get("rename")
        if not isinstance(rename, dict):
            rename = {}  # an unreadable rename result is never a synchronized one
        if (
            result.get("status") == "ok"
            and result.get("cleanup") in {"ok", "not_needed"}
            and (rename.get("observed_match") is True or rename.get("no_op") is True)
            and rename.get("association_preserved") is True
        ):
            outcome = "synchronized"
        elif result.get("dispatch") == "possible":
            outcome = "uncertain"
        else:
            outcome = "failed"
        try:
            after = lookup(nexus_id, min(end, time.monotonic() + LOOKUP_WAIT))["handle"]
            post_check = "unchanged" if after == prepared["name"] else "changed"
        except DeliveryError:
            post_check = "unknown"
        if post_check == "changed":
            outcome = "superseded"
        return naming(
            outcome, requested_name=prepared["name"], post_check=post_check, result=result
        )

    def _sync_name(
        self,
        nexus_id: str,
        endpoint: dict,
        expected: str | None,
        timeout: float = RENAME_DEFAULT_TIMEOUT,
    ) -> dict:
        """Nexus host: one synchronization after a committed handle; never raises, so the
        committed handle is always returned beside its native outcome."""
        thread = address(endpoint["address"])
        if not isinstance(thread, Thread):
            return naming("not-applicable")
        arguments: dict[str, Any] = {"timeout_seconds": timeout}
        if expected is not None:
            arguments["expected_handle"] = expected
        try:
            return self._node(nexus_id, thread, "native.rename", arguments)
        except DeliveryError as exc:
            return naming("failed", result=control_failure(HarnessFailure(exc.reason)))
        except Exception:
            # The handle is already committed; an unexpected naming error must not replace that
            # result, and a rename may have run, so it is uncertain and never repeated.
            logger.exception("native name synchronization failed after commit")
            failure = HarnessFailure("naming-error", possible=True)
            return naming("uncertain", post_check="unknown", result=control_failure(failure))

    def _prompt_limit(self, nexus_id: str, thread: Thread, deadline: float) -> int | None:
        if time.monotonic() >= deadline:
            return None
        try:
            result = self._node(nexus_id, thread, "native.limits", {}, deadline=deadline)
        except DeliveryError:
            return None
        limit = result.get("max_prompt_bytes") if isinstance(result, dict) else None
        return limit if type(limit) is int and limit > 0 else None

    def _message_limits(self, store: Any, envelope: Envelope) -> dict:
        if isinstance(envelope.to, _Room):
            recipients = [
                address(member["address"])
                for member in store.members(envelope.to.as_dict())
                if member["managed"] and member["address"] != envelope.sender.as_dict()
            ]
        else:
            recipients = [envelope.to]
        # One capability read per machine and harness, with one shared room deadline.
        limits: dict[tuple[str, str], int | None] = {}
        deadline = time.monotonic() + 4
        budgets = []
        for thread in recipients:
            if not isinstance(thread, Thread):
                continue
            key = thread.machine_id, thread.harness
            if key not in limits:
                limits[key] = self._prompt_limit(store.nexus_id, thread, deadline)
            budgets.append(Native.message_budget(store.nexus_id, thread, limits[key]))
        actual = len(
            canonical([{"envelope": envelope.as_dict(), "message_id": envelope.id}]).encode()
        )
        allowed = min(budgets, default=None)
        overhead = actual - (len(canonical(envelope.body).encode()) - 2)
        known = [value for value in limits.values() if value is not None]
        return {
            "scope": "native-message-array" if budgets else "inbox-only",
            "unit": "UTF-8 bytes",
            "folded_max_bytes": MESSAGE_ARRAY_BYTES if budgets else None,
            "destination_prompt_bytes": min(known, default=None),
            "destination_limit_unknown": len(known) != len(limits),
            "allowed_bytes": allowed,
            "actual_bytes": actual,
            "max_body_bytes": max(0, allowed - overhead) if allowed is not None else None,
            "max_attachments": MAX_ATTACHMENTS_PER_MESSAGE,
            "max_attachment_bytes": MAX_ATTACHMENT_BYTES,
            "max_total_attachment_bytes": MAX_MESSAGE_ATTACHMENT_BYTES,
        }

    def _size_error(self, store: Any, envelope: Envelope) -> MessageTooLarge | None:
        if isinstance(envelope.to, Coordinator):
            return None
        sizes = self._message_limits(store, envelope)
        allowed = sizes["allowed_bytes"]
        if allowed is not None and sizes["actual_bytes"] > allowed:
            return MessageTooLarge(sizes["actual_bytes"], allowed)
        return None

    def _execute(self, operation: str, args: dict, nexus_id: str) -> dict:
        if operation not in NATIVE_EXECUTE_OPERATIONS:
            raise DeliveryError("not-found", "Unknown executor operation")
        _require(args, "address")
        thread = address(args["address"])
        if not isinstance(thread, Thread) or thread.machine_id != self.machine.machine_id:
            raise DeliveryError(
                "unknown-destination", "Native execution selects this exact MachineID"
            )
        self.machine.nexus(nexus_id)
        if operation == "native.resolve":
            return self.native.resolve(thread)
        if operation == "native.rename":
            return self._native_rename(nexus_id, thread, args)
        if operation == "native.limits":
            return {"max_prompt_bytes": self.native.vendor.prompt_limit(thread.harness)}
        if operation == "native.probe":
            _require(args, "route")
            return self.native.probe(thread, args["route"]).as_dict()
        delivery_checks_deadline = None
        if operation == "native.deliver" and thread.harness in {"agy", "grok"}:
            # All existing identity and reservation reads share the window reserved for
            # them by the origin so they cannot consume the Harness delivery budget.
            delivery_checks_deadline = time.monotonic() + LOOKUP_WAIT
        diagnostic_deadline = None
        if operation in {"native.observe", "native.trace", "native.snapshot"}:
            timeout = args.get("timeout_seconds", NATIVE_BUDGET)
            if type(timeout) not in {int, float} or not 0 < timeout <= NATIVE_BUDGET:
                raise DeliveryError(
                    "invalid-request", "Diagnostic deadline must be at most ten seconds"
                )
            diagnostic_deadline = time.monotonic() + timeout
        control_end = None
        if operation == "native.cancel":
            if thread.harness not in {"agy", "grok"}:
                raise DeliveryError(
                    "invalid-request",
                    "Active-turn cancellation is available for agy and grok sessions only",
                )
            timeout, max_bytes = self._cancel_options(
                {key: value for key, value in args.items() if key != "address"},
                CANCEL_FIELDS,
            )
            control_end = time.monotonic() + control_deadline(timeout)
            diagnostic_deadline = time.monotonic() + LOOKUP_WAIT
        if operation == "native.control":
            control, options, timeout = self._control_options(
                {key: value for key, value in args.items() if key != "address"},
                thread.harness,
                CONTROL_FIELDS,
            )
            # One absolute end for every destination stage; Harness starts only when its
            # whole budget and cleanup still fit before it.
            control_end = time.monotonic() + control_deadline(timeout)
            diagnostic_deadline = time.monotonic() + LOOKUP_WAIT
        endpoint = self._host_call(
            nexus_id,
            "lookup",
            {"value": thread.as_dict()},
            deadline=diagnostic_deadline or delivery_checks_deadline,
        )
        if endpoint["address"] != thread.as_dict():
            raise DeliveryError("integrity-conflict", "Native route changed endpoint identity")
        if operation in {"native.observe", "native.trace", "native.snapshot"}:
            options = self._diagnostic_options(args)
            call_options: dict[str, Any] = {"max_bytes": options["max_bytes"]}
            if operation == "native.trace":
                call_options["limit"] = options["limit"]
            elif operation == "native.snapshot":
                call_options.update(self._snapshot_options(args))
            result = self.native.diagnostic(
                operation.removeprefix("native."),
                thread,
                endpoint["route"],
                deadline=diagnostic_deadline,
                **call_options,
            )
            result.update(address=thread.as_dict(), nexus_id=nexus_id)
            return self._bounded_diagnostic(result, options["max_bytes"], options["limit"])
        if operation == "native.cancel":
            if time.monotonic() > diagnostic_deadline:
                result = control_failure(HarnessFailure("cancel-deadline"))
            else:
                result = self.native.cancel(
                    thread,
                    endpoint["route"],
                    timeout=timeout,
                    end=control_end,
                    max_bytes=max_bytes,
                )
            result.update(operation="cancel", address=thread.as_dict(), nexus_id=nexus_id)
            return result
        if operation == "native.control":
            if time.monotonic() > diagnostic_deadline:
                # The lookup stage has its own bound; it never borrows the lock allowance.
                result = control_failure(HarnessFailure("control-deadline"))
            else:
                result = self.native.control(
                    control, thread, endpoint["route"], options, timeout=timeout, end=control_end
                )
            result.update(operation=control, address=thread.as_dict(), nexus_id=nexus_id)
            return result
        if operation == "native.reconcile":
            _require(args, "attempt")
            return self.native.reconcile(
                nexus_id, thread, endpoint["route"], args["attempt"]
            ).as_dict()
        _require(args, "messages", "attempt")
        messages = args["messages"]
        if not isinstance(messages, list) or not messages:
            raise DeliveryError(
                "invalid-request", "A delivery tranche must contain exact accepted envelopes"
            )
        for message in messages:
            envelope = Envelope.from_dict(message["envelope"])
            status = self._host_call(
                nexus_id,
                "status",
                {"message_id": message["message_id"], "for_delivery": True},
                deadline=delivery_checks_deadline,
            )
            if (
                envelope.id != message["message_id"]
                or envelope.nexus_id != nexus_id
                or status["envelope"] != envelope.as_dict()
            ):
                raise DeliveryError(
                    "integrity-conflict", "Executor input differs from accepted envelope"
                )
            copy = next(
                (r for r in status["deliveries"] if r["recipient"] == thread.as_dict()), None
            )
            if copy is None or copy["attempt"] != args["attempt"]:
                raise DeliveryError(
                    "stale-attempt", "Executor input has no exact recipient reservation"
                )
            if (
                status["expired"]
                or copy["cancellation_requested"]
                or copy["state"] not in {"in_flight", "uncertain"}
            ):
                fenced = self.native.reconcile(nexus_id, thread, endpoint["route"], args["attempt"])
                return fenced.as_dict()
            if not copy["transmitting"]:
                raise DeliveryError("invalid-state", "Host has not admitted transmission")
        if delivery_checks_deadline is not None and time.monotonic() >= delivery_checks_deadline:
            raise DeliveryError(
                "unavailable", "Native delivery custody reads exceeded their budget"
            )
        if thread.harness in {"agy", "grok"}:
            key = (nexus_id, thread.session_id)
            self._active_agy_approvals.add(key)
            self._satellite_agy_approvals[key] = thread
        return self.native.deliver(
            nexus_id, thread, endpoint["route"], args["attempt"], messages
        ).as_dict()

    def admitted(self) -> dict[str, int]:
        """Admitted operations still running, by name."""
        with self._admission_lock:
            return dict(self._admitted)

    def call(
        self, operation: str, arguments: dict | None = None, nexus_id: str | None = None
    ) -> Any:
        if operation in STOPPING_ALLOWED or getattr(_ADMISSION, "depth", 0):
            return self._call(operation, arguments, nexus_id)
        key = operation if isinstance(operation, str) else "invalid"
        # Count before checking, so no call can pass the check uncounted while the drain looks.
        with self._admission_lock:
            self._admitted[key] = self._admitted.get(key, 0) + 1
        try:
            if self.stopping.is_set():
                raise DeliveryError(
                    "service-stopping",
                    "This machine service is stopping; nothing was started or recorded. "
                    "Retry later",
                )
            _ADMISSION.depth = 1
            try:
                return self._call(operation, arguments, nexus_id)
            finally:
                _ADMISSION.depth = 0
        finally:
            with self._admission_lock:
                if self._admitted[key] == 1:
                    del self._admitted[key]
                else:
                    self._admitted[key] -= 1

    def _call(
        self, operation: str, arguments: dict | None = None, nexus_id: str | None = None
    ) -> Any:
        args = arguments or {}
        if not isinstance(operation, str) or not isinstance(args, dict):
            raise DeliveryError("invalid-request", "RPC requires an operation and argument object")
        if operation == "event.status":
            if not nexus_id:
                raise DeliveryError("invalid-request", "Event status names its nexus")
            return self.events.status(nexus_id)
        if operation in {"event.subscribe", "event.unsubscribe"}:
            scope = args.get("arguments")
            if not nexus_id or not isinstance(scope, dict) or scope.get("nexus_id") != nexus_id:
                raise DeliveryError(
                    "invalid-request", "Event subscription nexus must match its destination"
                )
            return (
                self.events.subscribe(args)
                if operation == "event.subscribe"
                else self.events.unsubscribe(args)
            )
        if operation == "health":
            return {
                **self.machine.info(),
                "nexuses": [self._nexus_info(n) for n in self.machine.nexuses() if n["path"]],
            }
        if operation == "nexus.list":
            return {
                "machine_id": self.machine.machine_id,
                "nexuses": [self._nexus_info(n) for n in self.machine.nexuses()],
            }
        if operation == "nexus.create":
            _require(args, "name")
            return self._nexus_info(self.machine.host(args["name"]))
        if operation == "nexus.evolve":
            return {
                "implemented": False,
                "detail": "Future evolution is an MVP stub; no state was changed",
            }
        if operation == "nexus.join":
            _require(args, "url", "nexus_id")
            target, chosen = server_url(args["url"]), identifier(args["nexus_id"])
            health = rpc(target, "health")
            if health["machine_id"] == self.machine.machine_id:
                raise DeliveryError(
                    "integrity-conflict",
                    "Distinct machines require distinct initialized MachineIDs",
                )
            offered = next(
                (n for n in health["nexuses"] if n["nexus_id"] == chosen and n["hosted"]), None
            )
            if not offered or offered["host_machine_id"] != health["machine_id"]:
                raise DeliveryError("foreign-nexus", "Target URL does not host that NexusID")
            rpc(
                target,
                "machine.join",
                {"machine_id": self.machine.machine_id, "url": self.machine.info()["server_url"]},
                chosen,
            )
            joined = self.machine.join(chosen, offered["name"], health["machine_id"], target)
            return self._nexus_info(joined)
        if operation == "worker.list":
            target = args.get("machine_id") or self.machine.machine_id
            if target != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError(
                        "invalid-request", "Remote worker discovery requires a NexusID"
                    )
                return rpc(self.machine.node(nexus_id, target), operation, args, nexus_id)
            return {
                "machine_id": self.machine.machine_id,
                "workers": self.machine.workers(),
                "launch_attempts": self.native.launch_attempts(),
            }
        if operation == "machine.reconcile":
            if set(args) - {"nexus_id", "apply_digest"}:
                raise DeliveryError("invalid-request", "Unknown machine.reconcile field")
            selected = identifier(args.get("nexus_id"))
            return self.machine.reconcile_outbox(
                selected,
                lambda ids: self._host_call(selected, "acceptance.receipts", {"ids": ids}),
                args.get("apply_digest"),
            )
        if operation == "machine.storage":
            if set(args) - {"machine_id"}:
                raise DeliveryError("invalid-request", "Unknown machine.storage field")
            target = args.get("machine_id") or self.machine.machine_id
            if target != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError(
                        "invalid-request", "Remote machine storage requires a NexusID"
                    )
                return rpc(self.machine.node(nexus_id, target), operation, args, nexus_id)
            usage = self.machine.disk_usage()
            usage["logs"] = self.log_manager.status() if self.log_manager is not None else None
            return usage
        if operation == "machine.retention":
            allowed = {"machine_id", "retain_days", "max_bytes", "purge_now"}
            if set(args) - allowed:
                raise DeliveryError("invalid-request", "Unknown machine.retention field")
            target = args.get("machine_id") or self.machine.machine_id
            if target != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError(
                        "invalid-request", "Remote machine retention requires a NexusID"
                    )
                return rpc(self.machine.node(nexus_id, target), operation, args, nexus_id)
            purge_now = args.get("purge_now", False)
            if type(purge_now) is not bool:
                raise DeliveryError("invalid-request", "purge_now must be boolean")
            updates = {k: args[k] for k in ("retain_days", "max_bytes") if k in args}
            if updates:
                policy = self.machine.set_retention(**updates)
                self._machine_retention_next = 0.0
            else:
                policy = self.machine.retention()
            if purge_now:
                self._run_machine_sweep(force=True)
            return {
                **policy,
                "sweep_interval_seconds": int(RETENTION_INTERVAL),
                "last_sweep": self._machine_last_sweep,
            }
        if operation == "guide":
            topic = args.get("topic", "folded")
            if set(args) - {"topic", "machine_id"} or topic not in {"folded", "harness"}:
                raise DeliveryError("invalid-request", "Guide topic is folded or harness")
            target = args.get("machine_id") or self.machine.machine_id
            if target != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError("invalid-request", "Remote guide requires a NexusID")
                return rpc(self.machine.node(nexus_id, target), operation, args, nexus_id)
            if topic == "folded":
                return {"topic": "folded", "text": folded_guide()}
            return {**self.native.vendor.guide(), "machine_id": self.machine.machine_id}
        if operation == "operator.guide":
            from folded.operator_guide import (
                DEFAULT_MAX_BYTES,
                MAX_TOTAL_BYTES,
                MIN_MAX_BYTES,
                read_machine_guide,
                read_nexus_guide,
                read_project_guide,
            )

            if set(args) - {"machine_id", "scope", "cwd", "max_bytes"}:
                raise DeliveryError("invalid-request", "Unknown operator.guide field")
            scope = args.get("scope") or "all"
            if scope not in {"all", "machine", "nexus", "project"}:
                raise DeliveryError(
                    "invalid-request", "operator.guide scope must be all, machine, nexus or project"
                )
            max_bytes = args.get("max_bytes")
            if max_bytes is None:
                max_bytes = DEFAULT_MAX_BYTES
            if (
                type(max_bytes) is not int
                or max_bytes < MIN_MAX_BYTES
                or max_bytes > MAX_TOTAL_BYTES
            ):
                raise DeliveryError(
                    "invalid-request",
                    f"max_bytes must be an integer in {MIN_MAX_BYTES}..{MAX_TOTAL_BYTES}",
                )
            cwd = args.get("cwd")
            if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
                raise DeliveryError("invalid-request", "cwd must be a non-empty path string")
            if scope == "nexus" and cwd is not None:
                raise DeliveryError("invalid-request", "cwd cannot be combined with scope='nexus'")
            if scope == "project" and cwd is None:
                raise DeliveryError("invalid-request", "scope='project' requires cwd")

            target = (
                identifier(args["machine_id"])
                if args.get("machine_id") is not None
                else self.machine.machine_id
            )
            clean_nexus = identifier(nexus_id) if nexus_id else None
            if scope == "nexus" and not clean_nexus:
                raise DeliveryError("invalid-request", "Nexus operator guide requires a NexusID")

            machine_section = None
            project_section = None
            if scope in {"all", "machine", "project"}:
                if target != self.machine.machine_id:
                    if not clean_nexus:
                        raise DeliveryError(
                            "invalid-request", "Remote operator_guide requires a NexusID"
                        )
                    remote_args: dict[str, Any] = {
                        "machine_id": target,
                        "scope": scope,
                        "max_bytes": max_bytes,
                    }
                    if cwd is not None:
                        remote_args["cwd"] = cwd
                    remote = rpc(
                        self.machine.node(clean_nexus, target),
                        "operator.guide",
                        remote_args,
                        None,
                    )
                    machine_section = remote["machine"]
                    project_section = remote["project"]
                else:
                    if scope in {"all", "machine"}:
                        machine_section = read_machine_guide(self.machine.root, max_bytes=max_bytes)
                    if (scope == "project") or (scope == "all" and cwd is not None):
                        project_section = read_project_guide(
                            self.machine.root, cwd, max_bytes=max_bytes
                        )

            nexus_section = None
            if scope in {"all", "nexus"} and clean_nexus:
                row = self.machine.nexus(clean_nexus)
                if row["path"]:
                    nexus_section = read_nexus_guide(
                        self.machine.root, clean_nexus, max_bytes=max_bytes
                    )
                else:
                    remote_nexus = self._host_call(
                        clean_nexus,
                        "operator.guide",
                        {"scope": "nexus", "max_bytes": max_bytes},
                    )
                    nexus_section = remote_nexus["nexus"]

            return {
                "machine_id": target,
                "nexus_id": clean_nexus,
                "cwd": cwd,
                "scope": scope,
                "machine": machine_section,
                "nexus": nexus_section,
                "project": project_section,
            }
        if operation == "native.worker_name":
            _require(args, "harness", "cwd")
            return self.native.resolve_name(
                args["harness"], args["cwd"], args.get("project"), args.get("name")
            )
        if operation == "native.start":
            return self._execute_named(args)
        if operation == "worker.start":
            unknown = set(args) - WORKER_START_FIELDS
            if unknown:
                raise DeliveryError(
                    "invalid-request", "Unknown worker start fields: " + ", ".join(sorted(unknown))
                )
            register = args.get("register", nexus_id is not None)
            if type(register) is not bool:
                raise DeliveryError("invalid-request", "register must be true or false")
            if register:
                if not nexus_id:
                    raise DeliveryError(
                        "invalid-request", "Registering a new worker requires a NexusID"
                    )
                started_named = self._start_named(identifier(nexus_id), args)
                addr = started_named.get("address")
                if (
                    isinstance(addr, dict)
                    and addr.get("harness") in {"agy", "grok"}
                    and isinstance(addr.get("session_id"), str)
                ):
                    self._active_agy_approvals.add((identifier(nexus_id), addr["session_id"]))
                return started_named
            _require(args, "harness", "cwd")
            if not isinstance(args.get("route", {}), dict):
                raise DeliveryError("invalid-request", "Worker route must be a JSON object")
            target = args.get("machine_id") or self.machine.machine_id
            if target != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError(
                        "invalid-request", "Remote worker launch requires a NexusID"
                    )
                forwarded = {**args, "register": False}
                # The destination names, trusts and launches in one call.
                return rpc(
                    self.machine.node(nexus_id, target),
                    operation,
                    forwarded,
                    nexus_id,
                    timeout=WORKER_NAME_RPC_TIMEOUT + LAUNCH_REPLY_TIMEOUT,
                )
            naming = self._unregistered_name(args)
            try:
                started = self.native.start(
                    args["harness"],
                    args["cwd"],
                    args.get("route", {}),
                    args.get("prompt", "Wait for messages."),
                    {key: args.get(key) for key in POSTURE_FIELDS},
                    name=naming["name"],
                )
            except TrustUncertain as exc:
                return {
                    "naming": naming,
                    "creation": {
                        "state": "not-started",
                        "reason": exc.reason,
                        "detail": exc.detail,
                    },
                    "registration": {"state": "not-attempted"},
                    "trust": exc.trust,
                    "detail": "Nothing launched; the workspace trust write is unconfirmed and "
                    "is not retried. Inspect this machine before any retry",
                }
            except DeliveryError as exc:
                applied = kept_trust(getattr(exc, "trust", None))
                if not applied:
                    raise
                raise DeliveryError(exc.reason, exc.detail + applied) from None
            return {**started, "naming": naming}
        if operation == "worker.stop":
            _require(args, "address")
            endpoint = address(args["address"])
            if not isinstance(endpoint, Thread):
                raise DeliveryError("invalid-request", "Worker stop requires a native thread")
            if endpoint.machine_id != self.machine.machine_id:
                if not nexus_id:
                    raise DeliveryError("invalid-request", "Remote worker stop requires a NexusID")
                return self._node(nexus_id, endpoint, operation, {})
            stopped = self.native.stop(endpoint)
            for key in [k for k in self._active_agy_approvals if k[1] == endpoint.session_id]:
                self._active_agy_approvals.discard(key)
                self._satellite_agy_approvals.pop(key, None)
                self._approval_probe_next.pop(key, None)
            return stopped
        if not nexus_id:
            raise DeliveryError("invalid-request", "Select an explicit NexusID for this operation")
        nexus_id = identifier(nexus_id)
        if operation == "native.discover":
            self.machine.nexus(nexus_id)
            options, timeout = self._discover_options(args)
            return self.native.discover(args.get("harness"), options, timeout)
        if operation in EVIDENCE_HARNESS:
            return self._native_evidence(operation, args, nexus_id)
        if operation == "native.update":
            return self._native_update(args, nexus_id)
        if operation.startswith("native."):
            return self._execute(operation, args, nexus_id)
        if operation == "inbox.wait":
            _require(args, "address")
            if set(args) - {"address", "timeout_seconds"}:
                raise DeliveryError(
                    "invalid-request", "inbox.wait takes address and timeout_seconds"
                )
            coord = address(args["address"])
            if not isinstance(coord, Coordinator):
                raise DeliveryError("invalid-request", "inbox.wait requires a coordinator address")
            timeout = self._wait_timeout(args)
            row = self.machine.nexus(nexus_id)
            if not row["path"]:
                return rpc(
                    row["url"],
                    "inbox.wait",
                    {"address": coord.as_dict(), "timeout_seconds": timeout},
                    nexus_id,
                    timeout=timeout + 10.0,
                )
            return self._inbox_wait(self.machine.store(nexus_id), coord, timeout)
        store = self.machine.store(nexus_id)
        if operation in EVIDENCE_HOST:
            return self._evidence(store, nexus_id, operation, args)
        if operation == "maintenance.update":
            return self._update(nexus_id, args)
        if operation == "session.list":
            return self._sessions(store, args)
        if operation == "session.discover":
            return self._discover(store, nexus_id, args)
        if operation == "session.name_sync":
            if set(args) - {"value", "timeout_seconds"}:
                raise DeliveryError("invalid-request", "Name sync takes value and timeout_seconds")
            _require(args, "value")
            timeout = self._rename_timeout(args)
            endpoint = store.lookup(args["value"])
            return {
                "address": endpoint["address"],
                "handle": endpoint["handle"],
                "native_name": self._sync_name(nexus_id, endpoint, None, timeout),
            }
        if operation == "session.cancel":
            _require(args, "value")
            value = args["value"]
            timeout, max_bytes = self._cancel_options(
                {key: v for key, v in args.items() if key != "value"},
                CANCEL_FIELDS,
            )
            if isinstance(value, dict) and value.get("harness") not in {None, "agy", "grok"}:
                raise DeliveryError(
                    "invalid-request",
                    "Active-turn cancellation is available for agy and grok sessions only",
                )
            self._adopt(store, nexus_id, value)
            endpoint = store.lookup(value)
            thread = address(endpoint["address"])
            if not isinstance(thread, Thread) or thread.harness not in {"agy", "grok"}:
                raise DeliveryError(
                    "invalid-request",
                    "Active-turn cancellation is available for agy and grok sessions only",
                )
            return self._node(
                nexus_id,
                thread,
                "native.cancel",
                {"timeout_seconds": timeout, "max_bytes": max_bytes},
            )
        if operation == "session.control":
            _require(args, "value")
            value = args["value"]
            if isinstance(value, dict) and isinstance(value.get("harness"), str):
                # Refuse a malformed control before adoption makes any native call.
                self._control_options(
                    {key: v for key, v in args.items() if key != "value"},
                    value["harness"],
                    CONTROL_FIELDS,
                )
            self._adopt(store, nexus_id, value)
            endpoint = store.lookup(value)
            thread = address(endpoint["address"])
            if not isinstance(thread, Thread):
                raise DeliveryError(
                    "invalid-request", "Controls require a registered native participant"
                )
            control, options, timeout = self._control_options(
                {key: value for key, value in args.items() if key != "value"},
                thread.harness,
                CONTROL_FIELDS,
            )
            return self._node(
                nexus_id,
                thread,
                "native.control",
                {"operation": control, "timeout_seconds": timeout, **options},
            )
        if operation in {"session.trace", "session.snapshot"}:
            _require(args, "value")
            options = self._diagnostic_options(args)
            if operation == "session.snapshot":
                options.update(self._snapshot_options(args))
            self._adopt(store, nexus_id, args["value"])
            endpoint = store.lookup(args["value"])
            thread = address(endpoint["address"])
            if not isinstance(thread, Thread):
                raise DeliveryError(
                    "invalid-request", "Diagnostics require a registered native participant"
                )
            return self._node(
                nexus_id,
                thread,
                "native." + operation.split(".")[1],
                options,
                deadline=time.monotonic() + NATIVE_BUDGET,
            )
        if operation == "machine.join":
            _require(args, "machine_id", "url")
            machine_id, url = identifier(args["machine_id"]), server_url(args["url"])
            if machine_id == self.machine.machine_id:
                raise DeliveryError(
                    "integrity-conflict", "A satellite cannot replace the host MachineID"
                )
            try:
                previous = self.machine.node(nexus_id, machine_id)
            except DeliveryError as exc:
                if exc.reason != "unavailable":
                    raise
                previous = None
            if previous and previous != url:
                try:
                    alive = rpc(previous, "health")["machine_id"] == machine_id
                except DeliveryError:
                    alive = False
                if alive:
                    raise DeliveryError(
                        "integrity-conflict",
                        "Previously bound machine URL is still live; refuse clone takeover",
                    )
            if rpc(url, "health")["machine_id"] != machine_id:
                raise DeliveryError("integrity-conflict", "Satellite URL does not match MachineID")
            self.machine.bind_node(nexus_id, machine_id, url)
            return {"nexus_id": nexus_id, "machine_id": machine_id, "url": url}
        if operation == "register":
            registered = self._register(store, args)
            return {
                **registered,
                "native_name": self._sync_name(store.nexus_id, registered, registered["handle"]),
            }
        if operation == "coordinator.create":
            _require(args, "handle")
            endpoint = Coordinator(args.get("endpoint_id") or str(uuid4()))
            return store.register(endpoint, args["handle"])
        if operation == "thread.mark_unmanaged":
            _require(args, "address")
            return store.mark_unmanaged(args["address"])
        if operation == "lookup":
            _require(args, "value")
            return store.lookup(args["value"])
        if operation == "participants":
            return {"participants": store.participants()}
        if operation == "rename":
            _require(args, "address", "handle")
            renamed = store.rename(args["address"], args["handle"])
            return {
                **renamed,
                "native_name": self._sync_name(store.nexus_id, renamed, renamed["handle"]),
            }
        if operation == "nexus.rename":
            _require(args, "name")
            return store.rename_nexus(args["name"])
        if operation == "nexus.storage":
            if args:
                raise DeliveryError("invalid-request", "nexus.storage takes no arguments")
            return store.disk_usage()
        if operation == "room.create":
            _require(args, "name")
            return store.create_room(args["name"])
        if operation == "rooms":
            return {"rooms": store.rooms()}
        if operation == "members":
            _require(args, "room")
            return {"members": store.members(args["room"])}
        if operation in {"subscribe", "unsubscribe"}:
            _require(args, "room", "address")
            getattr(store, operation)(args["room"], args["address"])
            return {"members": store.members(args["room"])}
        if operation in {"prepare", "message.limits"}:
            _require(args, "sender", "to")
            if operation == "prepare":
                _require(args, "body")
            if set(args) - PREPARE_FIELDS:
                raise DeliveryError("invalid-request", "Unknown prepare field")
            try:
                store.lookup(args["sender"])
            except DeliveryError as exc:
                raise DeliveryError("unknown-sender", exc.detail) from None
            if operation == "prepare":
                self._adopt(store, nexus_id, args["to"])
            options = {k: v for k, v in args.items() if k not in {"sender", "to", "body"}}
            envelope = store.prepare(
                args["sender"],
                args["to"],
                args.get("body", ""),
                preview=operation == "message.limits",
                **options,
            )
            if operation == "message.limits":
                return self._message_limits(store, envelope)
            if error := self._size_error(store, envelope):
                raise error
            return envelope.as_dict()
        if operation == "reply":
            _require(args, "original_id", "sender", "body")
            envelope = store.reply(args["original_id"], args["sender"], args["body"])
            if error := self._size_error(store, envelope):
                raise error
            return envelope.as_dict()
        if operation == "accept":
            _require(args, "envelope")
            if set(args) - {"envelope", "message_id", "attachments"}:
                raise DeliveryError("invalid-request", "Unknown accept field")
            envelope = Envelope.from_dict(args["envelope"])
            accepted = store.accept(
                envelope,
                args.get("message_id"),
                args.get("attachments"),
                size_error=self._size_error(store, envelope),
            )
            self.notify_inbox_waiters()
            return accepted
        if operation == "attachment.list":
            _require(args, "message_id", "requester")
            if set(args) - {"message_id", "requester"}:
                raise DeliveryError("invalid-request", "Unknown attachment.list field")
            return store.list_attachments(args["message_id"], args["requester"])
        if operation == "attachment.get":
            _require(args, "message_id", "index", "requester")
            if set(args) - {"message_id", "index", "requester"}:
                raise DeliveryError("invalid-request", "Unknown attachment.get field")
            return store.get_attachment(args["message_id"], args["index"], args["requester"])
        if operation == "acceptance.receipts":
            _require(args, "ids")
            return store.acceptance_receipts(args["ids"])
        if operation == "status":
            _require(args, "message_id")
            return store.status(args["message_id"], for_delivery=args.get("for_delivery") is True)
        if operation == "withdraw":
            _require(args, "message_id")
            return store.withdraw(args["message_id"])
        if operation == "inbox":
            _require(args, "address")
            return {"messages": store.inbox(args["address"], limit=args.get("limit", 100))}
        if operation == "acknowledge":
            _require(args, "message_id", "address")
            return store.acknowledge(args["message_id"], args["address"])
        if operation == "history":
            _require(args, "to")
            if set(args) - HISTORY_FIELDS:
                raise DeliveryError("invalid-request", "Unknown history field")
            return {
                "messages": store.history(
                    args["to"], **{k: v for k, v in args.items() if k != "to"}
                )
            }
        if operation == "topics":
            _require(args, "room")
            return {"topics": store.topics(args["room"])}
        if operation == "messages.delete":
            if set(args) - {"before", "max_bytes"}:
                raise DeliveryError("invalid-request", "Unknown messages.delete field")
            return store.purge_messages(before=args.get("before"), max_bytes=args.get("max_bytes"))
        if operation == "messages.retention":
            if set(args) - {"retain_days", "max_bytes"}:
                raise DeliveryError("invalid-request", "Unknown messages.retention field")
            if args:
                updates = {k: args[k] for k in ("retain_days", "max_bytes") if k in args}
                policy = store.set_retention(**updates)
                self._retention_next.pop(nexus_id, None)
            else:
                policy = store.retention()
            return {
                **policy,
                "sweep_interval_seconds": int(RETENTION_INTERVAL),
                "last_sweep": self._last_sweep.get(nexus_id),
            }
        raise DeliveryError("not-found", "Unknown service operation")

    @staticmethod
    def _report(store, thread: Thread, attempt: str, messages: list[dict], result: dict) -> None:
        outcome = result.get("outcome")
        if outcome not in {"pending", "uncertain", "delivered", "nonexistent", "not_delivered"}:
            raise DeliveryError(
                "invalid-state", "Executor returned an unsupported transport outcome"
            )
        for message in messages:
            evidence = {
                **result.get("evidence", {}),
                "message_id": message["message_id"],
                "recipient": thread.as_dict(),
                "source": "native-executor",
                "detail": result["detail"],
            }
            try:
                store.report(message["message_id"], thread, attempt, outcome, evidence)
            except DeliveryError as exc:
                if exc.reason == "not-found":
                    continue
                if exc.reason not in {"stale-attempt", "invalid-state"}:
                    raise
                current = store.status(message["message_id"])
                copy = next(r for r in current["deliveries"] if r["recipient"] == thread.as_dict())
                if copy["state"] not in {
                    "delivered",
                    "withdrawn",
                    "unsubscribed",
                    "unmanaged",
                    "bounced",
                    "dead_letter",
                    "not_delivered",
                }:
                    raise

    def _due(self, key: tuple) -> bool:
        return self._clock() >= self._waiting.get(key, (0, 0))[0]

    def _backoff(self, key: tuple) -> None:
        delay = min(60.0, max(2.0, self._waiting.get(key, (0, 1))[1] * 2))
        self._waiting[key] = (self._clock() + delay, delay)

    def _purge_due(self, store: Any) -> None:
        now = self._clock()
        if now < self._retention_next.get(store.nexus_id, 0.0):
            return
        days, max_bytes = store.retention_policy()
        if days is not None or max_bytes is not None:
            swept_at = self._wall_clock().astimezone(UTC)
            before = retention_cutoff(days, swept_at)
            result = store.purge_messages(before=before, max_bytes=max_bytes)
            self._last_sweep[store.nexus_id] = {
                **result,
                "swept_at": swept_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
            }
            if result["target_reached"] is False:
                logger.warning(
                    "Rolling retention could not reach max_bytes=%d in nexus %s "
                    "(total_bytes=%d, reason=%s, skipped_in_flight=%d)",
                    max_bytes,
                    store.nexus_id,
                    result["total_bytes"],
                    result["unreached_reason"],
                    result["skipped_in_flight"],
                )
            elif result["deleted_messages"]:
                logger.info(
                    "Rolling retention deleted %d message(s) in nexus %s (total_bytes=%d)",
                    result["deleted_messages"],
                    store.nexus_id,
                    result["total_bytes"],
                )
        self._retention_next[store.nexus_id] = self._clock() + RETENTION_INTERVAL

    def _run_machine_sweep(self, *, force: bool = False) -> None:
        now = self._clock()
        if not force and now < self._machine_retention_next:
            return
        days, max_bytes = self.machine.retention_policy()
        if days is not None or max_bytes is not None:
            swept_at = self._wall_clock().astimezone(UTC)
            before = retention_cutoff(days, swept_at)
            result = self.machine.purge_local(before=before, max_bytes=max_bytes)
            self._machine_last_sweep = {
                **result,
                "swept_at": swept_at.isoformat(timespec="microseconds").replace("+00:00", "Z"),
            }
            if result["target_reached"] is False:
                logger.warning(
                    "Machine local retention could not reach max_bytes=%d on %s "
                    "(total_bytes=%d, reason=%s, protected_attempts=%d, protected_outbox=%d)",
                    max_bytes,
                    self.machine.machine_id,
                    result["total_bytes"],
                    result["unreached_reason"],
                    result["protected_attempts"],
                    result["protected_outbox"],
                )
        if self.log_manager is not None:
            self.log_manager.prune()
        self._machine_retention_next = self._clock() + RETENTION_INTERVAL

    def tick(self) -> None:
        """Admit pending mail first, then reconcile within the budget."""
        if self.stopping.is_set():
            return
        self._complete_agy_deliveries()
        self._run_machine_sweep()
        work: list[tuple[tuple, Any, Thread]] = []
        for nexus in self.machine.nexuses():
            if self.stopping.is_set():
                return
            if not nexus["path"]:
                continue
            store = self.machine.store(nexus["id"])
            self._purge_due(store)
            for endpoint in store.participants():
                if self.stopping.is_set():
                    return
                if "harness" not in endpoint["address"]:
                    continue
                thread = Thread(**endpoint["address"])
                if endpoint["managed"]:
                    self._dispatch_pending(store, endpoint, thread)
                work.append(((store.nexus_id, canonical_address(thread)), store, thread))
        if not self.stopping.is_set():
            self._reconcile_due(work)
        if not self.stopping.is_set():
            self._poll_fenric_approvals(work)

    def _poll_fenric_approvals(self, work: list[tuple[tuple, Any, Thread]]) -> None:
        """Periodically observe active local agy/grok workers when fenric_availability holds."""
        if not self._active_agy_approvals:
            return
        now = self._clock()
        probed = 0
        hosted_nexuses: set[str] = set()
        for (nexus_id, _), store, thread in work:
            hosted_nexuses.add(nexus_id)
            if self.stopping.is_set() or probed >= 2:
                return
            if (
                thread.harness not in {"agy", "grok"}
                or thread.machine_id != self.machine.machine_id
            ):
                continue
            key = (nexus_id, thread.session_id)
            if key not in self._active_agy_approvals:
                continue
            if not self.native.vendor.has_feature(thread.harness, "fenric_availability"):
                continue
            if now < self._approval_probe_next.get(key, 0.0):
                continue
            self._approval_probe_next[key] = now + 5.0
            probed += 1
            try:
                endpoint = store.lookup(thread.as_dict())
                obs = self.native.diagnostic(
                    "observe",
                    thread,
                    endpoint["route"],
                    deadline=time.monotonic() + 2.0,
                )
                if obs.get("status") == "ok" and isinstance(obs.get("data"), dict):
                    act = obs["data"].get("activity")
                    act_state = act.get("state") if isinstance(act, dict) else None
                    if act_state not in {"executing", "awaiting_approval"}:
                        self._active_agy_approvals.discard(key)
                        self._satellite_agy_approvals.pop(key, None)
                        self._approval_probe_next.pop(key, None)
                    self._notify_fenric_availability(
                        nexus_id,
                        thread,
                        obs["data"].get("permissions"),
                        handle=endpoint.get("handle"),
                    )
                else:
                    self._active_agy_approvals.discard(key)
                    self._satellite_agy_approvals.pop(key, None)
                    self._approval_probe_next.pop(key, None)
            except DeliveryError:
                self._active_agy_approvals.discard(key)
                self._satellite_agy_approvals.pop(key, None)
                self._approval_probe_next.pop(key, None)
        for key, thread in list(self._satellite_agy_approvals.items()):
            if self.stopping.is_set() or probed >= 2:
                return
            nexus_id, _ = key
            if nexus_id in hosted_nexuses:
                self._satellite_agy_approvals.pop(key, None)
                continue
            if key not in self._active_agy_approvals:
                self._satellite_agy_approvals.pop(key, None)
                continue
            if (
                thread.harness not in {"agy", "grok"}
                or thread.machine_id != self.machine.machine_id
                or not self.native.vendor.has_feature(thread.harness, "fenric_availability")
            ):
                self._active_agy_approvals.discard(key)
                self._satellite_agy_approvals.pop(key, None)
                self._approval_probe_next.pop(key, None)
                continue
            if now < self._approval_probe_next.get(key, 0.0):
                continue
            self._approval_probe_next[key] = now + 5.0
            probed += 1
            try:
                endpoint = self._host_call(
                    nexus_id,
                    "lookup",
                    {"value": thread.as_dict()},
                    deadline=time.monotonic() + 2.0,
                )
            except DeliveryError as exc:
                if exc.reason in {"not-found", "unknown-destination", "foreign-nexus"}:
                    self._active_agy_approvals.discard(key)
                    self._satellite_agy_approvals.pop(key, None)
                    self._approval_probe_next.pop(key, None)
                continue
            try:
                obs = self.native.diagnostic(
                    "observe",
                    thread,
                    endpoint["route"],
                    deadline=time.monotonic() + 2.0,
                )
                if obs.get("status") == "ok" and isinstance(obs.get("data"), dict):
                    act = obs["data"].get("activity")
                    act_state = act.get("state") if isinstance(act, dict) else None
                    if act_state not in {"executing", "awaiting_approval"}:
                        self._active_agy_approvals.discard(key)
                        self._satellite_agy_approvals.pop(key, None)
                        self._approval_probe_next.pop(key, None)
                    self._notify_fenric_availability(
                        nexus_id,
                        thread,
                        obs["data"].get("permissions"),
                        handle=endpoint.get("handle"),
                    )
                else:
                    self._active_agy_approvals.discard(key)
                    self._satellite_agy_approvals.pop(key, None)
                    self._approval_probe_next.pop(key, None)
            except DeliveryError:
                self._active_agy_approvals.discard(key)
                self._satellite_agy_approvals.pop(key, None)
                self._approval_probe_next.pop(key, None)

    @staticmethod
    def _rotation(keys: list[tuple], cursor: tuple | None) -> list[tuple]:
        """Sorted keys strictly after the cursor, then the rest: a vanished cursor still resumes."""
        ordered = sorted(set(keys))
        if cursor is None:
            return ordered
        return [k for k in ordered if k > cursor] + [k for k in ordered if k <= cursor]

    def _reconcile_due(self, work: list[tuple[tuple, Any, Thread]]) -> None:
        started = self._clock()
        targets = {}
        for (nexus_id, recipient), store, thread in work:
            for row in store.unresolved(thread):
                targets[(nexus_id, recipient, row["attempt"])] = (store, thread)
        self._fresh = {key: at for key, at in self._fresh.items() if key in targets}
        self._waiting = {
            key: value for key, value in self._waiting.items() if len(key) != 3 or key in targets
        }
        queues = {
            True: iter([key for key, at in self._fresh.items() if started >= at]),
            False: iter(self._rotation(list(targets), self._reconcile_cursor)),
        }
        # Admissions alternate between fresh attempts and the backlog rotation, and the
        # class admitted first alternates by tick, so neither can starve the other.
        self._fresh_leads = fresh = not self._fresh_leads
        tried: set[tuple] = set()
        while True:
            key = next(queues[fresh], None)
            if key is None:
                fresh = not fresh
                key = next(queues[fresh], None)
                if key is None:
                    return
            if self.stopping.is_set() or self._clock() - started >= RECONCILE_BUDGET:
                return
            if key in tried or not self._due(key):
                continue
            store, thread = targets[key]
            if thread in self._agy_deliveries:
                # Older uncertain receipts stay eligible after this session's live attempt drains.
                continue
            attempt = key[2]
            copies = [r for r in store.unresolved(thread) if r["attempt"] == attempt]
            if not copies:
                continue
            # The refresh can take a while; recheck both admission limits after it.
            if self.stopping.is_set() or self._clock() - started >= RECONCILE_BUDGET:
                return
            # Any admission once eligible consumes the one fresh try; only the rotation
            # moves its cursor.
            tried.add(key)
            if self._fresh.get(key, started) <= started:
                self._fresh.pop(key, None)
            if not fresh:
                self._reconcile_cursor = key
            fresh = not fresh
            try:
                result = self._node(
                    store.nexus_id, thread, "native.reconcile", {"attempt": attempt}
                )
                self._report(store, thread, attempt, copies, result)
                if result["outcome"] == "uncertain":
                    self._backoff(key)
                else:
                    self._waiting.pop(key, None)
            except DeliveryError:
                self._backoff(key)
                logger.info(
                    "Native reconciliation remains unavailable for %s", canonical_address(thread)
                )

    def _dispatch_pending(self, store: Any, endpoint: dict, thread: Thread) -> None:
        acp = thread.harness in {"agy", "grok"}
        if acp and (
            thread in self._agy_deliveries or len(self._agy_deliveries) >= AGY_DELIVERY_SLOTS
        ):
            return
        pending_key = (store.nexus_id, canonical_address(thread))
        if not store.inbox(thread, limit=1) or not self._due(pending_key):
            return
        if acp:
            self._active_agy_approvals.add((store.nexus_id, thread.session_id))
            future = self._agy_executor.submit(self._deliver_pending, store, endpoint, thread)
            self._agy_deliveries[thread] = (store.nexus_id, future)
        else:
            result = self._deliver_pending(store, endpoint, thread)
            self._delivery_progress(store.nexus_id, thread, result)

    def _complete_agy_deliveries(self, *, drain: bool = False) -> None:
        for thread, (nexus_id, future) in list(self._agy_deliveries.items()):
            if not drain and not future.done():
                continue
            del self._agy_deliveries[thread]
            try:
                self._delivery_progress(nexus_id, thread, future.result())
            except Exception:
                if not drain:
                    raise
                logger.exception("AGY delivery ended with unresolved durable evidence")

    def _delivery_progress(
        self, nexus_id: str, thread: Thread, result: DeliveryProgress | None
    ) -> None:
        # Only the dispatcher updates the retry and reconciliation schedules.
        if result is None:
            return
        deferred, uncertain_attempt = result
        pending_key = (nexus_id, canonical_address(thread))
        if deferred:
            self._backoff(pending_key)
        else:
            self._waiting.pop(pending_key, None)
        if uncertain_attempt is not None:
            self._fresh[(*pending_key, uncertain_attempt)] = self._clock() + FRESH_RECEIPT_DELAY

    def _deliver_pending(
        self, store: Any, endpoint: dict, thread: Thread
    ) -> DeliveryProgress | None:
        route = endpoint["route"]
        if self.stopping.is_set():
            return
        try:
            readiness = (
                self.native.probe(thread, route).as_dict()
                if thread.machine_id == self.machine.machine_id
                else self._node(
                    store.nexus_id,
                    thread,
                    "native.probe",
                    {"route": route},
                )
            )
        except DeliveryError as exc:
            readiness = NativeResult("pending", exc.detail).as_dict()
        if readiness["outcome"] not in {"ready", "nonexistent"}:
            store.note_pending(thread, readiness["detail"])
            return True, None
        if self.stopping.is_set():
            return
        limit = self._prompt_limit(store.nexus_id, thread, time.monotonic() + 4)
        if self.stopping.is_set():
            return
        tranche = store.reserve(
            thread, max_bytes=Native.message_budget(store.nexus_id, thread, limit)
        )
        if tranche is None:
            return True, None
        attempt, messages = tranche["attempt"], tranche["messages"]
        transmitting = False
        try:
            if readiness["outcome"] == "nonexistent":
                result = readiness
            else:
                messages = store.begin_transmission(attempt)
                transmitting = bool(messages)
                if not messages:
                    return
                try:
                    result = self._node(
                        store.nexus_id,
                        thread,
                        "native.deliver",
                        {"attempt": attempt, "messages": messages},
                    )
                except RpcUnavailable as exc:
                    result = NativeResult(
                        "uncertain" if exc.may_have_sent else "pending", exc.detail
                    ).as_dict()
                except DeliveryError as exc:
                    # service-stopping comes only from the destination's entry gate,
                    # before any side effect, so nothing was sent.
                    result = NativeResult(
                        "pending" if exc.reason == "service-stopping" else "uncertain",
                        exc.detail
                        if exc.reason == "service-stopping"
                        else "Executor result unresolved: " + exc.detail,
                    ).as_dict()
            self._report(store, thread, attempt, messages, result)
            uncertain_attempt = (
                attempt if transmitting and result["outcome"] == "uncertain" else None
            )
            return result["outcome"] == "pending", uncertain_attempt
        except DeliveryError as exc:
            self._report(
                store,
                thread,
                attempt,
                messages,
                NativeResult("uncertain" if transmitting else "pending", exc.detail).as_dict(),
            )
            return True, None

    def drain_deliveries(self) -> None:
        """Finish the stopped dispatcher's owned deliveries before releasing machine custody."""
        self._agy_executor.shutdown()
        self._complete_agy_deliveries(drain=True)

    def recover(self) -> None:
        self.machine.migrate()
        for nexus in self.machine.nexuses():
            if nexus["path"]:
                store = self.machine.store(nexus["id"])
                store.migrate()
                # Recover abandoned work while the existing AGY jobs keep their reservations.
                store.recover(
                    active_recipients=tuple(
                        thread
                        for thread, (nexus_id, _) in self._agy_deliveries.items()
                        if nexus_id == nexus["id"]
                    )
                )
        if self.log_manager is not None:
            self.log_manager.prune()


def canonical_address(thread: Thread) -> str:
    return thread.machine_id + "/" + thread.harness + "/" + thread.session_id


def create_app(
    service: Service, *, polling: bool = True, advertised_url: str | None = None
) -> Starlette:
    from folded.mcp import create_mcp

    async def handle(request: Request) -> JSONResponse:
        try:
            payload = await request.json()
        except ValueError as exc:
            return JSONResponse(
                {
                    "error": {
                        "reason": "invalid-request",
                        "detail": "Malformed JSON body: " + str(exc),
                    }
                },
                status_code=400,
            )
        try:
            if not isinstance(payload, dict) or set(payload) != {
                "operation",
                "arguments",
                "nexus_id",
            }:
                raise DeliveryError(
                    "invalid-request", "RPC requires operation, arguments and nexus_id"
                )
            result = await asyncio.to_thread(
                service.call, payload["operation"], payload["arguments"], payload["nexus_id"]
            )
            return JSONResponse({"result": result})
        except DeliveryError as exc:
            error = {"reason": exc.reason, "detail": exc.detail}
            if isinstance(exc, MessageTooLarge):
                error["correction"] = exc.correction
            return JSONResponse({"error": error}, status_code=400)

    async def health(request: Request) -> JSONResponse:
        try:
            return JSONResponse(await asyncio.to_thread(service.call, "health"))
        except DeliveryError as exc:
            return JSONResponse(
                {"error": {"reason": exc.reason, "detail": exc.detail}}, status_code=500
            )

    async def dispatch() -> None:
        while not service.stopping.is_set():
            try:
                await asyncio.to_thread(service.tick)
            except Exception:
                logger.exception("Dispatcher iteration failed; durable copies remain inspectable")
                # No tick is concurrently active here. Recover only its unfinished reservations.
                await asyncio.to_thread(service.recover)
            if service.stopping.is_set():
                return
            await asyncio.sleep(1)

    async def dispatch_events() -> None:
        while not service.stopping.is_set():
            try:
                await asyncio.to_thread(service.events.tick)
            except Exception:
                logger.error("Event dispatcher iteration failed; private state retained")
            if not service.stopping.is_set():
                await asyncio.sleep(1)

    mcp = create_mcp(Client(service.machine))
    advertised_url = server_url(advertised_url or service.machine.info()["server_url"])
    origin = urlsplit(advertised_url)
    security = TransportSecuritySettings(
        allowed_hosts=[origin.netloc, "127.0.0.1:*", "localhost:*", "[::1]:*"],
        allowed_origins=[advertised_url],
    )
    mcp_app = mcp.streamable_http_app(json_response=True, transport_security=security)

    @asynccontextmanager
    async def lifespan(app: Starlette):
        with service.machine.server_lock():
            service.machine.configure_url(advertised_url)
            await asyncio.to_thread(service.recover)
            async with mcp.session_manager.run():
                task = asyncio.create_task(dispatch()) if polling else None
                events_task = asyncio.create_task(dispatch_events()) if polling else None
                try:
                    yield
                finally:
                    if task:
                        service.stopping.set()
                        service.notify_inbox_waiters()
                        # Drain the native writer before releasing the machine lock.
                        await task
                    await asyncio.to_thread(service.drain_deliveries)
                    if events_task:
                        await events_task

    return Starlette(
        routes=[
            Route("/rpc", handle, methods=["POST"]),
            Route("/health", health),
            Mount("/", app=mcp_app),
        ],
        lifespan=lifespan,
    )
