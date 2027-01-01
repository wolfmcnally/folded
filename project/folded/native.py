"""Thin native executors: exact sessions, bounded I/O and durable no-replay fences."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from uuid import uuid4

from websockets.exceptions import WebSocketException
from websockets.sync.client import unix_connect

from folded.launch import LaunchJournal, background_id, launch_output
from folded.machine import Machine
from folded.model import (
    AGY_PREINPUT_RESUME_REASONS,
    GROK_PREINPUT_RESUME_REASONS,
    DeliveryError,
    Thread,
    canonical,
    compact_harness_evidence,
    identifier,
    name,
    utc_now,
)
from folded.vendor import (
    AGY_DELIVER_TIMEOUT,
    CLEANUP_MARGIN,
    MAX_PROMPT,
    WORKER_NAME_SOURCES,
    HarnessClient,
    HarnessFailure,
    control_lock_wait,
    revival_features,
    scrub,
    validate_codex_endpoint,
)

NATIVE_BUDGET = 10.0
# AGY gets the full Harness delivery budget even after the ordinary lock wait, with room
# for reading the prompt limit and for the consumer to collect the subprocess reply.
AGY_DELIVERY_BUDGET = NATIVE_BUDGET + AGY_DELIVER_TIMEOUT + CLEANUP_MARGIN
# Existing reservation for the native delivery header and request encoding.
MESSAGE_ARRAY_BYTES = MAX_PROMPT - 8192
# Each worker_trust call (a dry run, then at most one apply) keeps the whole creation inside
# the caller's launch reply budget.
TRUST_BUDGET = 5.0
# A new Claude row's start stamp (ms) may precede Folded's own clock read by this much.
LAUNCH_CLOCK_SLACK_MS = 2000
# Reading the default Codex endpoint needs no complete page; the first page carries it.
ENDPOINT_BUDGET = 3.0
# Harness's exact-ID observation of a session absent from this machine's native storage.
ABSENT_REASONS = frozenset({"unknown-session", "native-session-not-loaded"})
CONTROL_RESULT_FIELDS = (
    "status",
    "dispatch",
    "cleanup",
    "reason",
    "data",
    "partial",
    "truncated",
    "observed_at",
    "evidence",
)
# Codex app-server ThreadStartParams/Response (0.166.0). Only narrowing sandbox is offered:
# a Folded caller never gains file or network access beyond the user's configured default.
CODEX_SANDBOX = {"read-only": "readOnly"}
CODEX_APPROVAL = frozenset({"untrusted", "on-request", "never"})
POSTURE_FIELDS = ("model", "effort", "sandbox", "approval_policy")
# The levels claude 2.1.322 documents for --effort. A background launch returns before the model
# is used, so an unknown effort is refused here rather than discovered later; the model itself
# cannot be checked locally and stays requested-only.
CLAUDE_EFFORT = ("low", "medium", "high", "xhigh", "max")
# Codex effort names are open-ended (the installed app server validates them); Folded checks
# only the shape Harness's own creation command accepts. agy thought levels are checked by
# Harness against the native advertisement, so the same shape applies.
CODEX_EFFORT = re.compile(r"[A-Za-z][A-Za-z0-9_-]*")
# One agy create (harness.v1 "create" budget is at most 25 s); it and the trust step must
# finish inside the nexus host's launch reply wait.
AGY_CREATE_BUDGET = 20.0
AGY_LAUNCH_BUDGET = 38.0


def scrubbed(value: Any) -> Any:
    """Remove known credential syntax and terminal controls from every string value, without
    claiming that arbitrary prose can be made non-sensitive."""
    if isinstance(value, str):
        return scrub(value)
    if isinstance(value, list):
        return [scrubbed(item) for item in value]
    if isinstance(value, dict):
        return {key: scrubbed(item) for key, item in value.items()}
    return value


def control_failure(exc: HarnessFailure) -> dict:
    """A control that may have mutated stays uncertain; anything else did not start."""
    return {
        "status": "uncertain" if exc.possible else "unavailable",
        "dispatch": "possible" if exc.possible else "not_started",
        "cleanup": exc.details.get("cleanup", "unknown") if exc.possible else "not_needed",
        "reason": exc.reason,
        "data": {},
        "partial": True,
        "truncated": False,
        "evidence": [],
    }


def evidence_failure(reason: str, details: dict | None = None) -> dict:
    """A read-only evidence call that produced no Harness result; the same keys as a result.
    Once a Harness process ran, its own cleanup and exit evidence are kept, never not_needed."""
    process = (
        {key: details.get(key) for key in ("returncode", "cleanup", "reason")} if details else None
    )
    return {
        **control_failure(HarnessFailure(reason)),
        "cleanup": details.get("cleanup", "unknown") if details else "not_needed",
        "observed_at": None,
        "consumer_process": process,
    }


def launch_posture(harness: str, posture: dict | None) -> dict:
    """Validate the requested creation settings: model and effort are required for every
    harness and never defaulted; sandbox and approval_policy are optional Codex narrowing."""
    if posture is None:
        posture = {}
    if not isinstance(posture, dict):
        raise DeliveryError("invalid-request", "Launch settings must be an object")
    requested = {key: value for key, value in posture.items() if value is not None}
    if set(requested) - set(POSTURE_FIELDS):
        raise DeliveryError(
            "invalid-request", "Launch settings are model, effort, sandbox, approval_policy"
        )
    missing = [key for key in ("model", "effort") if key not in requested]
    if missing:
        raise DeliveryError(
            "invalid-request",
            "Worker creation requires an explicit "
            + " and ".join(missing)
            + "; no provider default is used and nothing was launched",
        )
    for key, value in requested.items():
        if (
            not isinstance(value, str)
            or not value
            or value != value.strip()
            or len(value) > 128
            or any(ord(char) < 32 or ord(char) == 127 for char in value)
        ):
            raise DeliveryError("invalid-request", f"Launch setting {key} must be a plain value")
    if harness in {"codex", "agy", "grok"} and not CODEX_EFFORT.fullmatch(requested["effort"]):
        raise DeliveryError(
            "invalid-request",
            ("Codex" if harness == "codex" else harness)
            + " effort must match [A-Za-z][A-Za-z0-9_-]*; nothing was launched",
        )
    if harness == "claude" and requested["effort"] not in CLAUDE_EFFORT:
        raise DeliveryError(
            "invalid-request",
            "Claude effort is one of " + ", ".join(CLAUDE_EFFORT) + "; nothing was launched",
        )
    if harness in {"claude", "agy", "grok"} and {"sandbox", "approval_policy"} & set(requested):
        raise DeliveryError(
            "invalid-request",
            "sandbox and approval_policy are Codex-only; no "
            + ("Claude" if harness == "claude" else harness)
            + " launch was attempted",
        )
    if "sandbox" in requested and requested["sandbox"] not in CODEX_SANDBOX:
        raise DeliveryError(
            "invalid-request", "Folded launches may only narrow the Codex sandbox to read-only"
        )
    if "approval_policy" in requested and requested["approval_policy"] not in CODEX_APPROVAL:
        raise DeliveryError(
            "invalid-request", "Codex approval_policy is untrusted, on-request or never"
        )
    return {key: requested[key] for key in POSTURE_FIELDS if key in requested}


def codex_start_params(cwd: str, requested: dict) -> dict:
    params: dict[str, Any] = {
        "cwd": cwd,
        "ephemeral": False,
        "model": requested["model"],
        "config": {"model_reasoning_effort": requested["effort"]},
    }
    if "sandbox" in requested:
        params["sandbox"] = requested["sandbox"]
    if "approval_policy" in requested:
        params["approvalPolicy"] = requested["approval_policy"]
    return params


def codex_effective(created: dict) -> dict:
    """Project the first-party thread/start response; never a model self-report."""
    sandbox = created.get("sandbox")
    return {
        "model": created.get("model"),
        "model_provider": created.get("modelProvider"),
        "effort": created.get("reasoningEffort"),
        "sandbox": sandbox.get("type") if isinstance(sandbox, dict) else None,
        "sandbox_policy": sandbox if isinstance(sandbox, dict) else None,
        "approval_policy": created.get("approvalPolicy"),
    }


def posture_mismatches(requested: dict, effective: dict) -> list[str]:
    expected = {
        **requested,
        **({"sandbox": CODEX_SANDBOX[requested["sandbox"]]} if "sandbox" in requested else {}),
    }
    return [
        f"{key}: requested {expected[key]!r}, effective {effective.get(key)!r}"
        for key in POSTURE_FIELDS
        if key in expected and effective.get(key) != expected[key]
    ]


def remaining(deadline: float) -> float:
    value = deadline - time.monotonic()
    if value <= 0:
        raise TimeoutError("Native operation deadline expired")
    return value


def is_handle(value: object) -> bool:
    """True only for text that is already exactly a valid handle; never normalizes."""
    if not isinstance(value, str):
        return False
    try:
        return name(value) == value
    except DeliveryError:
        return False


@dataclass(frozen=True)
class NativeResult:
    outcome: str
    detail: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict:
        return asdict(self)


class NativeRequest(Exception):
    """A native request that Folded must never answer on the operator's behalf."""


class CodexRpcError(Exception):
    """An RPC refusal does not by itself establish native absence or lost management."""


class NotStarted(DeliveryError):
    """A launch refusal raised before any native effect was attempted: affirmative proof that
    nothing ran, so a reserved name may be freed. Every other launch failure is uncertain."""


class TrustUncertain(DeliveryError):
    """The workspace trust write may have happened: nothing launched, nothing retries, and a
    reserved name stays reserved. Not a NotStarted, so no caller can free the name on it."""

    def __init__(self, detail: str, trust: dict) -> None:
        super().__init__("unavailable", detail)
        self.trust = trust


# Harness worker_trust pre-write refusals about this workspace's scope or the configuration's
# safety: the start refuses as an invalid request, and nothing native ran.
TRUST_SCOPE_REFUSALS = frozenset(
    {
        "cwd-unavailable",
        "trust-protected-scope",
        "trust-directory-mismatch",
        "trust-directory-changed",
        "trust-management-repo-subdirectory",
        "trust-topology-unqualified",
        "trust-config-selection-unqualified",
        "trust-config-invalid",
        "trust-config-unsafe",
        "trust-config-busy",
        "trust-plan-changed",
        "trust-config-changed",
    }
)
# The one refusal that makes a workspace ineligible for automatic trust instead of refusing
# the start (phase E4): Claude's own trust enforcement then decides, as before this step.
TRUST_INELIGIBLE = "trust-management-repo-subdirectory"
# A submodule or nested repository whose exact stored bit Harness observed true keeps the
# unchanged native launch (operator-approved correction, 2026-11-24); Claude still verifies.
TRUST_OBSERVED_TOPOLOGY = "trust-topology-unqualified"
# Apply refusals about an existing correlation receipt: the earlier attempt's outcome is not
# established, so they are uncertain, never pre-effect.
TRUST_RECEIPT_UNSETTLED = frozenset({"trust-receipt-invalid", "trust-receipt-mismatch"})


def trust_correlation(scope: str, token: str) -> str:
    """One apply's Harness correlation, domain-separated and bound to the exact nexus and
    reservation token (or, unregistered, to a fresh token that is never reused)."""
    return hashlib.sha256(
        b"folded.worker-trust.v1\0" + scope.encode() + b"\0" + token.encode()
    ).hexdigest()


# Failures after Codex thread/start: the thread exists, so these never mean "not created".
CODEX_AFTER_CREATE = (
    OSError,
    TimeoutError,
    ValueError,
    KeyError,
    TypeError,
    CodexRpcError,
    WebSocketException,
    NativeRequest,
)


class CodexConnection:
    def __init__(self, endpoint: str, deadline: float) -> None:
        try:
            self.path = Path(validate_codex_endpoint(endpoint))
        except ValueError as exc:
            raise DeliveryError("invalid-request", str(exc)) from None
        self.deadline = deadline
        self.sequence = 0
        self.context = None
        self.ws = None

    def __enter__(self) -> CodexConnection:
        self.context = unix_connect(
            str(self.path),
            open_timeout=remaining(self.deadline),
            close_timeout=0.1,
            max_size=4 * 1024 * 1024,
        )
        self.ws = self.context.__enter__()
        try:
            self.request(
                "initialize",
                {
                    "clientInfo": {"name": "folded", "version": "0.4.0"},
                    "capabilities": {"experimentalApi": True},
                },
            )
            self.ws.socket.settimeout(remaining(self.deadline))
            self.ws.send(canonical({"method": "initialized"}))
        except BaseException:
            self.context.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, *args: Any) -> None:
        self.context.__exit__(*args)

    def request(self, method: str, params: dict) -> dict:
        self.sequence += 1
        request_id = self.sequence
        self.ws.socket.settimeout(remaining(self.deadline))
        encoded = canonical({"id": request_id, "method": method, "params": params})
        self.ws.send(encoded)
        while True:
            value = json.loads(self.ws.recv(timeout=remaining(self.deadline)))
            if not isinstance(value, dict):
                raise CodexRpcError("Unrecognized native response")
            if "method" in value and "id" in value:
                # Never grant, deny or invent a reply to native approval/input requests.
                raise NativeRequest(str(value["method"]))
            if value.get("id") != request_id:
                continue
            if "error" in value:
                raise CodexRpcError("The native server refused " + method)
            result = value.get("result")
            if not isinstance(result, dict):
                raise CodexRpcError("Unrecognized native result")
            return result


class Native:
    def __init__(
        self, machine: Machine, *, claude_command: str = "claude", claude_config: Path | None = None
    ) -> None:
        self.machine = machine
        self.claude_command = claude_command
        self._claude_config_override = claude_config
        self.claude_config = claude_config or Path(
            os.environ.get("CLAUDE_CONFIG_DIR", Path.home() / ".claude")
        )
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        # One provider update at a time per vendor on this machine; a second caller refuses.
        self._update_locks = {
            "claude": threading.Lock(),
            "codex": threading.Lock(),
            "agy": threading.Lock(),
            "grok": threading.Lock(),
        }
        self.vendor = HarnessClient(machine.root, claude_config=claude_config)
        self.launches = LaunchJournal(machine.root, machine.machine_id)

    def launch_attempts(self) -> list[dict]:
        return self.launches.list()

    def _launch_result(
        self,
        attempt: dict,
        kind: str,
        *,
        returncode: int | None = None,
        stdout: str | bytes | None = None,
        stderr: str | bytes | None = None,
        error_number: int | None = None,
        short_id: str | None = None,
    ) -> tuple[dict, bool]:
        value = {
            "kind": kind,
            "returncode": returncode,
            "errno": error_number,
            "observed_at": utc_now(),
            "native_short_id": short_id,
            "stdout": launch_output(stdout),
            "stderr": launch_output(stderr),
            "state": "refused" if kind in {"spawn-error", "roster-unavailable"} else "unconfirmed",
        }
        try:
            self.launches.write(attempt["launch_attempt_id"], "result", value)
        except OSError:
            return value, False
        return value, True

    @staticmethod
    def _launch_error(
        attempt: dict, diagnostic: dict, retained: bool, context: str = ""
    ) -> DeliveryError:
        status = (
            f"exit {diagnostic['returncode']}"
            if diagnostic["returncode"] is not None
            else diagnostic["kind"]
        )
        if diagnostic["errno"] is not None:
            status += f" (errno {diagnostic['errno']})"
        messages = (
            diagnostic["stdout"]["normalized_messages"]
            + diagnostic["stderr"]["normalized_messages"]
        )
        return DeliveryError(
            "unavailable",
            f"Native lifecycle launch {status}; launch_attempt {attempt['launch_attempt_id']}; "
            + "; ".join(messages or ["Arbitrary native output omitted; no recognized diagnostic."])
            + ("; redacted result retained" if retained else "; diagnostic retention unavailable")
            + ("; " + context if context else "")
            + (
                "; native execution not started"
                if diagnostic["state"] == "refused"
                else "; native execution unconfirmed"
            )
            + "; inspect worker list, launch attempts and native evidence before any retry",
        )

    def _start_claude(
        self,
        cwd: str,
        route: dict,
        prompt: str,
        requested: dict,
        deadline: float,
        name: str | None = None,
        reservation: str | None = None,
    ) -> dict:
        if set(route) - {"cwd"}:
            raise NotStarted("invalid-request", "Claude launch route fields are cwd only")
        try:
            attempt = self.launches.begin(cwd, requested, name, reservation)
        except OSError:
            raise NotStarted(
                "unavailable", "Cannot retain native launch fence; no launch attempted"
            ) from None
        # A resolved worker name is not a unique token, so the new row must also be one this
        # launch created: absent before it, with a start stamp from now on. The roster read
        # follows the fence and precedes any launch, so its failure means nothing started.
        try:
            prior = self._agents(route, deadline)
        except (OSError, ValueError, subprocess.SubprocessError, TimeoutError):
            diagnostic, retained = self._launch_result(attempt, "roster-unavailable")
            error = self._launch_error(
                attempt, diagnostic, retained, "Native session roster unavailable before launch"
            )
            raise NotStarted(error.reason, error.detail) from None
        prior_sessions = {row.get("sessionId") for row in prior}
        prior_ids = {row.get("id") for row in prior}
        launched_after = int(time.time() * 1000) - LAUNCH_CLOCK_SLACK_MS
        self._dispatching(attempt)
        try:
            result = self._claude(
                [
                    "--bg",
                    "--name",
                    attempt["correlation_name"],
                    "--model",
                    requested["model"],
                    "--effort",
                    requested["effort"],
                    prompt,
                ],
                cwd,
                deadline,
            )
        except subprocess.TimeoutExpired as exc:
            diagnostic, retained = self._launch_result(
                attempt, "timeout", stdout=exc.stdout, stderr=exc.stderr
            )
            raise self._launch_error(attempt, diagnostic, retained) from None
        except (FileNotFoundError, PermissionError, TimeoutError) as exc:
            diagnostic, retained = self._launch_result(
                attempt, "spawn-error", error_number=getattr(exc, "errno", None)
            )
            raise self._launch_error(attempt, diagnostic, retained) from None
        except (OSError, subprocess.SubprocessError) as exc:
            diagnostic, retained = self._launch_result(
                attempt, "launch-error", error_number=getattr(exc, "errno", None)
            )
            raise self._launch_error(attempt, diagnostic, retained) from None
        short_id = background_id(result.stdout or "")
        diagnostic, retained = self._launch_result(
            attempt,
            "native-exit",
            returncode=result.returncode,
            stdout=result.stdout,
            stderr=result.stderr,
            short_id=short_id,
        )
        if result.returncode or not retained or short_id is None or short_id in prior_ids:
            raise self._launch_error(
                attempt, diagnostic, retained, "Native identity is unconfirmed"
            )
        try:
            launched_session = None
            live_identity = None
            while True:
                rows = [row for row in self._agents(route, deadline) if row.get("id") == short_id]
                if (
                    len(rows) != 1
                    or rows[0].get("name") != attempt["correlation_name"]
                    or rows[0].get("cwd") != cwd
                    or rows[0].get("kind") != "background"
                    or type(rows[0].get("startedAt")) is not int
                    or rows[0]["startedAt"] < launched_after
                    or rows[0].get("sessionId") in prior_sessions
                ):
                    raise ValueError("Unverified launch identity")
                session = identifier(rows[0]["sessionId"])
                if launched_session is not None and session != launched_session:
                    raise ValueError("Launch session changed before live process")
                launched_session = session
                pid = rows[0].get("pid")
                if type(pid) is int and pid > 0:
                    current = (pid, rows[0]["startedAt"])
                    if current == live_identity:
                        break
                    live_identity = current
                elif pid is not None:
                    raise ValueError("Invalid launch process identity")
                else:
                    live_identity = None
                # Job/PID/stamp fields may settle separately. Require the same
                # positive process identity twice, without refreshing an owner.
                time.sleep(min(0.05, remaining(deadline)))
            thread = Thread(self.machine.machine_id, "claude", launched_session)
        except (TimeoutError, subprocess.TimeoutExpired):
            raise self._launch_error(
                attempt,
                diagnostic,
                retained,
                "Native identity is unconfirmed; live process did not settle before deadline",
            ) from None
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            raise self._launch_error(
                attempt, diagnostic, retained, "Native identity is unconfirmed"
            ) from None
        try:
            self.machine.record_worker(
                thread.as_dict(),
                route,
                short_id,
                str(rows[0]["startedAt"]),
                "created",
                exclusive=True,
            )
        except DeliveryError:
            raise self._launch_error(
                attempt,
                diagnostic,
                retained,
                "Native identity already recorded; ownership preserved",
            ) from None
        bound = {
            "address": thread.as_dict(),
            "native_id": short_id,
            "start_identity": str(rows[0]["startedAt"]),
            "state": "created",
            "effective": None,
            "effective_source": "not-observed-at-launch",
        }
        try:
            self.launches.write(attempt["launch_attempt_id"], "bound", bound)
        except OSError:
            raise DeliveryError(
                "unavailable",
                "Native worker registry retained for "
                + thread.session_id
                + "; launch receipt binding failed; inspect worker list before any retry",
            ) from None
        return {
            "address": thread.as_dict(),
            "route": route,
            "state": "created",
            "launch_attempt_id": attempt["launch_attempt_id"],
            # The roster row carried exactly this title when the identity was attested.
            "name": attempt["correlation_name"],
            "title": "confirmed",
            "input": "launch-argument",
            # The CLI reports no durable effective settings at creation; never infer them.
            "launch": {
                "requested": requested,
                "effective": None,
                "effective_source": "not-observed-at-launch",
                "mismatches": None,
            },
        }

    def _start_acp(
        self,
        vendor: str,
        cwd: str,
        route: dict,
        prompt: str,
        requested: dict,
        launch_end: float,
        name: str | None,
        reservation: str | None,
    ) -> dict:
        """One Harness ACP creation (`agy` or `grok`) under its own launch fence. The attempt id
        is Harness's correlation, so a lost reply is reconciled from Harness's receipt and never
        repeated."""
        if set(route) - {"cwd"}:
            raise NotStarted("invalid-request", f"{vendor} launch route fields are cwd only")
        timeout = min(AGY_CREATE_BUDGET, launch_end - time.monotonic() - CLEANUP_MARGIN)
        if timeout < 2:
            raise NotStarted("unavailable", f"No time left for {vendor} creation; nothing ran")
        try:
            attempt = self.launches.begin_harness(vendor, route, requested, name, reservation)
        except OSError:
            raise NotStarted(
                "unavailable", "Cannot retain native launch fence; no launch attempted"
            ) from None
        attempt_id = attempt["launch_attempt_id"]
        self._dispatching(attempt)

        def unconfirmed(reason: str, session: str | None = None) -> DeliveryError:
            record = {
                "kind": "harness-create",
                "reason": reason,
                "session_id": session,
                "observed_at": utc_now(),
                "state": "unconfirmed",
            }
            try:
                self.launches.write(attempt_id, "result", record)
            except OSError:
                pass
            return DeliveryError(
                "unavailable",
                f"{vendor} creation unconfirmed ({reason}); launch_attempt {attempt_id}"
                + (f"; native session {session} may exist" if session else "")
                + "; inspect worker list, launch attempts and Harness receipts before any retry",
            )

        try:
            result = self.vendor.create(
                cwd,
                requested["model"],
                requested["effort"],
                name,
                prompt,
                attempt_id,
                timeout=timeout,
                end=launch_end,
                vendor=vendor,
            )
        except HarnessFailure as exc:
            if not exc.possible:
                try:
                    self.launches.write(
                        attempt_id,
                        "result",
                        {"kind": "harness-create", "reason": exc.reason, "state": "refused"},
                    )
                except OSError:
                    pass
                raise NotStarted(
                    "unavailable",
                    f"Harness {vendor} creation refused ({exc.reason}); nothing ran",
                ) from None
            raise unconfirmed(exc.reason) from None
        creation = result["data"].get("creation") or {}
        session = creation.get("session_id")
        if session is None:
            if result["dispatch"] == "not_started":
                try:
                    self.launches.write(
                        attempt_id,
                        "result",
                        {
                            "kind": "harness-create",
                            "reason": result["reason"],
                            "state": "refused",
                        },
                    )
                except OSError:
                    pass
                raise NotStarted(
                    "unavailable",
                    f"Harness {vendor} creation refused ({result['reason']}); nothing ran",
                )
            raise unconfirmed(result["reason"])
        thread = Thread(self.machine.machine_id, vendor, session)
        try:
            self.machine.record_worker(
                thread.as_dict(), route, None, None, "created", exclusive=True
            )
        except DeliveryError:
            raise unconfirmed("native identity already recorded", session) from None
        native = creation.get("native_settings")
        effective: dict[str, Any] | None = None
        if isinstance(native, dict):
            effective = {
                "model": native.get("model"),
                "effort": native.get("effort"),
            }
            if vendor == "agy":
                effective["execution_mode"] = native.get("execution_mode")
            origin = native.get("creation")
            if isinstance(origin, dict):
                effective["creation"] = {
                    key: origin.get(key)
                    for key in (
                        "execution_mode",
                        "required_execution_mode",
                        "scope",
                        "observed_at",
                        "generation",
                        "source",
                    )
                    if key in origin
                }
        requested_eff = (
            {**requested, "execution_mode": "auto"} if vendor == "agy" else dict(requested)
        )
        compare_keys = (
            ("model", "effort", "execution_mode") if vendor == "agy" else ("model", "effort")
        )
        launch = {
            "requested": requested_eff,
            "effective": effective,
            "effective_source": (
                f"{vendor}-native-readback" if effective else "not-observed-at-launch"
            ),
            "mismatches": (
                [
                    f"{key}: requested {requested_eff[key]!r}, effective {effective.get(key)!r}"
                    for key in compare_keys
                    if effective.get(key) != requested_eff[key]
                ]
                if effective
                else None
            ),
        }
        bound = {
            "address": thread.as_dict(),
            "native_id": None,
            "start_identity": None,
            "state": "created",
            "effective": effective,
            "effective_source": launch["effective_source"],
            "harness_status": result["status"],
            "harness_reason": result["reason"],
        }
        try:
            self.launches.write(attempt_id, "bound", bound)
        except OSError:
            raise DeliveryError(
                "unavailable",
                "Native worker registry retained for "
                + thread.session_id
                + "; launch receipt binding failed; inspect worker list before any retry",
            ) from None
        failed = result["status"] != "ok"
        return {
            "address": thread.as_dict(),
            "route": route,
            "state": "created",
            "launch_attempt_id": attempt_id,
            "launch": launch,
            "name": creation.get("name") or name or "folded-" + thread.session_id,
            "title": "confirmed" if vendor == "grok" else "harness-metadata",
            "input": "uncertain" if prompt else "not-requested",
            **({"after_create_error": result["reason"]} if failed else {}),
        }

    def _start_agy(
        self,
        cwd: str,
        route: dict,
        prompt: str,
        requested: dict,
        launch_end: float,
        name: str | None,
        reservation: str | None,
    ) -> dict:
        return self._start_acp("agy", cwd, route, prompt, requested, launch_end, name, reservation)

    def _trust_selection(self, vendor: str = "claude") -> str:
        """The configuration directory the launch reads, as Harness selects it."""
        if vendor == "agy":
            home = os.environ.get("HARNESS_AGY_HOME", str(Path.home() / ".gemini"))
            return str(Path(home).expanduser() / "antigravity-cli")
        if vendor == "grok":
            home = (
                os.environ.get("HARNESS_GROK_HOME")
                or os.environ.get("GROK_HOME")
                or str(Path.home() / ".grok")
            )
            return str(Path(home).expanduser())
        selected = self._claude_config_override or os.environ.get("CLAUDE_CONFIG_DIR")
        return str(Path(selected).resolve() if selected else Path.home().resolve())

    def _trust(
        self, cwd: str, nexus_id: str | None, reservation: str | None, vendor: str = "claude"
    ) -> dict:
        """Make sure the provider trusts exactly this canonical cwd before a new worker
        launches. Returns the trust receipt, or raises NotStarted when nothing was written and
        TrustUncertain when a write may have happened."""
        acp = vendor in {"agy", "grok"}
        if acp and not self.vendor.trust_apply(vendor):
            raise NotStarted(
                "approval-needed",
                f"This machine does not enable automatic {vendor} workspace trust, and Harness "
                f"{vendor} creation may write it; nothing ran",
            )
        options = {"vendor": vendor} if acp else {}
        end = time.monotonic() + 2 * (TRUST_BUDGET + CLEANUP_MARGIN) + 1
        try:
            planned = self.vendor.worker_trust(cwd, timeout=TRUST_BUDGET, end=end, **options)
        except HarnessFailure as exc:
            if exc.reason == "harness-capability-unqualified":
                if acp:
                    raise NotStarted(
                        "component-unqualified",
                        f"Harness {vendor} workspace trust is not qualified on this machine; "
                        "nothing ran",
                    ) from None
                return {"state": "not-checked"}
            raise NotStarted(
                "unavailable", f"Harness workspace trust check failed ({exc.reason}); nothing ran"
            ) from None
        if planned["status"] != "ok" or planned["cleanup"] != "not_needed":
            if acp:
                raise self._trust_refusal(planned)
            if (
                planned["status"] == "unavailable"
                and planned["dispatch"] == "not_started"
                and planned["cleanup"] == "not_needed"
                and planned["reason"] == TRUST_INELIGIBLE
                and planned["data"] == {}
            ):
                return {"state": "not-checked", "reason": TRUST_INELIGIBLE}
            if (
                planned["status"] == "unavailable"
                and planned["dispatch"] == "not_started"
                and planned["cleanup"] == "not_needed"
                and planned["reason"] == TRUST_OBSERVED_TOPOLOGY
                and set(planned["data"]) == {"observation"}
                and planned["data"]["observation"]["before"] is True
                and planned["data"]["observation"]["config_directory"]["path"]
                == self._trust_selection()
            ):
                return {
                    "state": "observed-existing",
                    "reason": TRUST_OBSERVED_TOPOLOGY,
                    "observed_at": planned["observed_at"],
                }
            raise self._trust_refusal(planned)
        plan = planned["data"]["plan"]
        if plan["config_directory"]["path"] != self._trust_selection(vendor):
            raise NotStarted(
                "integrity-conflict",
                "Harness planned trust for another configuration than the launch reads; "
                "nothing ran",
            )
        digest = plan["plan_sha256"]
        if not plan["changed"]:
            return {"state": "trusted", "plan_sha256": digest}
        if not acp and not self.vendor.trust_apply():
            raise NotStarted(
                "approval-needed",
                f"Claude does not trust {cwd} yet (plan_sha256 {digest}) and this machine does "
                "not enable automatic trust. Accept Claude's own trust dialog in that directory "
                "once, then start again; nothing ran",
            )
        prefix = f"{vendor}\0" if acp else ""
        if reservation is None:
            correlation = trust_correlation(prefix + "unregistered", str(uuid4()))
        elif nexus_id:
            correlation = trust_correlation(prefix + nexus_id, reservation)
        else:
            raise NotStarted("invalid-request", "A reserved launch's trust needs its NexusID")
        uncertain = {"state": "uncertain", "plan_sha256": digest, "correlation": correlation}
        try:
            applied = self.vendor.worker_trust(
                cwd,
                expected_plan_sha256=digest,
                correlation=correlation,
                timeout=TRUST_BUDGET,
                end=end,
                **options,
            )
        except HarnessFailure as exc:
            if exc.possible:
                raise TrustUncertain(
                    f"Harness trust write unconfirmed ({exc.reason}); nothing launched and the "
                    "write is not retried",
                    {**uncertain, "reason": exc.reason},
                ) from None
            raise NotStarted(
                "unavailable", f"Harness workspace trust failed ({exc.reason}); nothing ran"
            ) from None
        reason, data = applied["reason"], applied["data"]
        if reason == "trust-receipt-exists":
            raise NotStarted(
                "stale-attempt",
                "This launch's trust correlation was already used (retained outcome "
                f"{canonical(data.get('receipt_outcome'))}); not reapplied, nothing launched",
            )
        # Only the producer's positively clean success is launch authority (phase E4).
        if applied["status"] == "ok" and applied["cleanup"] == "not_needed":
            effect = data["trust"]
            return {
                "state": "applied" if effect["applied"] else "trusted",
                "plan_sha256": digest,
                "correlation": correlation,
                "receipt": effect["receipt"],
            }
        if (
            applied["status"] == "unavailable"
            and applied["dispatch"] == "not_started"
            and applied["cleanup"] == "not_needed"
            and reason not in TRUST_RECEIPT_UNSETTLED
            and "trust" not in data
        ):
            raise self._trust_refusal(applied)
        receipt = (
            data.get("trust", {}).get("receipt") if isinstance(data.get("trust"), dict) else None
        )
        raise TrustUncertain(
            f"Harness trust write unconfirmed ({reason}); nothing launched and the write is not "
            "retried",
            {
                **uncertain,
                "reason": reason,
                **({"receipt": receipt} if isinstance(receipt, str) else {}),
            },
        )

    @staticmethod
    def _trust_refusal(result: dict) -> NotStarted:
        """A pre-write Harness refusal. Scope and safety are about the request; anything
        else, an unknown reason included, is unavailability. Nothing native ran."""
        reason = result["reason"]
        scope = (
            result["status"] == "unavailable"
            and result["dispatch"] == "not_started"
            and reason in TRUST_SCOPE_REFUSALS
        )
        return NotStarted(
            "invalid-request" if scope else "unavailable",
            f"Harness refused trust for this workspace ({reason}); nothing ran",
        )

    def _dispatching(self, attempt: dict) -> None:
        """Record that the native effect is about to be attempted. A launch journal without
        this record proves nothing native ran, which is when a reserved name may be freed."""
        try:
            self.launches.write(attempt["launch_attempt_id"], "dispatched", {"at": utc_now()})
        except OSError:
            raise NotStarted(
                "unavailable", "Cannot retain the launch dispatch record; no launch attempted"
            ) from None

    def resolve_name(
        self, harness: str, cwd: str, project: str | None, requested: str | None
    ) -> dict:
        """One Harness bus-handle name for a new worker in this directory. Pure: no native
        effect. The reply must be a valid handle, equal to an explicit request byte for
        byte, and bound to Folded's own canonical directory; anything else refuses."""
        if harness not in {"claude", "codex", "agy", "grok"}:
            raise DeliveryError(
                "invalid-request", "Supported native harnesses are codex, claude, agy and grok"
            )
        if requested is not None and not is_handle(requested):
            raise DeliveryError("invalid-name", "A worker name must already be a valid handle")
        if project is not None and not isinstance(project, str):
            raise DeliveryError("invalid-request", "project must be text")
        resolved = str(Path(cwd).resolve())
        if not Path(resolved).is_dir():
            raise DeliveryError("invalid-request", "Worker directory does not exist")
        end = time.monotonic() + NATIVE_BUDGET + CLEANUP_MARGIN + 1
        try:
            result = self.vendor.worker_name(
                harness, resolved, project, requested, timeout=NATIVE_BUDGET, end=end
            )
        except HarnessFailure as exc:
            reason = "component-unqualified" if "unqualified" in exc.reason else "unavailable"
            raise DeliveryError(
                reason, f"Harness worker naming failed ({exc.reason}); nothing ran"
            ) from None
        if result["status"] != "ok":
            reason = (
                "invalid-name"
                if result["status"] == "invalid" or "name" in result["reason"]
                else "unavailable"
            )
            raise DeliveryError(
                reason, f"Harness refused the worker name ({result['reason']}); nothing ran"
            )
        data = result["data"]
        chosen = data.get("name")
        if (
            not isinstance(chosen, str)
            or not is_handle(chosen)
            or data.get("source") not in WORKER_NAME_SOURCES
            or data.get("canonical_cwd") != resolved
            or (requested is not None and (chosen != requested or data["source"] != "explicit"))
        ):
            raise DeliveryError("integrity-conflict", "Harness returned an unusable worker name")
        return {
            "name": chosen,
            "source": data["source"],
            "prefix": data.get("prefix"),
            "cwd": resolved,
        }

    def _check(self, thread: Thread) -> None:
        if thread.machine_id != self.machine.machine_id:
            raise DeliveryError("unknown-destination", "Executor refuses another MachineID")

    def _lock(self, thread: Thread) -> threading.Lock:
        with self._locks_guard:
            return self._locks.setdefault(canonical(thread.as_dict()), threading.Lock())

    def _claude(
        self, args: list[str], cwd: str | Path, deadline: float
    ) -> subprocess.CompletedProcess:
        environment = dict(os.environ)
        if self._claude_config_override is not None:
            environment["CLAUDE_CONFIG_DIR"] = str(self._claude_config_override)
        return subprocess.run(
            [self.claude_command, *args],
            cwd=cwd,
            env=environment,
            stdin=subprocess.DEVNULL,
            text=True,
            capture_output=True,
            timeout=remaining(deadline),
        )

    def _agents(self, route: dict, deadline: float) -> list[dict]:
        result = self._claude(["agents", "--json", "--all"], route["cwd"], deadline)
        if result.returncode:
            raise OSError("Native session liveness is unavailable")
        rows = json.loads(result.stdout)
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise OSError("Native session listing is unreadable")
        return rows

    def _session_rows(self, route: dict, thread: Thread, deadline: float) -> list[dict]:
        rows = self._agents(route, deadline)
        return [row for row in rows if row.get("sessionId") == thread.session_id]

    def _observation(self, thread: Thread, route: dict, deadline: float) -> dict:
        return self.vendor.call(
            "observe", self.vendor.target(thread, route), str(uuid4()), deadline=deadline
        )

    def probe(self, thread: Thread, route: dict) -> NativeResult:
        """Delivery readiness is session existence: Harness's shared same-session path owns
        revival, the exact-session check and refusal. Start stamps are never custody."""
        self._check(thread)
        try:
            owned = self.machine.worker(thread.as_dict())
        except DeliveryError:
            owned = None
        if owned and owned["state"] == "refused":
            return NativeResult("pending", "Worker launch was refused")
        try:
            result = self._observation(thread, route, time.monotonic() + NATIVE_BUDGET)
            evidence = {"harness_observation": result}
            if result["data"].get("exists") is True:
                return NativeResult("ready", "Exact native session exists", evidence)
            if result["status"] == "ok":
                return NativeResult("pending", "Native session does not exist", evidence)
            return NativeResult("pending", result["reason"], evidence)
        except HarnessFailure as exc:
            return NativeResult("pending", exc.reason, {"consumer_process": exc.details})

    @staticmethod
    def _compact_harness(result: dict) -> dict:
        return compact_harness_evidence(result)

    @staticmethod
    def _transport_result(result: dict, *, reconciliation: bool = False) -> NativeResult:
        receipts = [
            row
            for row in result["evidence"]
            if row.get("kind") == "user-input"
            and row.get("source") == "vendor-transcript"
            and row.get("session_id") == result["target"].get("session_id")
            and isinstance(row.get("fingerprint"), str)
            and len(row["fingerprint"]) == 64
            and all(c in "0123456789abcdef" for c in row["fingerprint"])
        ]
        evidence: dict[str, Any] = {"harness": Native._compact_harness(result)}
        if result["dispatch"] == "confirmed" and receipts:
            winning = receipts[-1]
            for key in (
                "native_item_id",
                "fingerprint",
                "payload_transform",
                "submitted_content_sha256",
                "native_text_sha256",
            ):
                if winning.get(key) is not None:
                    evidence[key] = winning[key]
            return NativeResult("delivered", "Exact native user-input evidence", evidence)
        if (
            result["dispatch"] == "not_started"
            and result["status"] == "unavailable"
            and not reconciliation
        ):
            # Harness reports any unverified native lifecycle effect as uncertain; only a
            # positively safe refusal before input is reconsidered.
            return NativeResult("pending", result["reason"], evidence)
        return NativeResult("uncertain", result["reason"], evidence)

    def _send_harness(
        self, thread: Thread, route: dict, payload: str, attempt: str, deadline: float
    ) -> NativeResult:
        try:
            result = self.vendor.call(
                "deliver",
                self.vendor.target(thread, route),
                attempt,
                deadline=deadline,
                prompt=payload,
            )
        except HarnessFailure as exc:
            return NativeResult(
                "uncertain" if exc.possible else "pending",
                exc.reason,
                {
                    "cleanup": "unknown" if exc.possible else "not_needed",
                    "consumer_process": exc.details,
                },
            )
        return self._transport_result(result)

    def discover(self, harness: str, options: dict, timeout: float) -> dict:
        """Read-only native session enumeration; never registers, starts, revives or claims."""
        if harness not in {"claude", "codex", "agy", "grok"}:
            raise DeliveryError(
                "invalid-request", "Discovery harness is claude, codex, agy or grok"
            )
        try:
            result = self.vendor.sessions(
                harness, options, deadline=time.monotonic() + timeout + 1.5
            )
        except HarnessFailure as exc:
            return {
                "status": "unavailable",
                "reason": exc.reason,
                "data": {},
                "partial": True,
                "truncated": False,
            }
        for row in result["data"].get("sessions", []):
            for key in ("name", "cwd", "state"):
                if isinstance(row.get(key), str):
                    row[key] = scrub(row[key])
        return {
            key: result[key]
            for key in ("status", "reason", "data", "partial", "truncated", "observed_at")
            if key in result
        }

    def resolve(self, thread: Thread) -> dict:
        """Destination: confirm through Harness's exact-ID observation that the session exists
        on this machine, and return its route. Read-only; never registers, starts, revives or
        renames. The cwd is metadata; only a Codex endpoint is routing."""
        self._check(thread)
        route: dict[str, str] = {}
        if thread.harness == "codex":
            if not self.vendor.has_feature("codex", "active_elsewhere_refusal"):
                # Adopting a cold Codex thread is safe only where Harness refuses a resume
                # while another app-server holds it.
                raise DeliveryError(
                    "management-unverified",
                    "harness-feature-unqualified:active_elsewhere_refusal; the pinned Harness "
                    "does not refuse a Codex resume while the thread is active elsewhere",
                )
            try:
                page = self.vendor.sessions(
                    "codex", {"limit": 1}, deadline=time.monotonic() + ENDPOINT_BUDGET
                )
            except HarnessFailure as exc:
                raise DeliveryError(
                    "unavailable", "Harness reported no default endpoint: " + exc.reason
                ) from None
            route["app_server_endpoint"] = (page.get("data") or {}).get("default_endpoint")
            try:
                self.vendor.target(thread, route)
            except HarnessFailure:
                raise DeliveryError(
                    "management-unverified",
                    "Harness reported no valid default Codex app-server endpoint",
                ) from None
        try:
            seen = self._observation(thread, route, time.monotonic() + NATIVE_BUDGET)
        except HarnessFailure as exc:
            raise DeliveryError("unavailable", "Native observation failed: " + exc.reason) from None
        data, reason = seen.get("data") or {}, str(seen.get("reason"))
        if data.get("exists") is True:
            cwd = data.get("cwd")
            if isinstance(cwd, str) and Path(cwd).is_absolute():
                route["cwd"] = cwd
            return {"route": route}
        if reason.startswith("ambiguous"):
            raise DeliveryError("integrity-conflict", reason + "; no single native session")
        if data.get("exists") is False and reason in ABSENT_REASONS | {"ok"}:
            raise DeliveryError(
                "unknown-destination", "No native session has that exact ID on this machine"
            )
        raise DeliveryError("unavailable", "Native observation could not confirm it: " + reason)

    def _filter_permissions(self, data: Any, vendor: str | None = None) -> None:
        """Gate Fenric availability URLs on the machine profile's fenric_availability feature."""
        if not isinstance(data, dict):
            return
        perms = data.get("permissions")
        if not isinstance(perms, dict):
            return
        perm_vendor = (
            vendor
            if vendor in {"agy", "grok"}
            else "grok"
            if perms.get("schema") == "harness.grok-permissions.v1"
            else "agy"
        )
        if self.vendor.has_feature(perm_vendor, "fenric_availability"):
            return
        stripped = False
        requests = perms.get("requests")
        if isinstance(requests, list):
            for row in requests:
                if isinstance(row, dict) and "availability" in row:
                    row.pop("availability", None)
                    stripped = True
        if perms.get("resolution") == "external-operator-channel" or stripped:
            perms["resolution"] = "unavailable"
            perms["reason"] = "fenric-availability-unqualified"

    def diagnostic(
        self, operation: str, thread: Thread, route: dict, *, deadline: float, **options: Any
    ) -> dict:
        self._check(thread)
        try:
            result = self.vendor.call(
                operation,
                self.vendor.target(thread, route),
                str(uuid4()),
                deadline=deadline,
                **options,
            )
        except HarnessFailure as exc:
            return {
                "status": "unavailable",
                "reason": exc.reason,
                "data": {},
                "partial": True,
                "truncated": False,
            }
        clean = scrubbed(result)
        data, original = clean.get("data"), result.get("data")
        if (
            isinstance(data, dict)
            and isinstance(original, dict)
            and data.get("style") is not None
            and data.get("text") != original.get("text")
        ):
            # Redaction changed the text the style offsets index; never ship misaligned runs.
            data["style"] = None
            clean["partial"] = True
        self._filter_permissions(data, thread.harness)
        return clean

    def _run_locked_control(
        self,
        thread: Thread,
        deadline_reason: str,
        timeout: float,
        end: float,
        invoke: Callable[[], dict],
    ) -> dict:
        self._check(thread)
        lock = self._lock(thread)
        room = control_lock_wait(end, timeout)
        if room <= 0:
            return control_failure(HarnessFailure(deadline_reason))
        if not lock.acquire(timeout=room):
            return control_failure(HarnessFailure("session-busy"))
        try:
            result = invoke()
        except HarnessFailure as exc:
            return control_failure(exc)
        finally:
            lock.release()
        result = scrubbed(result)
        return {key: result[key] for key in CONTROL_RESULT_FIELDS if key in result}

    def control(
        self,
        operation: str,
        thread: Thread,
        route: dict,
        options: dict,
        *,
        timeout: float,
        end: float,
    ) -> dict:
        """One existing-session control on an exact session, serialized with its delivery.
        Waits for the session lock at most LOCK_WAIT and only while the whole Harness budget
        still fits before end."""
        return self._run_locked_control(
            thread,
            "control-deadline",
            timeout,
            end,
            lambda: self.vendor.control(
                operation, self.vendor.target(thread, route), options, timeout=timeout, end=end
            ),
        )

    def cancel(
        self,
        thread: Thread,
        route: dict,
        *,
        timeout: float,
        end: float,
        max_bytes: int = 32768,
    ) -> dict:
        """Cancel an active agy turn and any pending permission callbacks (cancelled only),
        without closing the owned frontend; never starts or revives a session."""
        return self._run_locked_control(
            thread,
            "cancel-deadline",
            timeout,
            end,
            lambda: self.vendor.cancel(
                self.vendor.target(thread, route),
                timeout=timeout,
                end=end,
                max_bytes=max_bytes,
            ),
        )

    def evidence(
        self,
        operation: str,
        gates: set[tuple[str, str]],
        fields: dict,
        *,
        timeout: float,
        end: float,
    ) -> dict:
        """One read-only lifecycle evidence or maintenance plan call. It writes no native input,
        so it takes no session lock and never waits behind a delivery."""
        try:
            result = self.vendor.evidence(operation, gates, fields, timeout=timeout, end=end)
        except HarnessFailure as exc:
            return evidence_failure(exc.reason, exc.details)
        result = scrubbed(result)
        self._filter_permissions(result.get("data"))
        return {key: result[key] for key in (*CONTROL_RESULT_FIELDS, "consumer_process")}

    def update_busy(self, harness: str) -> threading.Lock | None:
        """The vendor's update lock if this caller now holds it; None when another update for
        the same provider is running here. The caller releases it."""
        lock = self._update_locks[harness]
        return lock if lock.acquire(blocking=False) else None

    def update(
        self, harness: str, dry_run: bool, max_bytes: int, *, timeout: float, end: float
    ) -> dict:
        """One Harness CLI update or dry run. A failure after the updater could have started
        stays uncertain with dispatch possible; nothing is retried."""
        try:
            result = self.vendor.update(harness, dry_run, max_bytes, timeout=timeout, end=end)
        except HarnessFailure as exc:
            failure = control_failure(exc)
            process = exc.details
            return {
                **failure,
                "cleanup": process.get("cleanup", failure["cleanup"])
                if process
                else failure["cleanup"],
                "observed_at": None,
                "consumer_process": (
                    {key: process.get(key) for key in ("returncode", "cleanup", "reason")}
                    if process
                    else None
                ),
            }
        result = scrubbed(result)
        self._filter_permissions(result.get("data"))
        return {key: result[key] for key in (*CONTROL_RESULT_FIELDS, "consumer_process")}

    def rename_qualified(self, harness: str) -> HarnessFailure | None:
        """The pinned profile's own verdict on Harness rename for this vendor, before any
        lookup, lock or process; None when qualified."""
        try:
            self.vendor.check_qualified(harness, "rename", revival_features(harness, "rename"))
        except HarnessFailure as exc:
            return exc
        return None

    def rename(
        self,
        thread: Thread,
        prepare: Callable[[], dict],
        *,
        timeout: float,
        end: float,
    ) -> tuple[dict | None, dict | None]:
        """One Harness rename of an exact session, serialized with its delivery. prepare() runs
        under the session lock and returns either {"refusal": ...} or the name, route and
        options to send; the name is never caller-supplied. Returns (prepared, result)."""
        self._check(thread)
        lock = self._lock(thread)
        room = control_lock_wait(end, timeout)
        if room <= 0:
            return None, control_failure(HarnessFailure("control-deadline"))
        if not lock.acquire(timeout=room):
            return None, control_failure(HarnessFailure("session-busy"))
        try:
            prepared = prepare()
            if "refusal" in prepared:
                return prepared, None
            try:
                result = self.vendor.control(
                    "rename",
                    self.vendor.target(thread, prepared["route"]),
                    prepared["options"],
                    timeout=timeout,
                    end=end,
                )
            except HarnessFailure as exc:
                return prepared, control_failure(exc)
        finally:
            lock.release()
        result = scrubbed(result)
        return prepared, {key: result[key] for key in CONTROL_RESULT_FIELDS if key in result}

    @staticmethod
    def payload(nexus_id: str, thread: Thread, attempt: str, messages: list[dict]) -> str:
        return "Folded delivery\n" + canonical(
            {
                "nexus_id": nexus_id,
                "recipient": thread.as_dict(),
                "attempt": attempt,
                "messages": messages,
            }
        )

    @staticmethod
    def message_budget(nexus_id: str, thread: Thread, prompt_limit: int | None) -> int:
        # The empty array already contributes two bytes. Attempt IDs are fixed-width UUIDs.
        header = len(Native.payload(nexus_id, thread, str(uuid4()), []).encode()) - 2
        return max(
            0, min(MESSAGE_ARRAY_BYTES, min(MAX_PROMPT, prompt_limit or MAX_PROMPT) - header)
        )

    def deliver(
        self, nexus_id: str, thread: Thread, route: dict, attempt: str, messages: list[dict]
    ) -> NativeResult:
        self._check(thread)
        payload = self.payload(nexus_id, thread, attempt, messages)
        row = self.machine.prepare_attempt(nexus_id, thread.as_dict(), attempt, payload)
        if row["phase"] == "abandoned":
            return NativeResult(
                "pending", "Durable abandoned-attempt fence refused delayed input", {"fenced": True}
            )
        if row["phase"] == "sending":
            return (
                NativeResult(**row["result"])
                if row["result"]
                else NativeResult(
                    "uncertain", "Native attempt already began; reconcile without replay"
                )
            )
        started = time.monotonic()
        lock = self._lock(thread)
        if not lock.acquire(timeout=remaining(started + NATIVE_BUDGET)):
            current = self.machine.reconcile_attempt(nexus_id, thread.as_dict(), attempt)
            if current["phase"] == "abandoned":
                return NativeResult(
                    "pending",
                    "Another nexus is delivering to this exact native session",
                    {"fenced": True},
                )
            return (
                NativeResult(**current["result"])
                if current["result"]
                else NativeResult("uncertain", "Another call already began this exact attempt")
            )
        try:
            if not self.machine.claim_attempt(row["key"]):
                current = self.machine.attempt(nexus_id, thread.as_dict(), attempt)
                if current["phase"] == "abandoned":
                    return NativeResult(
                        "pending", "Reconciliation fenced this unstarted attempt", {"fenced": True}
                    )
                return (
                    NativeResult(**current["result"])
                    if current["result"]
                    else NativeResult("uncertain", "Another call already began this exact attempt")
                )
            # A remote executor can change after reservation. Preserve attempt custody and
            # report a definite pre-input refusal rather than handing over oversized text.
            limit = self.vendor.prompt_limit(thread.harness)
            budget = self.message_budget(nexus_id, thread, limit)
            actual = len(canonical(messages).encode())
            if actual > budget:
                result = NativeResult(
                    "pending",
                    f"Native batch uses {actual} UTF-8 bytes, limit {budget}. No input sent. "
                    "Check delivery_status before withdrawing and shortening or attaching content.",
                )
            else:
                delivery_budget = (
                    AGY_DELIVERY_BUDGET if thread.harness in {"agy", "grok"} else NATIVE_BUDGET
                )
                result = self._send_harness(
                    thread, route, payload, attempt, started + delivery_budget
                )
            self.machine.finish_attempt(row["key"], result.as_dict())
            return result
        finally:
            lock.release()

    @staticmethod
    def _resume_evidence(result: dict) -> dict:
        lifecycle = result.get("data", {}).get("lifecycle")
        resume = lifecycle.get("resume") if isinstance(lifecycle, dict) else None
        return resume if isinstance(resume, dict) else {}

    @classmethod
    def _preinput_resume_generation(cls, initial: dict | None, vendor: str = "agy") -> str | None:
        if not initial:
            return None
        result = initial.get("evidence", {}).get("harness", {})
        reasons = GROK_PREINPUT_RESUME_REASONS if vendor == "grok" else AGY_PREINPUT_RESUME_REASONS
        if (
            result.get("operation") != "deliver"
            or result.get("status") != "uncertain"
            or result.get("dispatch") != "not_started"
            or result.get("reason") not in reasons
            or result.get("partial") is not False
            or result.get("truncated") is not False
            or result.get("evidence") != []
        ):
            return None
        resume = cls._resume_evidence(result)
        generation = resume.get("generation")
        if (
            resume.get("attempted") is True
            and resume.get("outcome") == "uncertain"
            and isinstance(generation, str)
            and re.fullmatch(r"[0-9a-f]{32}", generation)
        ):
            return generation
        return None

    def reconcile(self, nexus_id: str, thread: Thread, route: dict, attempt: str) -> NativeResult:
        self._check(thread)
        row = self.machine.reconcile_attempt(nexus_id, thread.as_dict(), attempt)
        if row["phase"] == "abandoned":
            return NativeResult(
                "pending",
                "Durable fence proves this executor never sent the attempt",
                {"fenced": True},
            )
        deadline = time.monotonic() + NATIVE_BUDGET
        if thread.harness in {"agy", "grok"} and (
            row["result"] is None
            or self._preinput_resume_generation(row["result"], thread.harness) is not None
        ):
            # Serialize the provenance check with the original send and other
            # reconcilers so cleanup cannot overwrite a recorded contradiction.
            lock = self._lock(thread)
            if not lock.acquire(timeout=remaining(deadline)):
                return NativeResult("uncertain", "session-busy")
            try:
                row = self.machine.attempt(nexus_id, thread.as_dict(), attempt)
                return self._reconcile_saved(thread, route, attempt, row, deadline)
            finally:
                lock.release()
        return self._reconcile_saved(thread, route, attempt, row, deadline)

    def _reconcile_saved(self, thread, route, attempt, row, deadline):
        initial = row["result"]
        if initial and (
            initial["outcome"] in {"delivered", "pending", "nonexistent", "not_delivered"}
            or initial["evidence"].get("preinput_conflict") is True
        ):
            return NativeResult(**initial)
        generation = (
            self._preinput_resume_generation(initial, thread.harness)
            if thread.harness in {"agy", "grok"}
            else None
        )
        try:
            response = self.vendor.call(
                "reconcile",
                self.vendor.target(thread, route),
                attempt,
                deadline=deadline,
                prompt=row["payload"],
            )
            result = self._transport_result(response, reconciliation=True)
            if generation is not None:
                if result.outcome == "delivered":
                    conflict = NativeResult(
                        "uncertain",
                        "Native input conflicts with the pre-input delivery receipt",
                        {**result.evidence, "initial_result": initial, "preinput_conflict": True},
                    )
                    self.machine.finish_attempt(row["key"], conflict.as_dict())
                    return conflict
                resume = self._resume_evidence(response)
                expected_reason = f"{thread.harness}-resume-cleanup-observed"
                if (
                    response["status"] == "ok"
                    and response["reason"] == expected_reason
                    and response["dispatch"] == "not_started"
                    and response["cleanup"] == "ok"
                    and not (response["partial"] or response["truncated"] or response["evidence"])
                    and resume.get("generation") == generation
                    and resume.get("attempted") is True
                    and resume.get("outcome") == "failed"
                    and isinstance(row["payload"], str)
                ):
                    result = NativeResult(
                        "not_delivered",
                        "Exact pre-input refusal and completed resume cleanup",
                        result.evidence,
                    )
            if result.outcome in {"delivered", "not_delivered"}:
                if result.outcome == "not_delivered":
                    result.evidence["initial_result"] = initial
                    result.evidence["submitted_payload_sha256"] = hashlib.sha256(
                        row["payload"].encode()
                    ).hexdigest()
                self.machine.finish_attempt(row["key"], result.as_dict())
            return result
        except HarnessFailure as exc:
            return NativeResult("uncertain", exc.reason)

    def _codex_posture(
        self, connection: CodexConnection, thread: Thread, route: dict, attempt: dict, created: dict
    ) -> dict:
        """Admit a posture-requested thread only on exact first-party effective values."""
        requested = attempt["requested"]
        effective = codex_effective(created)
        mismatches = posture_mismatches(requested, effective)
        record = {
            "address": thread.as_dict(),
            "requested": requested,
            "effective": effective,
            "effective_source": "codex-thread-start",
            "mismatches": mismatches,
            "observed_at": utc_now(),
            "state": "refused" if mismatches else "created",
            "stop": None,
        }
        retained = True
        if not mismatches:
            try:
                self.launches.write(attempt["launch_attempt_id"], "result", record)
            except OSError:
                retained = False
            else:
                return {**record, "launch_attempt_id": attempt["launch_attempt_id"]}
        # Refuse before naming or queueing: a mismatched or unattested thread never gets input.
        self.machine.record_worker(thread.as_dict(), route, None, None, "refused")
        try:
            connection.request("thread/unsubscribe", {"threadId": thread.session_id})
            stop = {"operation": "thread/unsubscribe", "outcome": "confirmed"}
        except (OSError, TimeoutError, CodexRpcError, WebSocketException, NativeRequest) as exc:
            stop = {"operation": "thread/unsubscribe", "outcome": "uncertain", "detail": str(exc)}
        record = {**record, "state": "refused", "stop": stop}
        if retained:
            try:
                self.launches.write(attempt["launch_attempt_id"], "result", record)
            except OSError:
                retained = False
        reason = (
            "Codex effective launch posture differs from request (" + "; ".join(mismatches) + ")"
            if mismatches
            else "Launch attestation could not be retained"
        )
        raise DeliveryError(
            "invalid-state" if mismatches else "unavailable",
            f"{reason}; thread {thread.session_id} refused without input; "
            f"stop {stop['outcome']}; launch_attempt {attempt['launch_attempt_id']}"
            + ("" if retained else "; refusal retention unavailable")
            + "; inspect worker list before any retry",
        )

    def start(
        self,
        harness: str,
        cwd: str,
        route: dict,
        prompt: str = "Wait for messages.",
        posture: dict | None = None,
        name: str | None = None,
        reservation: str | None = None,
        nexus_id: str | None = None,
    ) -> dict:
        if harness not in {"codex", "claude", "agy", "grok"}:
            raise NotStarted(
                "invalid-request", "Supported native harnesses are codex, claude, agy and grok"
            )
        try:
            requested = launch_posture(harness, posture)
        except DeliveryError as exc:
            raise NotStarted(exc.reason, exc.detail) from None
        if name is not None and not is_handle(name):
            raise NotStarted("invalid-name", "A worker name must already be a valid handle")
        cwd = str(Path(cwd).resolve())
        if not Path(cwd).is_dir():
            raise NotStarted("invalid-request", "Worker directory does not exist")
        if harness == "codex":
            if set(route) - {"cwd", "app_server_endpoint"}:
                raise NotStarted(
                    "invalid-request", "Codex launch route fields are cwd and app_server_endpoint"
                )
            try:
                validate_codex_endpoint(route.get("app_server_endpoint"))
            except ValueError as exc:
                raise NotStarted("invalid-request", str(exc)) from None
        elif set(route) - {"cwd"}:
            raise NotStarted(
                "invalid-request",
                f"{'Claude' if harness == 'claude' else harness} launch route fields are cwd only",
            )
        if reservation is not None:
            identifier(reservation)
            try:
                self.launches.claim_reservation(reservation)
            except FileExistsError:
                raise NotStarted(
                    "stale-attempt", "This name reservation already has a launch; none started"
                ) from None
            except OSError:
                raise NotStarted(
                    "unavailable", "Cannot retain the name reservation; no launch attempted"
                ) from None
        trust: dict | None = None
        try:
            deadline = time.monotonic() + NATIVE_BUDGET
            route = {**route, "cwd": cwd}
            if harness == "codex":
                try:
                    attempt = self.launches.begin_harness(
                        "codex", route, requested, name, reservation
                    )
                except OSError:
                    raise NotStarted(
                        "unavailable", "Cannot retain native launch fence; no launch attempted"
                    ) from None
                naming, dispatched = None, False
                try:
                    with ExitStack() as setup:
                        endpoint = route["app_server_endpoint"]
                        try:
                            connection = setup.enter_context(CodexConnection(endpoint, deadline))
                        except (FileNotFoundError, ConnectionRefusedError):
                            self.vendor.ensure_codex_daemon(endpoint, deadline=deadline)
                            connection = setup.enter_context(CodexConnection(endpoint, deadline))
                        self._dispatching(attempt)
                        dispatched = True
                        created = connection.request(
                            "thread/start", codex_start_params(cwd, requested)
                        )
                        thread = Thread(self.machine.machine_id, harness, created["thread"]["id"])
                        launch = self._codex_posture(connection, thread, route, attempt, created)
                        self.machine.record_worker(
                            thread.as_dict(), route, None, None, "created", exclusive=True
                        )
                        # The thread exists from here on: a later failure keeps its identity and
                        # reports naming or input as uncertain, never as "no worker was made".
                        naming, sent = "confirmed", "not-sent"
                        try:
                            # Persist even an empty owned thread before this frontend closes.
                            # Codex otherwise drops its unsaved identity before harness delivery.
                            connection.request(
                                "thread/name/set",
                                {
                                    "threadId": thread.session_id,
                                    "name": name or "folded-" + thread.session_id,
                                },
                            )
                        except CODEX_AFTER_CREATE as exc:
                            naming, after_error = "uncertain", type(exc).__name__
                        if prompt and naming == "confirmed":
                            try:
                                connection.request(
                                    "thread/queue/add",
                                    {
                                        "threadId": thread.session_id,
                                        "clientUserMessageId": str(uuid4()),
                                        "input": [{"type": "text", "text": prompt}],
                                    },
                                )
                                sent = "confirmed"
                            except CODEX_AFTER_CREATE as exc:
                                sent, after_error = "uncertain", type(exc).__name__
                except HarnessFailure as exc:
                    raise NotStarted(
                        "unavailable",
                        f"Native lifecycle Codex daemon readiness ({exc.reason}); "
                        "no launch attempted",
                    ) from None
                except CODEX_AFTER_CREATE as exc:
                    # Closing the frontend can fail after the thread exists; keep its identity.
                    if not dispatched:
                        raise NotStarted(
                            "unavailable",
                            f"Native lifecycle Codex connection failed ({type(exc).__name__}); "
                            "no launch attempted",
                        ) from None
                    if naming is None:
                        raise
                    after_error = type(exc).__name__
                    if naming == "confirmed" and sent == "not-sent" and prompt:
                        sent = "uncertain"
                return {
                    "address": thread.as_dict(),
                    "route": route,
                    "state": "created",
                    "launch_attempt_id": attempt["launch_attempt_id"],
                    "launch": launch,
                    "name": name or "folded-" + thread.session_id,
                    "title": naming,
                    "input": sent if prompt else "not-requested",
                    **(
                        {"after_create_error": after_error}
                        if naming != "confirmed" or sent == "uncertain"
                        else {}
                    ),
                }
            elif harness in {"agy", "grok"}:
                launch_end = time.monotonic() + AGY_LAUNCH_BUDGET
                # After the reservation claim and before the launch fence, as for Claude.
                trust = self._trust(cwd, nexus_id, reservation, harness)
                return {
                    **self._start_acp(
                        harness, cwd, route, prompt, requested, launch_end, name, reservation
                    ),
                    "trust": trust,
                }
            elif harness == "claude":
                # After the reservation claim and before the launch fence (phase E1).
                trust = self._trust(cwd, nexus_id, reservation)
                deadline = time.monotonic() + NATIVE_BUDGET
                return {
                    **self._start_claude(
                        cwd, route, prompt, requested, deadline, name, reservation
                    ),
                    "trust": trust,
                }
            else:
                raise DeliveryError(
                    "invalid-request",
                    "Supported native harnesses are codex, claude, agy and grok",
                )
        except DeliveryError as exc:
            if trust is not None:
                # A launch failure after the trust step keeps its effect visible (E5).
                exc.trust = trust
            raise
        except (
            OSError,
            ValueError,
            KeyError,
            NativeRequest,
            CodexRpcError,
            WebSocketException,
            subprocess.SubprocessError,
        ) as exc:
            error = DeliveryError(
                "unavailable",
                "Native lifecycle result unconfirmed: "
                + str(exc)
                + "; inspect worker list and the native client before repeating creation",
            )
            if trust is not None:
                error.trust = trust
            raise error from exc

    def _stop_claude(self, worker: dict, thread: Thread, deadline: float) -> None:
        """Stop only a live background process of this exact session; never revive one."""
        rows = self._session_rows(worker["route"], thread, deadline)
        if len(rows) > 1:
            raise DeliveryError(
                "invalid-state", "Native worker identity changed; no stop was attempted"
            )
        if not rows or not rows[0].get("pid"):
            return
        if rows[0].get("kind") != "background" or not isinstance(rows[0].get("id"), str):
            raise DeliveryError(
                "invalid-state",
                "Live session is not a managed background job; no stop was attempted",
            )
        result = self._claude(["stop", rows[0]["id"]], worker["route"]["cwd"], deadline)
        if result.returncode:
            raise DeliveryError("unavailable", "Native stop was not confirmed")
        # Observe the exact session until its process has gone, within the existing deadline;
        # the stop command is never repeated.
        stopped = None
        while True:
            try:
                stopped = self._session_rows(worker["route"], thread, deadline)
            except (OSError, ValueError, subprocess.SubprocessError):
                stopped = None
            if stopped is not None and len(stopped) == 1 and not stopped[0].get("pid"):
                return
            if deadline - time.monotonic() <= 0.25:
                break
            time.sleep(0.2)
        raise DeliveryError(
            "unavailable",
            "Native stop acknowledged but stopped custody is unverified; "
            "inspect this stop before repeating any control",
        )

    def _stop_agy(self, worker: dict, thread: Thread, deadline: float) -> None:
        """Harness's exact owned-session stop; stopped only on its verified cleanup."""
        stop_timeout = min(NATIVE_BUDGET, remaining(deadline)) - CLEANUP_MARGIN / 5
        if stop_timeout < 1.0:
            raise DeliveryError(
                "unavailable",
                "Native stop unverified (stop-deadline); inspect this stop before repeating "
                "any control",
            )
        try:
            result = self.vendor.stop(
                self.vendor.target(thread, worker["route"]),
                timeout=stop_timeout,
                end=deadline + CLEANUP_MARGIN,
            )
        except HarnessFailure as exc:
            raise DeliveryError(
                "unavailable",
                f"Native stop unverified ({exc.reason}); inspect this stop before repeating "
                "any control",
            ) from None
        if result["status"] != "ok" or result["cleanup"] not in {"ok", "not_needed"}:
            raise DeliveryError(
                "unavailable",
                f"Native stop unverified ({result['reason']}, cleanup {result['cleanup']}); "
                "inspect this stop before repeating any control",
            )

    def stop(self, thread: Thread) -> dict:
        try:
            self._check(thread)
            worker = self.machine.worker(thread.as_dict())
            if worker["state"] == "refused":
                raise DeliveryError(
                    "invalid-state", "Worker launch was refused; no native worker exists to stop"
                )
            deadline = time.monotonic() + NATIVE_BUDGET
            lock = self._lock(thread)
            if not lock.acquire(timeout=remaining(deadline)):
                raise DeliveryError("session-busy", "Delivery to this session is in progress")
            try:
                if thread.harness in {"agy", "grok"}:
                    self._stop_agy(worker, thread, deadline)
                elif thread.harness == "claude":
                    # Stopping never revives: act only on a live process of this exact session.
                    self._stop_claude(worker, thread, deadline)
                else:
                    with CodexConnection(
                        worker["route"]["app_server_endpoint"], deadline
                    ) as connection:
                        page = connection.request(
                            "thread/turns/list",
                            {"threadId": thread.session_id, "limit": 100, "sortDirection": "desc"},
                        )
                        for turn in page.get("data", []):
                            if turn.get("status") == "inProgress":
                                connection.request(
                                    "turn/interrupt",
                                    {"threadId": thread.session_id, "turnId": turn["id"]},
                                )
                        connection.request("thread/unsubscribe", {"threadId": thread.session_id})
            finally:
                lock.release()
            self.machine.record_worker(
                thread.as_dict(),
                worker["route"],
                worker["native_id"],
                worker["start_identity"],
                "stopped",
            )
            return {"address": thread.as_dict(), "state": "stopped"}
        except DeliveryError:
            raise
        except (
            OSError,
            ValueError,
            KeyError,
            NativeRequest,
            CodexRpcError,
            WebSocketException,
            subprocess.SubprocessError,
        ) as exc:
            raise DeliveryError(
                "unavailable",
                "Native lifecycle stop unconfirmed: "
                + str(exc)
                + "; inspect worker list and the native client before repeating stop",
            ) from exc
