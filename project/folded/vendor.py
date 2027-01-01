"""Pinned generic harness consumer; no alternate vendor delivery transport."""

from __future__ import annotations

import hashlib
import json
import os
import re
import selectors
import signal
import subprocess
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from folded.launch import launch_output
from folded.model import DeliveryError, Thread, canonical, identifier

PROTOCOL = "harness.v1"
MAX_REQUEST = 1024 * 1024
MAX_RESPONSE = 262144
MAX_PROMPT = 65536
# The pinned Harness accepts this longer request budget only for AGY delivery.
AGY_DELIVER_TIMEOUT = 370.0
CONTROL_OPERATIONS = (
    "context_usage",
    "settings_read",
    "settings_update",
    "compact",
    "compact_status",
)
# Harness's own per-operation control budgets (harness.v1 at cd79cb1).
CONTROL_DEFAULT_TIMEOUT = {"compact": 25.0}
CONTROL_MAX_TIMEOUT = {"compact": 120.0}
# Each destination stage of one control has its own bound, so their sum is fixed in advance.
LOOKUP_WAIT = 5.0
# One first-use adoption: the default-endpoint read, the exact-ID observation and RPC margin.
ADOPTION_WAIT = 20.0
LOCK_WAIT = 10.0
CLEANUP_MARGIN = 5.0


def control_deadline(timeout: float) -> float:
    """Destination wall-clock bound: registration lookup, lock wait, Harness budget, cleanup."""
    return LOOKUP_WAIT + LOCK_WAIT + timeout + CLEANUP_MARGIN


# Native session naming (Harness "rename"): per-call budget and one absolute destination end.
RENAME_DEFAULT_TIMEOUT = 10.0
RENAME_MAX_TIMEOUT = 25.0


REVIVAL_OPERATIONS = {
    "claude": {"deliver", "rename", "compact"},
    "codex": {"deliver", "rename", "compact", "settings_update", "context_usage", "settings_read"},
    # Harness resumes a positively cleaned agy frontend for new input, settings, or compact.
    "agy": {"deliver", "settings_update", "compact"},
    # Harness resumes a cleaned grok frontend for new input, settings, compact, or rename.
    "grok": {"deliver", "settings_update", "compact", "rename"},
}
# Omitted provider means exactly these two for Folded's evidence callers.
OMITTED_PROVIDERS = frozenset({"claude", "codex"})


def revival_features(vendor: str, operation: str) -> tuple[str, ...]:
    """Operations Harness runs through its shared same-session revival path need the profile
    to qualify it; Folded sends no identity guard of its own."""
    return ("shared_revival",) if operation in REVIVAL_OPERATIONS.get(vendor, set()) else ()


def rename_deadline(timeout: float) -> float:
    """Destination bound: lock wait, pre-call registry lookups, Harness budget, cleanup and the
    post-call handle re-read."""
    return LOCK_WAIT + LOOKUP_WAIT + timeout + CLEANUP_MARGIN + LOOKUP_WAIT


# Read-only lifecycle evidence and nonexecuting maintenance plans (harness.v1 at 7d72844).
EVIDENCE_OPERATIONS = ("activity", "inventory", "release_check", "quiescence", "maintenance_plan")
EVIDENCE_DEFAULT_TIMEOUT = 10.0
EVIDENCE_MAX_TIMEOUT = 25.0
EVIDENCE_MIN_BYTES = 8192


def evidence_deadline(timeout: float) -> float:
    """Destination bound: one registry read, the Harness budget and process cleanup."""
    return LOOKUP_WAIT + timeout + CLEANUP_MARGIN


# Common wire cleanup enum standardized in Harness d938aa8.
CLEANUP_VALUES = frozenset({"not_needed", "ok", "failed", "unknown"})
# Provider CLI updates (harness.v1 "update" at d938aa8): one machine, one provider, CLI only.
UPDATE_DEFAULT_TIMEOUT = 600.0
UPDATE_DRY_DEFAULT_TIMEOUT = 25.0
UPDATE_DRY_MAX_TIMEOUT = 25.0
UPDATE_MAX_TIMEOUT = 600.0
# New-worker naming (harness.v1 "worker_name" at 3c940dc): pure, bus-handle constrained.
WORKER_NAME_BYTES = 32768
WORKER_NAME_FIELDS = frozenset({"name", "source", "prefix", "canonical_cwd"})
WORKER_NAME_SOURCES = frozenset({"explicit", "project", "generated"})
# New-worker trust (harness.v1 "worker_trust", projection pinned 2026-11-23): Claude, and agy
# with its own plan projection (harness.v1 at 67a7677).
WORKER_TRUST_BYTES = 32768
WORKER_TRUST_SCHEMA = "harness.worker-trust-plan.v1"
AGY_TRUST_SCHEMA = "harness.agy-trust-plan.v1"
GROK_TRUST_SCHEMA = "harness.grok-trust-plan.v1"
# agy creation (harness.v1 "create" at 67a7677): one durable intent per correlation.
CREATE_BYTES = 65536
CREATION_FIELDS = frozenset(
    {
        "state",
        "session_id",
        "name",
        "cwd",
        "receipt",
        "reconciled",
        "requested_settings",
        "native_settings",
        "input",
    }
)
CREATION_STATES = frozenset({"not_started", "possible", "created"})
INCOMPLETE_CREATION_FIELDS = frozenset({"state", "session_id", "receipt", "reconciled"})
# Harness library, runtime and sibling files verified on every call alongside the entrypoint.
CORE_ARTIFACT_FILES = frozenset(
    {
        "harness_library.py",
        "harness_runtime.py",
        "harness_api.py",
        "harness_core.py",
        "harness_worker.py",
        "harness_storage.py",
        "harness_providers.py",
        "harness_controls.py",
        "harness_maintenance.py",
        "harness_proxy.py",
        "harness_lock.py",
        "requirements.txt",
    }
)
HARNESS_CALL_PATH = Path(__file__).resolve().with_name("harness_call.py")
# Sibling modules loaded on agy / grok operations.
AGY_ARTIFACT_FILES = frozenset({"harness_agy.py", "harness_agy_acp.py", "harness_agy_store.py"})
GROK_ARTIFACT_FILES = frozenset(
    {"harness_grok.py", "harness_grok_acp.py", "harness_grok_store.py", "harness_agy_acp.py"}
)
WORKER_TRUST_PLAN_FIELDS = frozenset(
    {
        "schema",
        "canonical_cwd",
        "directory_identity",
        "config_directory",
        "file",
        "key",
        "before",
        "after",
        "changed",
        "plan_sha256",
    }
)
WORKER_TRUST_FIELDS = frozenset(
    {"cwd", "applied", "unchanged", "before_observed", "after_observed", "receipt"}
)
# A read-only observation of the exact stored bit, carried only by an initial dry run that
# Harness refuses for repository topology (a submodule or nested repository).
WORKER_TRUST_OBSERVATION_SCHEMA = "harness.worker-trust-observation.v1"
WORKER_TRUST_OBSERVATION_FIELDS = frozenset(
    {"schema", "canonical_cwd", "directory_identity", "config_directory", "key", "before"}
)


def update_deadline(timeout: float) -> float:
    """Destination bound for one update call: a profile read, the dry-run preflight, the
    Harness budget and process cleanup for each of the two calls."""
    return LOOKUP_WAIT + UPDATE_DRY_MAX_TIMEOUT + timeout + 2 * CLEANUP_MARGIN


def control_lock_wait(end: float, timeout: float) -> float:
    """At most LOCK_WAIT, and only while the whole Harness budget and cleanup still fit."""
    return min(LOCK_WAIT, end - time.monotonic() - timeout - CLEANUP_MARGIN)


def control_may_mutate(vendor: str, operation: str, transcript_reads: bool = False) -> bool:
    """Whether a lost or late reply may follow a write. Codex reads are plain RPCs. A Claude
    control writes to the native terminal unless the pinned Harness is qualified for
    transcript reads (feature transcript_reads), where only compact and rename write; without
    that evidence, as for a remote machine's Harness, every Claude control may have written."""
    if vendor == "claude":
        return operation in {"compact", "rename"} if transcript_reads else True
    return operation in {"settings_update", "compact", "rename"}


def scope_digest(targets: list) -> str:
    """Harness's own scope digest: sorted-key compact JSON of the ordered exact targets."""
    return hashlib.sha256(
        json.dumps(targets, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def scope_reply(operation: str, targets: list, result: dict) -> None:
    """A scoped reply must describe exactly the sent targets, and a positive must be complete.
    Quiescence binds true to the whole result; a plan binds it to its scope evidence only,
    because the plan's release part may legitimately stay unavailable or partial."""
    scope = result["data"].get("scope")
    if scope is None:
        if result["status"] == "ok":
            raise ValueError
        return
    if not isinstance(scope, dict):
        raise ValueError
    members, quiescent = scope.get("members"), scope.get("quiescent")
    if (
        scope.get("digest") != scope_digest(targets)
        or scope.get("requested") != len(targets)
        or not isinstance(members, list)
        or not (quiescent is None or type(quiescent) is bool)
    ):
        raise ValueError
    if members:
        if len(members) != len(targets) or any(
            not isinstance(member, dict) or member.get("target") != target
            for member, target in zip(members, targets)
        ):
            raise ValueError
    elif quiescent is not None:
        raise ValueError
    if quiescent is True:
        if scope.get("observed") != len(targets) or any(
            member.get("state") != "idle" or member.get("cleanup") not in {"ok", "not_needed"}
            for member in members
        ):
            raise ValueError
        if operation == "quiescence" and (
            result["status"] != "ok" or result["cleanup"] not in {"ok", "not_needed"}
        ):
            raise ValueError


def omitted_scope(data: dict) -> None:
    """A no-target reply answers for claude and codex only; a pin whose default covers any
    other provider is refused, never reported as that answer."""
    rows = [
        row
        for key in ("providers", "components", "sessions")
        for row in (data.get(key) or [])
        if isinstance(data.get(key), list)
    ]
    if any(not isinstance(row, dict) or row.get("vendor") not in OMITTED_PROVIDERS for row in rows):
        raise HarnessFailure("harness-provider-scope-unqualified")


class HarnessFailure(Exception):
    """A bounded failure, retaining whether a mutating helper could have started."""

    def __init__(self, reason: str, *, possible: bool = False, details: dict | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.possible = possible
        self.details = details or {}


_ANSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_CONTROL_RE = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
_PRIVATE_KEY_RE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----"
)
# Consume the scheme with its Authorization value so Bearer/Basic cannot be
# redacted alone while leaving the actual token behind.
_AUTH_RE = re.compile(
    r"""(?i)(authorization["']?\s*[:=]\s*["']?)(?:(?:bearer|basic|token)\s+)?[^\s,;"'}]+"""
)
_LABELS_RE = re.compile(
    r"""(?i)(bearer\s+|["']?(?:api[_-]?key|access[_-]?token|refresh[_-]?token"""
    r"""|client[_-]?secret|password|token|secret|\b[a-z][a-z0-9_]*_"""
    r"""(?:token|secret|secret_access_key|access_key_id))["']?\s*[:=]\s*["']?)[^\s,;"'}]+"""
)
_TOKEN_RE = re.compile(
    r"\b(?:sk-(?:ant-|proj-)?[A-Za-z0-9_-]{12,}|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[A-Z0-9]{16})\b"
)


def scrub(text: str) -> str:
    """Remove terminal controls and common credential syntax, not arbitrary private prose."""
    text = _ANSI_RE.sub("", text)
    text = _CONTROL_RE.sub("", text)
    text = _PRIVATE_KEY_RE.sub("[redacted private key]", text)
    text = _AUTH_RE.sub(r"\1[redacted]", text)
    text = _LABELS_RE.sub(r"\1[redacted]", text)
    return _TOKEN_RE.sub("[redacted]", text)


SESSION_FIELDS = {"session_id", "name", "cwd", "state", "updated_at", "created_at", "managed"}
SKIPPED_FIELDS = {
    "not_session",
    "duplicate",
    "identity_mismatch",
    "unverified",
    "unreadable",
    "decompressor_unavailable",
    "decompression_failed",
}
PAGE_FIELDS = {
    "sessions",
    "next_cursor",
    "complete",
    "total_candidates",
    "total_matched",
    "skipped",
    "unsupported_fields",
}
NULLABLE_TEXT = ("name", "cwd", "state", "updated_at", "created_at")


def validate_session_page(data: dict) -> None:
    """Require the keyset page contract; a pre-keyset artifact's page refuses, never passes.

    Nullable fields must be present: null means unknown, absence means a different contract.
    """
    if (
        not PAGE_FIELDS <= set(data)
        or not isinstance(data["sessions"], list)
        or not (data.get("next_cursor") is None or isinstance(data["next_cursor"], str))
        or type(data.get("complete")) is not bool
        or type(data.get("total_candidates")) is not int
        or not (data.get("total_matched") is None or type(data["total_matched"]) is int)
        or not isinstance(data.get("skipped"), dict)
        or set(data["skipped"]) != SKIPPED_FIELDS
        or any(type(v) is not int for v in data["skipped"].values())
        or not isinstance(data.get("unsupported_fields"), list)
    ):
        raise ValueError("pre-keyset or malformed session page")
    for row in data["sessions"]:
        if not isinstance(row, dict) or set(row) != SESSION_FIELDS:
            raise ValueError("unexpected session row fields")
        if any(row[key] is not None and not isinstance(row[key], str) for key in NULLABLE_TEXT):
            raise ValueError("session metadata must be text or null")
        if row["managed"] is not None and type(row["managed"]) is not bool:
            raise ValueError("session managed must be boolean or null")
        try:
            identifier(row["session_id"])
        except DeliveryError:
            raise ValueError("invalid session identity") from None


def trust_plan_digest(plan: dict) -> str:
    """Harness's plan digest: SHA-256 of the sorted compact UTF-8 JSON without the digest."""
    body = {key: value for key, value in plan.items() if key != "plan_sha256"}
    return hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()


def _directory_identity(value: object, fields: set[str]) -> bool:
    return (
        isinstance(value, dict)
        and set(value) == fields
        and all(type(value[key]) is int for key in fields - {"path"})
    )


def validate_trust_plan(plan: object, cwd: str, vendor: str = "claude") -> None:
    """The pinned projection exactly, bound to this cwd and to its own digest."""
    if not isinstance(plan, dict) or set(plan) != WORKER_TRUST_PLAN_FIELDS:
        raise ValueError("unexpected trust plan fields")
    config = plan["config_directory"]
    if vendor == "agy":
        schema, filename, key = AGY_TRUST_SCHEMA, "settings.json", ["trustedWorkspaces", cwd]
        valid_before = type(plan["before"]) is bool
    elif vendor == "grok":
        schema, filename, key = (
            GROK_TRUST_SCHEMA,
            "trusted_folders.toml",
            ["folders", cwd, "trusted"],
        )
        valid_before = type(plan["before"]) is bool
    else:
        schema = WORKER_TRUST_SCHEMA
        filename = ".claude.json"
        key = ["projects", cwd, "hasTrustDialogAccepted"]
        valid_before = plan["before"] is None or type(plan["before"]) is bool
    if (
        plan["schema"] != schema
        or plan["canonical_cwd"] != cwd
        or not _directory_identity(plan["directory_identity"], {"device", "inode"})
        or not _directory_identity(config, {"path", "device", "inode"})
        or not isinstance(config["path"], str)
        or not Path(config["path"]).is_absolute()
        or plan["file"] != str(Path(config["path"]) / filename)
        or plan["key"] != key
        or not valid_before
        or plan["after"] is not True
        or plan["changed"] is not (plan["before"] is not True)
        or plan["plan_sha256"] != trust_plan_digest(plan)
    ):
        raise ValueError("trust plan does not match the pinned projection")


def validate_trust_observation(observation: object, cwd: str) -> None:
    """The closed observation exactly, bound to this cwd. It reports a stored bit at one
    moment, never effective native trust, a plan or a permission."""
    if not isinstance(observation, dict) or set(observation) != WORKER_TRUST_OBSERVATION_FIELDS:
        raise ValueError("unexpected trust observation fields")
    config = observation["config_directory"]
    if (
        observation["schema"] != WORKER_TRUST_OBSERVATION_SCHEMA
        or observation["canonical_cwd"] != cwd
        or not _directory_identity(observation["directory_identity"], {"device", "inode"})
        or not _directory_identity(config, {"path", "device", "inode"})
        or not isinstance(config["path"], str)
        or not Path(config["path"]).is_absolute()
        or observation["key"] != ["projects", cwd, "hasTrustDialogAccepted"]
        or not (observation["before"] is None or type(observation["before"]) is bool)
    ):
        raise ValueError("trust observation does not match the pinned shape")


def validate_trust_effect(trust: object, cwd: str) -> None:
    """A verified apply: exactly one of applied/unchanged, and the bit observed true after.
    before_observed is null when the cwd's own key was absent."""
    if (
        not isinstance(trust, dict)
        or set(trust) != WORKER_TRUST_FIELDS
        or trust["cwd"] != cwd
        or type(trust["applied"]) is not bool
        or type(trust["unchanged"]) is not bool
        or trust["applied"] == trust["unchanged"]
        or not (trust["before_observed"] is None or type(trust["before_observed"]) is bool)
        or trust["after_observed"] is not True
        or not isinstance(trust["receipt"], str)
        or not Path(trust["receipt"]).is_absolute()
    ):
        raise ValueError("trust effect does not match the pinned shape")


def validate_codex_endpoint(endpoint: object) -> str:
    """Return the exact normalized absolute socket path for a Codex unix:/// endpoint."""
    if not isinstance(endpoint, str) or not endpoint.startswith("unix:///"):
        raise ValueError("Codex requires a resolved absolute unix://PATH endpoint")
    path = endpoint[len("unix://") :]
    if (
        os.path.normpath(path) != path
        or len(endpoint.encode()) > 4096
        or any(ord(c) < 32 for c in endpoint)
    ):
        raise ValueError("Retain the exact absolute Codex socket path")
    return path


class HarnessClient:
    """Each call has a fresh bounded process; durable idempotency belongs to Machine."""

    def __init__(self, root: Path, *, claude_config: Path | None = None) -> None:
        self.profile = root / "harness.json"
        self.claude_config = claude_config

    def _env(self) -> dict[str, str]:
        environment = dict(os.environ)
        if self.claude_config is not None:
            environment["CLAUDE_CONFIG_DIR"] = str(self.claude_config)
        return environment

    @staticmethod
    def _file_sha256(path: Path) -> str:
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    @staticmethod
    def _profile_has_feature(profile: dict, vendor: str, feature: str) -> bool:
        features = profile.get("qualified_features", {})
        if not isinstance(features, dict):
            return False
        items = features.get(vendor, [])
        return (
            isinstance(items, list) and all(isinstance(i, str) for i in items) and feature in items
        )

    def has_feature(self, vendor: str, feature: str) -> bool:
        """The pinned profile's qualified feature for a vendor; anything unreadable is false."""
        try:
            if self.profile.stat().st_size > 65536:
                return False
            profile = json.loads(self.profile.read_text())
            if not isinstance(profile, dict) or profile.get("protocol") != PROTOCOL:
                return False
            return self._profile_has_feature(profile, vendor, feature)
        except (OSError, ValueError, TypeError, AttributeError):
            return False

    def _verify_profile(self, vendors: set[str]) -> tuple[list[str], dict]:
        try:
            if self.profile.stat().st_size > 65536:
                raise ValueError
            profile = json.loads(self.profile.read_text())
            if not isinstance(profile, dict) or profile.get("protocol") != PROTOCOL:
                raise ValueError
            interpreter = Path(profile["python"])
            root = Path(profile["root"])
            entry = Path(profile["entrypoint"])
            if not all(p.is_absolute() for p in (interpreter, root, entry)):
                raise ValueError
            root = root.resolve(strict=True)
            entry = entry.resolve(strict=True)
            if not entry.is_relative_to(root):
                raise ValueError
            hashes = profile["sha256"]
            required = {str(entry.relative_to(root)), *CORE_ARTIFACT_FILES}
            if "agy" in vendors:
                required |= AGY_ARTIFACT_FILES
            if "grok" in vendors:
                required |= GROK_ARTIFACT_FILES
            if not isinstance(hashes, dict) or not required <= hashes.keys():
                raise ValueError
            for relative, digest in hashes.items():
                path = (root / relative).resolve(strict=True)
                if not path.is_relative_to(root) or path.stat().st_size > 4 * 1024 * 1024:
                    raise ValueError
                if self._file_sha256(path) != digest:
                    raise ValueError
            if self._file_sha256(interpreter) != profile["python_sha256"]:
                raise ValueError
            if not isinstance(profile.get("qualified_operations"), dict):
                raise ValueError
            return [str(interpreter), "-I", str(HARNESS_CALL_PATH), str(root)], profile
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            raise HarnessFailure("harness-profile-unavailable") from None

    def _check_gates(self, gates: list[tuple[str, str, tuple[str, ...]]]) -> tuple[list[str], dict]:
        command, profile = self._verify_profile({vendor for vendor, _, _ in gates})
        for vendor, operation, required_features in gates:
            operations = profile["qualified_operations"].get(vendor, [])
            if not isinstance(operations, list) or any(
                not isinstance(item, str) for item in operations
            ):
                raise HarnessFailure("harness-profile-unavailable")
            if operation not in operations:
                raise HarnessFailure("harness-capability-unqualified")
            features = profile.get("qualified_features", {}).get(vendor, [])
            if not isinstance(features, list) or any(
                not isinstance(item, str) for item in features
            ):
                raise HarnessFailure("harness-profile-unavailable")
            for feature in required_features:
                if feature not in features:
                    raise HarnessFailure("harness-feature-unqualified:" + feature)
        return command, profile

    def _command(
        self, vendor: str, operation: str, required_features: tuple[str, ...] = ()
    ) -> list[str]:
        return self._check_gates([(vendor, operation, required_features)])[0]

    def check_qualified(
        self, vendor: str, operation: str, required_features: tuple[str, ...] = ()
    ) -> None:
        """Verify the pinned artifact and confirm one vendor operation/feature gate."""
        self._command(vendor, operation, required_features)

    @staticmethod
    def _common_envelope(result: dict) -> None:
        if (
            result.get("cleanup") not in CLEANUP_VALUES
            or not isinstance(result.get("evidence"), list)
            or not isinstance(result.get("observed_at"), str)
        ):
            raise ValueError

    def _rpc(
        self,
        command: list[str],
        request: dict,
        deadline: float,
        dispatches: set[str],
        *,
        possible: bool,
        extra: Any,
        use_env: bool = True,
    ) -> tuple[dict, dict]:
        encoded = canonical(request).encode()
        if len(encoded) > MAX_REQUEST:
            raise HarnessFailure("harness-request-limit")
        env = self._env() if use_env else dict(os.environ)
        raw, process_info = self._run(command, encoded, deadline, possible, env)
        result = self._checked(
            request, raw, process_info, dispatches, possible=possible, extra=extra
        )
        return result, process_info

    @staticmethod
    def target(thread: Thread, route: dict) -> dict:
        try:
            identifier(thread.session_id)
        except DeliveryError:
            raise HarnessFailure("harness-target-invalid") from None
        target = {"vendor": thread.harness, "session_id": thread.session_id}
        if thread.harness == "codex":
            endpoint = route.get("app_server_endpoint")
            try:
                validate_codex_endpoint(endpoint)
            except ValueError:
                raise HarnessFailure("harness-endpoint-invalid") from None
            target["endpoint"] = endpoint
        return target

    def call(
        self, operation: str, target: dict, correlation: str, *, deadline: float, **options: Any
    ) -> dict:
        features = revival_features(target["vendor"], operation)
        if operation == "snapshot" and options.get("allow_attach") is True:
            features = ("attach_snapshot",)
        command = self._command(target["vendor"], operation, features)
        available = deadline - time.monotonic()
        if available < 1.1:
            raise HarnessFailure("harness-deadline")
        limit = (
            AGY_DELIVER_TIMEOUT
            if operation == "deliver" and target["vendor"] in {"agy", "grok"}
            else 25
        )
        request = {
            "protocol": PROTOCOL,
            "operation": operation,
            "target": target,
            "correlation": correlation,
            "timeout_seconds": min(limit, available - 1),
            **options,
        }
        prompt = options.get("prompt")
        if prompt is not None and (
            not isinstance(prompt, str) or len(prompt.encode()) > MAX_PROMPT
        ):
            raise HarnessFailure("harness-prompt-limit")
        encoded = canonical(request).encode()
        if len(encoded) > MAX_REQUEST:
            raise HarnessFailure("harness-request-limit")
        raw, process_info = self._run(
            command, encoded, deadline, operation == "deliver", self._env()
        )
        try:
            result = json.loads(raw)
            if not isinstance(result, dict) or any(
                result.get(k) != request[k]
                for k in ("protocol", "operation", "target", "correlation")
            ):
                raise ValueError
            if (
                result.get("status") not in {"ok", "unavailable", "invalid", "uncertain"}
                or result.get("dispatch") not in {"not_started", "possible", "queued", "confirmed"}
                or result.get("cleanup") not in CLEANUP_VALUES
                or not isinstance(result.get("data"), dict)
                or not isinstance(result.get("evidence"), list)
                or type(result.get("partial")) is not bool
                or type(result.get("truncated")) is not bool
                or not isinstance(result.get("reason"), str)
                or len(result["reason"]) > 200
                or not isinstance(result.get("observed_at"), str)
            ):
                raise ValueError
            if result["dispatch"] == "confirmed" and result["status"] not in {"ok", "uncertain"}:
                raise ValueError
            if operation not in {"deliver", "reconcile"} and result["dispatch"] != "not_started":
                raise ValueError
            for item in result["evidence"]:
                if not isinstance(item, dict):
                    raise ValueError
                if item.get("session_id", target.get("session_id")) != target.get("session_id"):
                    raise ValueError
            if process_info["reason"] and result["dispatch"] not in {"confirmed", "queued"}:
                raise HarnessFailure(
                    process_info["reason"], possible=operation == "deliver", details=process_info
                )
            result["consumer_process"] = process_info
            if process_info["cleanup"] != "ok" and result["cleanup"] != "failed":
                result["cleanup"] = process_info["cleanup"]
            return result
        except (ValueError, TypeError, UnicodeError):
            raise HarnessFailure(
                "harness-response-invalid", possible=operation == "deliver"
            ) from None

    def prompt_limit(self, vendor: str) -> int | None:
        """Read only qualified transport capabilities. Missing evidence is unknown."""
        try:
            command = self._command(vendor, "capabilities")
            request = {
                "protocol": PROTOCOL,
                "operation": "capabilities",
                "target": {"vendor": vendor},
                "correlation": str(uuid4()),
                "timeout_seconds": 2,
                "max_bytes": MAX_RESPONSE,
            }
            result, _ = self._rpc(
                command,
                request,
                time.monotonic() + 3,
                {"not_started"},
                possible=False,
                extra=self._common_envelope,
            )
        except HarnessFailure:
            return None
        if (
            result["status"] != "ok"
            or result["partial"]
            or result["truncated"]
            or result["cleanup"] not in {"ok", "not_needed"}
        ):
            return None
        data = result["data"]
        profiles = data.get("input_profiles", {})
        if not isinstance(profiles, dict) or not isinstance(profiles.get(vendor, {}), dict):
            return None
        profile = profiles.get(vendor, {})
        limits = [
            source["max_prompt_bytes"] for source in (data, profile) if "max_prompt_bytes" in source
        ]
        if not limits or any(type(value) is not int or value <= 0 for value in limits):
            return None
        return min(limits)

    def ensure_codex_daemon(self, endpoint: str, *, deadline: float) -> None:
        """Ask the pinned adapter to ready its exact managed endpoint before launch."""
        result = self.call(
            "daemon_ensure",
            {"vendor": "codex", "endpoint": endpoint},
            str(uuid4()),
            deadline=deadline,
        )
        if result["status"] != "ok":
            raise HarnessFailure(result["reason"])
        if (
            result["data"].get("status") != "running"
            or type(result["data"].get("started")) is not bool
            or result["cleanup"] not in {"ok", "not_needed"}
            or result["partial"]
            or result["truncated"]
        ):
            raise HarnessFailure("harness-response-invalid")

    def guide(self) -> dict:
        """The pinned artifact's own API.md with provenance; never a copied summary."""
        try:
            if self.profile.stat().st_size > 65536:
                raise ValueError
            profile = json.loads(self.profile.read_text())
            root = Path(profile["root"]).resolve(strict=True)
            path = (root / "API.md").resolve(strict=True)
            if not path.is_relative_to(root) or path.stat().st_size > MAX_RESPONSE:
                raise ValueError
            data = path.read_bytes()
            return {
                "topic": "harness",
                "text": data.decode("utf-8"),
                "provenance": {
                    "artifact_root": str(root),
                    "api_md_sha256": hashlib.sha256(data).hexdigest(),
                    "protocol": profile.get("protocol"),
                    "qualified_operations": profile.get("qualified_operations"),
                    "qualified_features": profile.get("qualified_features", {}),
                    "note": "API.md ships with the pinned artifact but is not one of the "
                    "profile's hashed runtime files",
                },
            }
        except (OSError, ValueError, KeyError, TypeError, UnicodeError):
            raise DeliveryError(
                "unavailable", "Pinned Harness guide is unavailable on this machine"
            ) from None

    def sessions(self, vendor: str, options: dict, *, deadline: float) -> dict:
        """Read-only keyset enumeration; refuses an artifact not qualified for keyset paging."""
        command = self._command(vendor, "sessions", ("keyset_sessions",))
        available = deadline - time.monotonic()
        if available < 1.1:
            raise HarnessFailure("harness-deadline")
        request = {
            "protocol": PROTOCOL,
            "operation": "sessions",
            "target": {"vendor": vendor},
            "correlation": str(uuid4()),
            "timeout_seconds": min(25, available - 1),
            **options,
        }

        def page(result: dict) -> None:
            if result["status"] == "ok":
                validate_session_page(result["data"])

        result, _ = self._rpc(
            command, request, deadline, {"not_started"}, possible=False, extra=page
        )
        return result

    def control(
        self, operation: str, target: dict, options: dict, *, timeout: float, end: float
    ) -> dict:
        """One existing-session control, single attempt; refuses an unqualified operation, and
        refuses before starting Harness unless its whole budget and cleanup fit before end."""
        command = self._command(
            target["vendor"], operation, revival_features(target["vendor"], operation)
        )
        request = {
            "protocol": PROTOCOL,
            "operation": operation,
            "target": target,
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
            **options,
        }
        transcript_reads = (
            target["vendor"] == "claude"
            and operation not in {"compact", "rename"}
            and self.has_feature("claude", "transcript_reads")
        )
        possible = control_may_mutate(target["vendor"], operation, transcript_reads)
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("control-deadline")
        result, _ = self._rpc(
            command,
            request,
            deadline,
            {"not_started", "possible"},
            possible=possible,
            extra=self._common_envelope,
        )
        return result

    def evidence(
        self,
        operation: str,
        gates: set[tuple[str, str]],
        fields: dict,
        *,
        timeout: float,
        end: float,
    ) -> dict:
        """One read-only evidence call; every (vendor, operation) it depends on must be
        qualified, and it starts only when its whole budget and cleanup fit before end."""
        if operation not in EVIDENCE_OPERATIONS or not gates:
            raise HarnessFailure("harness-operation-invalid")
        command, _ = self._check_gates([(vendor, name, ()) for vendor, name in sorted(gates)])
        request = {
            "protocol": PROTOCOL,
            "operation": operation,
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
            **fields,
        }
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("evidence-deadline")

        def shape(result: dict) -> None:
            self._common_envelope(result)
            if "scope" in fields:
                scope_reply(operation, fields["scope"]["targets"], result)
            if "target" not in fields:
                omitted_scope(result["data"])

        result, process_info = self._rpc(
            command, request, deadline, {"not_started"}, possible=False, extra=shape
        )
        result["consumer_process"] = {
            key: process_info[key] for key in ("returncode", "cleanup", "reason")
        }
        return result

    def update(
        self, harness: str, dry_run: bool, max_bytes: int, *, timeout: float, end: float
    ) -> dict:
        """One Harness CLI update or dry run for one provider. A real update may have run the
        native updater once it starts, so a lost reply, timeout or kill is possible, never
        not_started; nothing here retries."""
        command = self._command(harness, "update")
        request = {
            "protocol": PROTOCOL,
            "operation": "update",
            "target": {"vendor": harness},
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
            "components": ["cli"],
            "dry_run": dry_run,
            "max_bytes": max_bytes,
        }
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("update-deadline")
        possible = not dry_run

        def shape(result: dict) -> None:
            self._common_envelope(result)
            if result["status"] == "ok":
                body = result["data"].get("update")
                if not isinstance(body, dict) or not isinstance(body.get("rows"), list):
                    raise ValueError

        dispatches = {"not_started"} if dry_run else {"not_started", "possible"}
        result, process_info = self._rpc(
            command, request, deadline, dispatches, possible=possible, extra=shape
        )
        result["consumer_process"] = {
            key: process_info[key] for key in ("returncode", "cleanup", "reason")
        }
        return result

    def worker_name(
        self,
        harness: str,
        cwd: str,
        project: str | None,
        name: str | None,
        *,
        timeout: float,
        end: float,
    ) -> dict:
        """Harness's pure new-worker name for one provider and directory, in the bus-handle
        format. No native or configuration effect, so every failure is not_started. The
        caller re-validates the name and owns collision handling."""
        command = self._command(harness, "worker_name")
        request = {
            "protocol": PROTOCOL,
            "operation": "worker_name",
            "target": {"vendor": harness},
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
            "max_bytes": WORKER_NAME_BYTES,
            "cwd": cwd,
            "constraint": "bus-handle",
        }
        if project is not None:
            request["project"] = project
        if name is not None:
            request["name"] = name
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("worker-name-deadline")

        def shape(result: dict) -> None:
            if result["status"] == "ok" and set(result["data"]) != WORKER_NAME_FIELDS:
                raise ValueError

        result, _ = self._rpc(
            command, request, deadline, {"not_started"}, possible=False, extra=shape
        )
        return result

    def trust_apply(self, vendor: str = "claude") -> bool:
        """Whether this host's profile enables the automatic trust write (feature trust_apply)."""
        return self.has_feature(vendor, "trust_apply")

    def worker_trust(
        self,
        cwd: str,
        *,
        expected_plan_sha256: str | None = None,
        correlation: str | None = None,
        timeout: float,
        end: float,
        vendor: str = "claude",
    ) -> dict:
        """Harness's exact-workspace trust step for a new Claude worker: a read-only dry run,
        or, with that dry run's digest and the caller's correlation, one apply. An apply may
        have written once its process starts, so a lost or late reply is possible, never
        not_started; nothing here retries. The environment is the native launch's own, so
        Harness selects the configuration the launch reads."""
        command = self._command(vendor, "worker_trust")
        dry_run = expected_plan_sha256 is None
        if not dry_run and (not isinstance(correlation, str) or not correlation):
            raise HarnessFailure("worker-trust-correlation")
        request = {
            "protocol": PROTOCOL,
            "operation": "worker_trust",
            "target": {"vendor": vendor},
            "correlation": str(uuid4()) if dry_run else correlation,
            "timeout_seconds": timeout,
            "max_bytes": WORKER_TRUST_BYTES,
            "cwd": cwd,
            "managed_directory": cwd,
            "dry_run": dry_run,
        }
        if not dry_run:
            request["expected_plan_sha256"] = expected_plan_sha256
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("worker-trust-deadline")

        def acp_shape(result: dict) -> None:
            """agy and grok keep data.plan beside the apply's data.trust."""
            data = result["data"]
            if "observation" in data:
                raise ValueError
            if result["status"] != "ok":
                return
            if dry_run:
                if set(data) != {"plan"} or result["dispatch"] != "not_started":
                    raise ValueError
                validate_trust_plan(data["plan"], cwd, vendor)
                return
            if "plan" in data:
                validate_trust_plan(data["plan"], cwd, vendor)
                if data["plan"]["plan_sha256"] != expected_plan_sha256:
                    raise ValueError
            if result["reason"] == "trust-receipt-exists":
                if set(data) - {"plan"} != {"trust", "receipt_outcome"}:
                    raise ValueError
                return
            if set(data) != {"plan", "trust"}:
                raise ValueError
            validate_trust_effect(data["trust"], cwd)
            if result["dispatch"] != ("possible" if data["trust"]["applied"] else "not_started"):
                raise ValueError

        def shape(result: dict) -> None:
            self._common_envelope(result)
            if vendor in {"agy", "grok"}:
                acp_shape(result)
                return
            data = result["data"]
            if result["status"] != "ok":
                if "observation" in data:
                    # Only an initial dry run's topology refusal may carry one, and only alone.
                    if (
                        not dry_run
                        or result["reason"] != "trust-topology-unqualified"
                        or set(data) != {"observation"}
                    ):
                        raise ValueError
                    validate_trust_observation(data["observation"], cwd)
                return
            if dry_run:
                if set(data) != {"plan"} or result["dispatch"] != "not_started":
                    raise ValueError
                validate_trust_plan(data["plan"], cwd)
            elif result["reason"] == "trust-receipt-exists":
                # A replay reports retained evidence; it is never a fresh effect.
                if set(data) != {"trust", "receipt_outcome"}:
                    raise ValueError
            else:
                if set(data) != {"trust"}:
                    raise ValueError
                validate_trust_effect(data["trust"], cwd)
                if result["dispatch"] != (
                    "possible" if data["trust"]["applied"] else "not_started"
                ):
                    raise ValueError

        dispatches = {"not_started"} if dry_run else {"not_started", "possible"}
        result, _ = self._rpc(
            command, request, deadline, dispatches, possible=not dry_run, extra=shape
        )
        return result

    def create(
        self,
        cwd: str,
        model: str,
        effort: str,
        name: str | None,
        prompt: str | None,
        correlation: str,
        *,
        timeout: float,
        end: float,
        vendor: str = "agy",
    ) -> dict:
        """One Harness ACP creation (`agy` or `grok`) with the caller's durable correlation.
        Harness binds the whole request to that correlation, so the same correlation is never sent
        with other fields; a started process may have created, so a lost reply is possible."""
        now = time.monotonic()
        timeout = min(timeout, end - now - CLEANUP_MARGIN)
        if timeout < 2:
            raise HarnessFailure("create-deadline")
        command = self._command(vendor, "create")
        expected_requested: dict[str, Any] = {"model": model, "effort": effort}
        request: dict[str, Any] = {
            "protocol": PROTOCOL,
            "operation": "create",
            "target": {"vendor": vendor},
            "correlation": correlation,
            "timeout_seconds": timeout,
            "max_bytes": CREATE_BYTES,
            "cwd": cwd,
            "managed_directory": cwd,
            "model": model,
            "effort": effort,
        }
        if vendor == "agy":
            request["execution_mode"] = "auto"
            expected_requested["execution_mode"] = "auto"
        if name is not None:
            request["name"] = name
        if prompt:
            if len(prompt.encode()) > MAX_PROMPT:
                raise HarnessFailure("harness-prompt-limit")
            request["prompt"] = prompt
        deadline = now + timeout + CLEANUP_MARGIN

        def shape(result: dict) -> None:
            self._common_envelope(result)
            data = result["data"]
            if not data and result["status"] != "ok":
                return
            if set(data) != {"creation"}:
                raise ValueError
            creation = data["creation"]
            if not isinstance(creation, dict) or creation.get("state") not in CREATION_STATES:
                raise ValueError
            if set(creation) == INCOMPLETE_CREATION_FIELDS:
                if (
                    result["status"] == "ok"
                    or creation["state"] != "possible"
                    or creation["session_id"] is not None
                    or creation["reconciled"] is not True
                ):
                    raise ValueError
                return
            session = creation.get("session_id")
            if session is not None:
                identifier(session)
            if set(creation) != CREATION_FIELDS or (
                result["status"] == "ok" and (creation["state"] != "created" or session is None)
            ):
                raise ValueError
            if (
                creation["cwd"] != cwd
                or creation["requested_settings"] != expected_requested
                or type(creation["reconciled"]) is not bool
                or not (
                    creation["native_settings"] is None
                    or isinstance(creation["native_settings"], dict)
                )
                or not isinstance(creation["input"], dict)
                or not isinstance(creation["input"].get("state"), str)
            ):
                raise ValueError
            if creation["state"] != "not_started" and result["dispatch"] != "possible":
                raise ValueError

        result, _ = self._rpc(
            command,
            request,
            deadline,
            {"not_started", "possible"},
            possible=True,
            extra=shape,
            use_env=False,
        )
        return result

    def stop(self, target: dict, *, timeout: float, end: float) -> dict:
        """One Harness agy stop of an exact owned session; it closes the owned frontend and
        reports its verified cleanup. A started process may have closed it."""
        command = self._command(target["vendor"], "stop")
        request = {
            "protocol": PROTOCOL,
            "operation": "stop",
            "target": target,
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
        }
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("stop-deadline")
        result, _ = self._rpc(
            command,
            request,
            deadline,
            {"not_started"},
            possible=True,
            extra=self._common_envelope,
            use_env=False,
        )
        return result

    def cancel(self, target: dict, *, timeout: float, end: float, max_bytes: int = 32768) -> dict:
        """One Harness agy cancel of an active turn on an exact owned session, also cancelling
        pending native permission callbacks (cancelled only, never allow/deny) without closing
        the frontend. A started process may have sent cancellation."""
        command = self._command(target["vendor"], "cancel")
        request = {
            "protocol": PROTOCOL,
            "operation": "cancel",
            "target": target,
            "correlation": str(uuid4()),
            "timeout_seconds": timeout,
            "max_bytes": max_bytes,
        }
        deadline = time.monotonic() + timeout + CLEANUP_MARGIN
        if deadline > end:
            raise HarnessFailure("cancel-deadline")
        result, _ = self._rpc(
            command,
            request,
            deadline,
            {"not_started", "possible"},
            possible=True,
            extra=self._common_envelope,
            use_env=False,
        )
        return result

    @staticmethod
    def _checked(
        request: dict,
        raw: bytes,
        process_info: dict,
        dispatches: set[str],
        *,
        possible: bool,
        extra: Any,
    ) -> dict:
        """Echo, status and shape checks shared by sessions and controls."""
        try:
            result = json.loads(raw)
            if (
                not isinstance(result, dict)
                or result.get("protocol") != PROTOCOL
                or result.get("operation") != request["operation"]
                or result.get("status") not in {"ok", "unavailable", "invalid", "uncertain"}
                or result.get("dispatch") not in dispatches
                or not isinstance(result.get("data"), dict)
                or type(result.get("partial")) is not bool
                or type(result.get("truncated")) is not bool
                or not isinstance(result.get("reason"), str)
                or len(result["reason"]) > 200
            ):
                raise ValueError
            # An invalid request nulls target and correlation by contract; a served result
            # must echo both exactly.
            if result["status"] != "invalid" and any(
                result.get(k) != request.get(k) for k in ("target", "correlation")
            ):
                raise ValueError
            extra(result)
        except (ValueError, TypeError, KeyError, UnicodeError):
            raise HarnessFailure(
                "harness-response-invalid", possible=possible, details=process_info
            ) from None
        # Harness exits 2 exactly when it returns a classified invalid request; that refusal
        # is the answer, not a process failure. Every other nonzero exit or process anomaly
        # stays a failure.
        refusal = (
            result["status"] == "invalid"
            and process_info["returncode"] == 2
            and process_info["reason"] == "harness-process-failed"
        )
        if process_info["reason"] and not refusal:
            raise HarnessFailure(process_info["reason"], possible=possible, details=process_info)
        return result

    @staticmethod
    def _run(
        command: list[str],
        payload: bytes,
        deadline: float,
        mutation: bool,
        environment: dict[str, str],
    ) -> tuple[bytes, dict]:
        try:
            process = subprocess.Popen(
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
                env=environment,
            )
        except OSError:
            raise HarnessFailure("harness-spawn-unavailable") from None
        output, stderr = bytearray(), bytearray()
        offset, stderr_bytes = 0, 0
        reason = None
        cleanup = "ok"
        try:
            with selectors.DefaultSelector() as selector:
                for pipe, event in (
                    (process.stdin, selectors.EVENT_WRITE),
                    (process.stdout, selectors.EVENT_READ),
                    (process.stderr, selectors.EVENT_READ),
                ):
                    os.set_blocking(pipe.fileno(), False)
                    selector.register(pipe, event)
                while selector.get_map():
                    left = deadline - time.monotonic()
                    if left <= 0:
                        reason = "harness-deadline"
                        break
                    events = selector.select(min(left, 0.05))
                    for key, _ in events:
                        pipe = key.fileobj
                        if pipe is process.stdin:
                            try:
                                offset += os.write(pipe.fileno(), payload[offset : offset + 65536])
                            except BrokenPipeError:
                                offset = len(payload)
                            if offset == len(payload):
                                selector.unregister(pipe)
                                pipe.close()
                        else:
                            data = os.read(pipe.fileno(), 65536)
                            if not data:
                                selector.unregister(pipe)
                            elif pipe is process.stdout:
                                output.extend(data)
                                if len(output) > MAX_RESPONSE:
                                    reason = "harness-response-limit"
                                    break
                            else:
                                stderr_bytes += len(data)
                                stderr.extend(data[: max(0, 8192 - len(stderr))])
                                if stderr_bytes > 8192:
                                    reason = "harness-stderr-limit"
                                    break
                    if reason:
                        break
                    if not events and process.poll() is not None:
                        try:
                            json.loads(output)
                        except (ValueError, UnicodeError):
                            pass
                        else:
                            reason = "harness-inherited-pipes-open"
                            break
                if reason is None:
                    try:
                        process.wait(timeout=max(0.001, deadline - time.monotonic()))
                    except subprocess.TimeoutExpired:
                        reason = "harness-deadline"
        except OSError:
            reason = "harness-io-unavailable"
        finally:
            if process.poll() is None:
                cleanup = "unknown"
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    process.wait(timeout=0.25)
                except subprocess.TimeoutExpired:
                    reason = reason or "harness-cleanup-unconfirmed"
            for pipe in (process.stdin, process.stdout, process.stderr):
                pipe.close()
        if process.returncode not in (0, None):
            reason = reason or "harness-process-failed"
            cleanup = "failed"
        if reason == "harness-inherited-pipes-open":
            cleanup = "unknown"
        metadata = {
            "returncode": process.returncode,
            "cleanup": cleanup,
            "reason": reason,
            "stderr_bytes": stderr_bytes,
            "stderr": launch_output(bytes(stderr)),
        }
        if len(output) > MAX_RESPONSE:
            raise HarnessFailure("harness-response-limit", possible=mutation, details=metadata)
        if not output:
            raise HarnessFailure(
                reason or "harness-response-invalid", possible=mutation, details=metadata
            )
        return bytes(output), metadata
