"""Immutable identities and the single canonical envelope encoding."""

from __future__ import annotations

import base64
import binascii
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

HARNESSES = ("claude", "codex", "agy", "grok")
UPDATABLE_HARNESSES = ("claude", "codex", "agy", "grok")
COMPONENTS = ("cli", "daemon", "desktop")
AGY_PREINPUT_RESUME_REASONS = frozenset({"agy-startup-uncertain", "agy-native-deadline"})
GROK_PREINPUT_RESUME_REASONS = frozenset({"grok-startup-uncertain", "grok-native-deadline"})

REASONS = frozenset(
    {
        "message-too-large",
        "invalid-envelope",
        "invalid-request",
        "unavailable",
        "invalid-name",
        "unknown-sender",
        "unknown-destination",
        "unmanaged",
        "management-unverified",
        "handle-in-use",
        "foreign-nexus",
        "id-mismatch",
        "integrity-conflict",
        "stale-attempt",
        "uncorrelated-evidence",
        "not-found",
        "invalid-state",
        "already-exists",
        "not-initialized",
        "service-stopping",
        "component-unqualified",
        "update-busy",
        "session-busy",
        "approval-needed",
        "internal-error",
    }
)


class DeliveryError(ValueError):
    """A stable machine-readable reason plus a human-readable explanation."""

    def __init__(self, reason: str, detail: str) -> None:
        if reason not in REASONS:
            raise ValueError(f"Undeclared delivery reason: {reason}")
        self.reason = reason
        self.detail = detail
        super().__init__(detail)


class MessageTooLarge(DeliveryError):
    """A definite correction before acceptance, never an uncertain transport failure."""

    def __init__(self, actual_bytes: int, allowed_bytes: int) -> None:
        self.correction = {
            "scope": "native-message-array",
            "unit": "UTF-8 bytes",
            "actual_bytes": actual_bytes,
            "allowed_bytes": allowed_bytes,
        }
        super().__init__(
            "message-too-large",
            f"Encoded native message uses {actual_bytes} UTF-8 bytes, limit {allowed_bytes}. "
            "Shorten the body or attach the full content with prepare_message and "
            "submit_message attachments (CLI: folded send --attach FILE). "
            "Check message_limits before preparing the corrected message.",
        )


class State(StrEnum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    UNCERTAIN = "uncertain"
    DELIVERED = "delivered"
    NOT_DELIVERED = "not_delivered"
    WITHDRAWN = "withdrawn"
    UNSUBSCRIBED = "unsubscribed"
    UNMANAGED = "unmanaged"
    BOUNCED = "bounced"
    DEAD_LETTER = "dead_letter"


def canonical(value: Any) -> str:
    try:
        text = json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        )
        text.encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise DeliveryError("invalid-envelope", "Values must be valid UTF-8 JSON") from exc
    return text


def identifier(value: str, *, nonce: bool = False) -> str:
    try:
        parsed = UUID(value)
        if str(parsed) != value or (nonce and parsed.version != 4):
            raise ValueError
    except (ValueError, TypeError, AttributeError) as exc:
        raise DeliveryError("invalid-envelope", "Expected a canonical UUID") from exc
    return value


def name(value: str) -> str:
    if not isinstance(value, str) or not value.isascii():
        raise DeliveryError("invalid-name", "Names must be ASCII")
    normalized = value.lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", normalized):
        raise DeliveryError("invalid-name", "Use 1–63 ASCII letters, digits or hyphens")
    return normalized


def topic(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise DeliveryError("invalid-name", "A topic is a slash-separated path")
    return "/".join(name(part) for part in value.split("/"))


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def timestamp(value: str) -> datetime:
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z", value
    ):
        raise DeliveryError("invalid-envelope", "Send time must be UTC with six fractional digits")
    try:
        return datetime.strptime(value, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=UTC)
    except ValueError as exc:
        raise DeliveryError("invalid-envelope", "Invalid calendar time") from exc


MAX_RETENTION_DAYS = 36500
MAX_RETENTION_BYTES = 1024**5
DEFAULT_RETENTION_DAYS = 30
DEFAULT_NEXUS_MAX_BYTES = 2_000_000_000
DEFAULT_LOG_MAX_AGE_DAYS = 30
DEFAULT_LOG_MAX_BYTES = 200_000_000
MAX_ATTACHMENTS_PER_MESSAGE = 10
MAX_ATTACHMENT_BYTES = 2 * 1024 * 1024
MAX_MESSAGE_ATTACHMENT_BYTES = 8 * 1024 * 1024


def media_type(value: str) -> str:
    if not isinstance(value, str) or not value.isascii() or len(value) > 128:
        raise DeliveryError("invalid-request", "Attachment media_type must be an ASCII MIME type")
    normalized = value.lower()
    if not re.fullmatch(
        r"[a-z0-9][a-z0-9!#$&^_.+-]{0,63}/[a-z0-9][a-z0-9!#$&^_.+-]{0,63}", normalized
    ):
        raise DeliveryError("invalid-request", "Attachment media_type must be type/subtype")
    return normalized


def attachment_filename(value: str | None) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 255
        or "/" in value
        or "\\" in value
        or "\x00" in value
        or value in {".", ".."}
    ):
        raise DeliveryError("invalid-request", "Attachment filename must be a safe basename")
    canonical(value)
    return value


@dataclass(frozen=True)
class AttachmentRef:
    media_type: str
    size_bytes: int
    sha256: str
    filename: str | None = None

    def __post_init__(self) -> None:
        if media_type(self.media_type) != self.media_type:
            raise DeliveryError("invalid-envelope", "Attachment media_type must be normalized")
        if type(self.size_bytes) is not int or not 0 <= self.size_bytes <= MAX_ATTACHMENT_BYTES:
            raise DeliveryError(
                "invalid-request",
                f"Attachment size_bytes must be 0..{MAX_ATTACHMENT_BYTES}",
            )
        message_hash(self.sha256)
        attachment_filename(self.filename)

    def as_dict(self) -> dict[str, Any]:
        value: dict[str, Any] = {
            "media_type": self.media_type,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
        }
        if self.filename is not None:
            value["filename"] = self.filename
        return value

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> AttachmentRef:
        required = {"media_type", "size_bytes", "sha256"}
        if (
            not isinstance(value, dict)
            or not required <= set(value)
            or set(value) - required - {"filename"}
        ):
            raise DeliveryError("invalid-envelope", "Attachment ref has unknown or missing fields")
        if "filename" in value and value["filename"] is None:
            raise DeliveryError("invalid-envelope", "Absent attachment filename must be omitted")
        return cls(
            value["media_type"],
            value["size_bytes"],
            value["sha256"],
            value.get("filename"),
        )


def decode_attachment_bytes(value: Any) -> bytes:
    if isinstance(value, bytes):
        raw = value
    elif isinstance(value, str):
        try:
            raw = base64.b64decode(value.encode("ascii"), validate=True)
        except (UnicodeEncodeError, binascii.Error, ValueError) as exc:
            raise DeliveryError(
                "invalid-request", "Attachment content must be valid base64"
            ) from exc
    elif (
        isinstance(value, dict)
        and set(value) <= {"content_base64", "media_type", "filename"}
        and "content_base64" in value
    ):
        raw = decode_attachment_bytes(value["content_base64"])
    else:
        raise DeliveryError(
            "invalid-request", "Attachment payload must be base64 string or {content_base64}"
        )
    if len(raw) > MAX_ATTACHMENT_BYTES:
        raise DeliveryError(
            "invalid-request",
            f"Attachment exceeds per-attachment limit ({MAX_ATTACHMENT_BYTES} bytes)",
        )
    return raw


def normalize_attachment_refs(items: Any) -> tuple[AttachmentRef, ...] | None:
    if items is None:
        return None
    if not isinstance(items, (list, tuple)):
        raise DeliveryError("invalid-request", "attachments must be a list")
    if not items:
        return None
    if len(items) > MAX_ATTACHMENTS_PER_MESSAGE:
        raise DeliveryError(
            "invalid-request",
            f"At most {MAX_ATTACHMENTS_PER_MESSAGE} attachments per message are allowed",
        )
    refs: list[AttachmentRef] = []
    total = 0
    for item in items:
        if isinstance(item, AttachmentRef):
            ref = item
        elif isinstance(item, dict) and "content_base64" in item:
            if set(item) - {"media_type", "content_base64", "filename"} or "media_type" not in item:
                raise DeliveryError(
                    "invalid-request",
                    "Attachment input takes media_type, content_base64 and optional filename",
                )
            raw = decode_attachment_bytes(item["content_base64"])
            ref = AttachmentRef(
                media_type(item["media_type"]),
                len(raw),
                sha256(raw).hexdigest(),
                attachment_filename(item.get("filename")),
            )
        elif isinstance(item, dict):
            if set(item) - {"media_type", "size_bytes", "sha256", "filename"} or not {
                "media_type",
                "size_bytes",
                "sha256",
            } <= set(item):
                raise DeliveryError(
                    "invalid-request",
                    "Attachment ref requires media_type, size_bytes and sha256",
                )
            ref = AttachmentRef(
                media_type(item["media_type"]),
                item["size_bytes"],
                item["sha256"],
                attachment_filename(item.get("filename")),
            )
        else:
            raise DeliveryError("invalid-request", "Attachment entry must be an object")
        total += ref.size_bytes
        if total > MAX_MESSAGE_ATTACHMENT_BYTES:
            raise DeliveryError(
                "invalid-request",
                f"Total attachment bytes exceed per-message limit ({MAX_MESSAGE_ATTACHMENT_BYTES})",
            )
        refs.append(ref)
    return tuple(refs)


def retention_cutoff(days: int | None, now: datetime) -> str | None:
    """Exclusive lower age boundary on the accepting clock, or no expiry."""
    if days is None:
        return None
    cutoff = now.astimezone(UTC) - timedelta(days=days)
    return cutoff.isoformat(timespec="microseconds").replace("+00:00", "Z")


def cutoff_timestamp(value: str) -> str:
    """Normalize a UTC date (YYYY-MM-DD) or offset-aware ISO-8601 timestamp to UTC."""
    if not isinstance(value, str):
        raise DeliveryError(
            "invalid-request",
            "Cutoff must be YYYY-MM-DD (UTC) or an ISO-8601 UTC/offset timestamp",
        )
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        try:
            parsed = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=UTC)
        except ValueError as exc:
            raise DeliveryError("invalid-request", "Invalid calendar date") from exc
    elif re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
        r"(?:\.[0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})",
        value,
    ):
        try:
            parsed = datetime.fromisoformat(value).astimezone(UTC)
        except (ValueError, OverflowError) as exc:
            raise DeliveryError("invalid-request", "Invalid calendar time") from exc
    else:
        raise DeliveryError(
            "invalid-request",
            "Cutoff must be YYYY-MM-DD (UTC) or an ISO-8601 UTC/offset timestamp",
        )
    return parsed.isoformat(timespec="microseconds").replace("+00:00", "Z")


def retention_days_value(value: Any) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 1 <= value <= MAX_RETENTION_DAYS:
        raise DeliveryError(
            "invalid-request",
            f"retain_days must be an integer 1..{MAX_RETENTION_DAYS} or null to disable",
        )
    return value


def retention_bytes_value(value: Any) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 1 <= value <= MAX_RETENTION_BYTES:
        raise DeliveryError(
            "invalid-request",
            f"max_bytes must be an integer 1..{MAX_RETENTION_BYTES} or null to disable",
        )
    return value


def compact_harness_evidence(result: dict[str, Any]) -> dict[str, Any]:
    """Deterministic compact Harness summary for durable delivery evidence and migration:
    keeps the bounded resume proof needed to reconcile a pre-input refusal while dropping
    volatile observations, raw native data, duplicate receipts and normal process metadata."""
    summary: dict[str, Any] = {
        key: result[key]
        for key in (
            "operation",
            "status",
            "dispatch",
            "cleanup",
            "reason",
            "partial",
            "truncated",
        )
        if result.get(key) is not None
    }
    data = result.get("data")
    if isinstance(data, dict) and isinstance(data.get("mechanical"), dict):
        mechanical = data["mechanical"]
        if len(canonical(mechanical).encode("utf-8")) <= 1024:
            summary["data"] = {"mechanical": mechanical}
        else:
            summary["data"] = {
                "mechanical": {"operation_completed": mechanical.get("operation_completed")}
            }
    reason = result.get("reason")
    expected_resume_outcome = None
    if reason in AGY_PREINPUT_RESUME_REASONS:
        expected_resume_outcome = "uncertain"
    elif reason == "agy-resume-cleanup-observed":
        expected_resume_outcome = "failed"
    if (
        expected_resume_outcome is not None
        and result.get("dispatch") == "not_started"
        and result.get("partial") is False
        and result.get("truncated") is False
        and result.get("evidence") == []
        and isinstance(data, dict)
        and isinstance(lifecycle := data.get("lifecycle"), dict)
        and isinstance(resume := lifecycle.get("resume"), dict)
        and resume.get("attempted") is True
        and resume.get("outcome") == expected_resume_outcome
        and isinstance(generation := resume.get("generation"), str)
        and re.fullmatch(r"[0-9a-f]{32}", generation)
    ):
        summary["evidence"] = []
        summary.setdefault("data", {})["lifecycle"] = {
            "resume": {
                "attempted": True,
                "outcome": expected_resume_outcome,
                "generation": generation,
            }
        }
    proc = result.get("consumer_process")
    if isinstance(proc, dict) and (
        proc.get("reason") is not None
        or proc.get("cleanup") not in {None, "ok"}
        or proc.get("returncode") not in {None, 0}
    ):
        summary["consumer_process"] = {
            key: proc[key]
            for key in ("returncode", "cleanup", "reason")
            if proc.get(key) is not None
        }
    return summary


def compact_observation(observation: dict[str, Any]) -> dict[str, Any]:
    """Compact one durable evidence observation in place (used by legacy upgrade migration)."""
    compacted = {k: v for k, v in observation.items() if k != "initial_result"}
    if isinstance(compacted.get("harness"), dict):
        compacted["harness"] = compact_harness_evidence(compacted["harness"])
    # Strip legacy top-level receipt fields that are volatile or redundant on native-executor rows.
    if compacted.get("source") == "native-executor":
        for drop in ("observed_at", "session_id", "kind"):
            compacted.pop(drop, None)
    return compacted


def matches_envelope(encoded: str, nexus_id: str, message_id: str) -> bool:
    """Both stores must independently bind the same canonical bytes to the same nexus."""
    try:
        value = json.loads(encoded)
        return (
            isinstance(value, dict)
            and value.get("nexus_id") == nexus_id
            and canonical(value) == encoded
            and sha256(encoded.encode()).hexdigest() == message_id
        )
    except (ValueError, DeliveryError):
        return False


def message_hash(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value):
        raise DeliveryError("invalid-envelope", "Expected a SHA-256 message identifier")
    return value


@dataclass(frozen=True)
class Thread:
    machine_id: str
    harness: str
    session_id: str

    def __post_init__(self) -> None:
        identifier(self.machine_id)
        if not isinstance(self.harness, str) or self.harness not in HARNESSES:
            raise DeliveryError("invalid-envelope", "Unsupported native harness")
        if not isinstance(self.session_id, str) or not self.session_id:
            raise DeliveryError("invalid-envelope", "A native session ID is required")
        canonical(self.as_dict())

    def as_dict(self) -> dict[str, str]:
        return {
            "machine_id": self.machine_id,
            "harness": self.harness,
            "session_id": self.session_id,
        }


@dataclass(frozen=True)
class Coordinator:
    endpoint_id: str

    def __post_init__(self) -> None:
        identifier(self.endpoint_id)

    def as_dict(self) -> dict[str, str]:
        return {"endpoint_id": self.endpoint_id}


@dataclass(frozen=True)
class _Room:
    room_id: str

    def __post_init__(self) -> None:
        identifier(self.room_id)

    def as_dict(self) -> dict[str, str]:
        return {"room_id": self.room_id}


@dataclass(frozen=True)
class _Nexus:
    nexus_id: str

    def __post_init__(self) -> None:
        identifier(self.nexus_id)

    def as_dict(self) -> dict[str, str]:
        return {"nexus_id": self.nexus_id}


Address = Thread | Coordinator


def address(value: Address | dict[str, Any]) -> Address:
    if isinstance(value, (Thread, Coordinator)):
        return value
    if isinstance(value, dict):
        if set(value) == {"machine_id", "harness", "session_id"}:
            return Thread(**value)
        if set(value) == {"endpoint_id"}:
            return Coordinator(**value)
    raise DeliveryError("invalid-envelope", "Expected an exact native address or coordinator ID")


def destination(value: Any) -> Address | _Room:
    if isinstance(value, _Room):
        return value
    if isinstance(value, dict) and set(value) == {"room_id"}:
        return _Room(value["room_id"])
    return address(value)


@dataclass(frozen=True)
class _Bounce:
    original: str
    failed_recipient: Address
    reason: str

    def __post_init__(self) -> None:
        message_hash(self.original)
        if not isinstance(self.failed_recipient, (Thread, Coordinator)):
            raise DeliveryError("invalid-envelope", "Bounce recipient must be an exact address")
        if not isinstance(self.reason, str) or not self.reason:
            raise DeliveryError("invalid-envelope", "A bounce requires its failure reason")

    def as_dict(self) -> dict[str, Any]:
        return {
            "original": self.original,
            "failed_recipient": self.failed_recipient.as_dict(),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class Envelope:
    nexus_id: str
    sender: Address | _Nexus
    to: Address | _Room
    body: str
    sent_at: str
    nonce: str
    topic: str | None = None
    reply_to: str | None = None
    bounce: _Bounce | None = None
    attachments: tuple[AttachmentRef, ...] | None = None

    def __post_init__(self) -> None:
        identifier(self.nexus_id)
        identifier(self.nonce, nonce=True)
        timestamp(self.sent_at)
        if not isinstance(self.sender, (Thread, Coordinator, _Nexus)):
            raise DeliveryError("invalid-envelope", "Invalid sender address")
        if not isinstance(self.to, (Thread, Coordinator, _Room)):
            raise DeliveryError("invalid-envelope", "Invalid destination address")
        if not isinstance(self.body, str):
            raise DeliveryError("invalid-envelope", "The message body must be text")
        if self.topic is not None and topic(self.topic) != self.topic:
            raise DeliveryError("invalid-name", "Topics in immutable envelopes must be normalized")
        if self.reply_to is not None:
            message_hash(self.reply_to)
        if self.bounce is not None and not isinstance(self.bounce, _Bounce):
            raise DeliveryError("invalid-envelope", "Invalid bounce metadata")
        if self.attachments is not None:
            if (
                not isinstance(self.attachments, tuple)
                or not self.attachments
                or len(self.attachments) > MAX_ATTACHMENTS_PER_MESSAGE
                or any(not isinstance(item, AttachmentRef) for item in self.attachments)
            ):
                raise DeliveryError("invalid-envelope", "Invalid envelope attachment references")
            if sum(item.size_bytes for item in self.attachments) > MAX_MESSAGE_ATTACHMENT_BYTES:
                raise DeliveryError(
                    "invalid-request",
                    "Total attachment bytes exceed per-message limit "
                    f"({MAX_MESSAGE_ATTACHMENT_BYTES})",
                )
        if isinstance(self.sender, _Nexus) and (
            self.sender.nexus_id != self.nexus_id or self.bounce is None
        ):
            raise DeliveryError(
                "invalid-envelope", "A nexus origin is reserved for transport bounces"
            )
        if self.bounce is not None and not isinstance(self.sender, _Nexus):
            raise DeliveryError(
                "invalid-envelope", "A transport bounce must identify its nexus origin"
            )
        canonical(self.as_dict())

    @classmethod
    def new(
        cls,
        nexus_id: str,
        sender: Address | _Nexus,
        to: Address | _Room,
        body: str,
        **optional: Any,
    ) -> Envelope:
        sent_at = optional.pop("sent_at", None)
        nonce = optional.pop("nonce", None)
        return cls(
            nexus_id,
            sender,
            to,
            body,
            utc_now() if sent_at is None else sent_at,
            str(uuid4()) if nonce is None else nonce,
            **optional,
        )

    def as_dict(self) -> dict[str, Any]:
        value = {
            "nexus_id": self.nexus_id,
            "sender": self.sender.as_dict(),
            "to": self.to.as_dict(),
            "body": self.body,
            "sent_at": self.sent_at,
            "nonce": self.nonce,
        }
        if self.topic is not None:
            value["topic"] = self.topic
        if self.reply_to is not None:
            value["reply_to"] = self.reply_to
        if self.bounce is not None:
            value["bounce"] = self.bounce.as_dict()
        if self.attachments is not None:
            value["attachments"] = [item.as_dict() for item in self.attachments]
        return value

    @property
    def canonical(self) -> str:
        return canonical(self.as_dict())

    @property
    def id(self) -> str:
        return sha256(self.canonical.encode("utf-8")).hexdigest()

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> Envelope:
        required = {"nexus_id", "sender", "to", "body", "sent_at", "nonce"}
        if (
            not isinstance(value, dict)
            or not required <= set(value)
            or set(value) - required - {"topic", "reply_to", "bounce", "attachments"}
        ):
            raise DeliveryError("invalid-envelope", "Envelope has unknown or missing fields")
        if any(
            value.get(key, True) is None for key in ("topic", "reply_to", "bounce", "attachments")
        ):
            raise DeliveryError(
                "invalid-envelope", "Absent optional envelope fields must be omitted"
            )
        sender = value["sender"]
        sender = (
            _Nexus(sender["nexus_id"])
            if isinstance(sender, dict) and set(sender) == {"nexus_id"}
            else address(sender)
        )
        bounce = value.get("bounce")
        if bounce is not None:
            if not isinstance(bounce, dict) or set(bounce) != {
                "original",
                "failed_recipient",
                "reason",
            }:
                raise DeliveryError("invalid-envelope", "Invalid bounce fields")
            bounce = _Bounce(
                bounce["original"], address(bounce["failed_recipient"]), bounce["reason"]
            )
        raw_attachments = value.get("attachments")
        attachments = None
        if raw_attachments is not None:
            if not isinstance(raw_attachments, list) or not raw_attachments:
                raise DeliveryError(
                    "invalid-envelope", "Envelope attachments must be a nonempty list"
                )
            attachments = tuple(AttachmentRef.from_dict(item) for item in raw_attachments)
        return cls(
            value["nexus_id"],
            sender,
            destination(value["to"]),
            value["body"],
            value["sent_at"],
            value["nonce"],
            value.get("topic"),
            value.get("reply_to"),
            bounce,
            attachments,
        )
