"""Immutable identities and the single canonical envelope encoding."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from typing import Any
from uuid import UUID, uuid4

HARNESSES = ("claude", "codex", "agy")
UPDATABLE_HARNESSES = ("claude", "codex")
COMPONENTS = ("cli", "daemon", "desktop")

REASONS = frozenset(
    {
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
        if not isinstance(self.harness, str) or self.harness not in {"codex", "claude", "agy"}:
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
            or set(value) - required - {"topic", "reply_to", "bounce"}
        ):
            raise DeliveryError("invalid-envelope", "Envelope has unknown or missing fields")
        if any(value.get(key, True) is None for key in ("topic", "reply_to", "bounce")):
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
        )
