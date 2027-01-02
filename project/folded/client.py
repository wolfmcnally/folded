"""Direct destination-nexus calls and retained exact-envelope client retries."""

from __future__ import annotations

import http.client
import json
import ssl
from typing import Any
from urllib.parse import urlsplit

from folded.machine import Machine, server_url
from folded.model import REASONS, DeliveryError, Envelope, MessageTooLarge, canonical
from folded.vendor import (
    ADOPTION_WAIT,
    CONTROL_DEFAULT_TIMEOUT,
    CONTROL_MAX_TIMEOUT,
    EVIDENCE_DEFAULT_TIMEOUT,
    EVIDENCE_MAX_TIMEOUT,
    RENAME_DEFAULT_TIMEOUT,
    RENAME_MAX_TIMEOUT,
    UPDATE_DEFAULT_TIMEOUT,
    UPDATE_DRY_DEFAULT_TIMEOUT,
    UPDATE_MAX_TIMEOUT,
    control_deadline,
    evidence_deadline,
    rename_deadline,
    update_deadline,
)

# The ordinary node RPC timeout that a Codex registration's management probe may use.
PROBE_RPC_TIMEOUT = 30
# A registered worker start on the nexus host: up to NAME_DRAWS naming RPCs, one launch reply,
# then the creation route's management probe. The caller's wait covers all of them, so a
# permitted orchestration never outlasts it.
NAME_DRAWS = 5
WORKER_NAME_RPC_TIMEOUT = 20.0
LAUNCH_REPLY_TIMEOUT = 40.0
WORKER_START_TIMEOUT = (
    NAME_DRAWS * WORKER_NAME_RPC_TIMEOUT
    + LAUNCH_REPLY_TIMEOUT
    + PROBE_RPC_TIMEOUT
    + ADOPTION_WAIT
    + 30
)

MAX_RESPONSE_BYTES = 16 * 1024 * 1024

# Operations whose first use of an unregistered exact address adopts it before running.
ADOPTING_OPERATIONS = frozenset({"prepare", "session.trace", "session.snapshot", "session.cancel"})

# Read-only evidence operations answered by one machine's Harness through the nexus host.
EVIDENCE_HOST_OPERATIONS = frozenset(
    {
        "session.activity",
        "session.quiescence",
        "machine.inventory",
        "maintenance.release_check",
        "maintenance.plan",
    }
)


def bounded_timeout(requested: Any, default: float, maximum: float) -> float:
    """Clamp a caller-supplied timeout into 0.1..maximum; invalid types take the safe upper cap."""
    value = default if requested is None else requested
    if type(value) not in {int, float}:
        value = maximum
    return min(max(float(value), 0.1), maximum)


def update_reply_lost(machine_id: str | None, nexus_id: str | None, harness: str | None) -> dict:
    """A real update whose reply was lost after it may have reached the destination."""
    return {
        "operation": "update",
        "machine_id": machine_id,
        "nexus_id": nexus_id,
        "harness": harness,
        "status": "uncertain",
        "dispatch": "possible",
        "cleanup": "unknown",
        "reason": "update-reply-lost",
        "data": {},
        "partial": True,
        "truncated": False,
        "evidence": [],
        "observed_at": None,
        "consumer_process": None,
    }


def control_reply_lost(
    operation: str | None,
    reason: str,
    *,
    possible: bool,
    address: dict | None = None,
    nexus_id: str | None = None,
) -> dict:
    """Lost-reply control or cancel projection shared by client and host hops."""
    body: dict[str, Any] = {
        "status": "uncertain" if possible else "unavailable",
        "dispatch": "possible" if possible else "not_started",
        "cleanup": "unknown" if possible else "not_needed",
        "reason": reason,
        "data": {},
        "partial": True,
        "truncated": False,
        "evidence": [],
        "operation": operation,
    }
    if address is not None:
        body["address"] = address
    if nexus_id is not None:
        body["nexus_id"] = nexus_id
    return body


class RpcUnavailable(DeliveryError):
    """A transport observation, distinguishing a failed connect from a possible call."""

    def __init__(self, detail: str, *, may_have_sent: bool) -> None:
        super().__init__("unavailable", detail)
        self.may_have_sent = may_have_sent


def rpc(
    url: str,
    operation: str,
    arguments: dict[str, Any] | None = None,
    nexus_id: str | None = None,
    *,
    timeout: float = 30,
) -> Any:
    origin = server_url(url)
    parsed = urlsplit(origin)
    if parsed.scheme == "https":
        connection = http.client.HTTPSConnection(
            parsed.hostname,
            parsed.port or 443,
            timeout=timeout,
            context=ssl.create_default_context(),
        )
    else:
        connection = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
    payload = canonical(
        {"operation": operation, "arguments": arguments or {}, "nexus_id": nexus_id}
    ).encode("utf-8")
    try:
        try:
            connection.connect()
        except (OSError, http.client.HTTPException) as exc:
            raise RpcUnavailable(
                "Could not connect to the selected machine service", may_have_sent=False
            ) from exc
        try:
            connection.request(
                "POST", "/rpc", body=payload, headers={"Content-Type": "application/json"}
            )
            response = connection.getresponse()
            raw = response.read(MAX_RESPONSE_BYTES + 1)
        except (OSError, http.client.HTTPException) as exc:
            raise RpcUnavailable(
                "The service response was lost; the call may have arrived", may_have_sent=True
            ) from exc
        if len(raw) > MAX_RESPONSE_BYTES:
            raise RpcUnavailable("Service response exceeded the supported size", may_have_sent=True)
        try:
            value = json.loads(raw)
        except (UnicodeError, ValueError) as exc:
            raise RpcUnavailable(
                "The service returned an unreadable response", may_have_sent=True
            ) from exc
        if isinstance(value, dict) and set(value) == {"error"}:
            error = value["error"]
            if isinstance(error, dict) and error.get("reason") == "message-too-large":
                correction = error.get("correction")
                if isinstance(correction, dict):
                    actual, allowed = (
                        correction.get("actual_bytes"),
                        correction.get("allowed_bytes"),
                    )
                    if type(actual) is int and type(allowed) is int and actual > allowed >= 0:
                        refusal = MessageTooLarge(actual, allowed)
                        if (
                            correction == refusal.correction
                            and isinstance(error.get("detail"), str)
                            and set(error) == {"reason", "detail", "correction"}
                        ):
                            raise refusal
                raise RpcUnavailable("Malformed size correction", may_have_sent=True)
            if (
                isinstance(error, dict)
                and set(error) == {"reason", "detail"}
                and isinstance(error["reason"], str)
                and error["reason"] in REASONS
                and isinstance(error["detail"], str)
            ):
                raise DeliveryError(error["reason"], error["detail"])
            raise RpcUnavailable("Malformed service refusal", may_have_sent=True)
        if response.status != 200 or not isinstance(value, dict) or set(value) != {"result"}:
            raise RpcUnavailable("Unexpected service response", may_have_sent=True)
        return value["result"]
    finally:
        connection.close()


class Client:
    """A surface's local registry selects the destination host, never another nexus."""

    def __init__(self, machine: Machine) -> None:
        self.machine = machine

    def call(
        self, operation: str, arguments: dict[str, Any] | None = None, nexus_id: str | None = None
    ) -> Any:
        if operation in {
            "worker.start",
            "worker.list",
            "session.discover",
            "machine.storage",
            "machine.retention",
            "operator.guide",
        }:
            arguments = dict(arguments or {})
            arguments["machine_id"] = arguments.get("machine_id") or self.machine.machine_id
        url = self.machine.nexus(nexus_id)["url"] if nexus_id else self.machine.info()["server_url"]
        if operation == "session.control":
            return self._control(url, arguments or {}, nexus_id)
        if operation == "session.cancel":
            return self._cancel(url, arguments or {}, nexus_id)
        if operation == "session.discover" and (arguments or {}).get("timeout_seconds") is not None:
            budget = bounded_timeout((arguments or {}).get("timeout_seconds"), 10.0, 25.0)
            return rpc(url, operation, arguments, nexus_id, timeout=budget + 10)
        if operation in EVIDENCE_HOST_OPERATIONS:
            return self._evidence(url, operation, arguments or {}, nexus_id)
        if operation == "maintenance.update":
            return self._update(url, arguments or {}, nexus_id)
        if operation == "session.name_sync":
            return self._name_sync(url, arguments or {}, nexus_id)
        if operation in {"register", "rename"}:
            # The host commits the handle, then synchronizes the native name once; a Codex
            # registration first probes its endpoint over an ordinary node RPC.
            naming = rename_deadline(RENAME_DEFAULT_TIMEOUT) + 5
            # A cold Codex registration also reads the default endpoint, as an adoption does.
            probe = PROBE_RPC_TIMEOUT + ADOPTION_WAIT if operation == "register" else 0
            return rpc(url, operation, arguments, nexus_id, timeout=probe + naming + 10)
        if operation in ADOPTING_OPERATIONS:
            return rpc(url, operation, arguments, nexus_id, timeout=30 + ADOPTION_WAIT)
        if operation == "worker.start":
            return rpc(url, operation, arguments, nexus_id, timeout=WORKER_START_TIMEOUT)
        return rpc(url, operation, arguments, nexus_id)

    def _evidence(
        self, url: str, operation: str, arguments: dict[str, Any], nexus_id: str | None
    ) -> Any:
        """Default the machine to the caller's own, as discovery does, unless the scope names
        participants (their registration names the machine) or targets one participant."""
        arguments = dict(arguments)
        if operation != "session.activity" and "participants" not in arguments:
            arguments["machine_id"] = arguments.get("machine_id") or self.machine.machine_id
        budget = bounded_timeout(
            arguments.get("timeout_seconds"), EVIDENCE_DEFAULT_TIMEOUT, EVIDENCE_MAX_TIMEOUT
        )
        # Activity is the one evidence target an unregistered exact address may adopt first.
        adoption = ADOPTION_WAIT if operation == "session.activity" else 0
        return rpc(
            url,
            operation,
            arguments,
            nexus_id,
            timeout=evidence_deadline(budget) + adoption + 10,
        )

    @staticmethod
    def _update(url: str, arguments: dict[str, Any], nexus_id: str | None) -> Any:
        """Outlast the whole update deadline; a real update's lost reply stays uncertain."""
        dry_run = arguments.get("dry_run")
        default = UPDATE_DRY_DEFAULT_TIMEOUT if dry_run is not False else UPDATE_DEFAULT_TIMEOUT
        budget = bounded_timeout(arguments.get("timeout_seconds"), default, UPDATE_MAX_TIMEOUT)
        try:
            return rpc(
                url, "maintenance.update", arguments, nexus_id, timeout=update_deadline(budget) + 30
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent or dry_run is not False:
                raise
            # The updater may have run on the target machine; never repeat it.
            return update_reply_lost(
                arguments.get("machine_id"), nexus_id, arguments.get("harness")
            )

    @staticmethod
    def _name_sync(url: str, arguments: dict[str, Any], nexus_id: str | None) -> Any:
        """Outlast the destination's naming deadline; a lost reply stays uncertain."""
        budget = bounded_timeout(
            arguments.get("timeout_seconds"), RENAME_DEFAULT_TIMEOUT, RENAME_MAX_TIMEOUT
        )
        try:
            return rpc(
                url, "session.name_sync", arguments, nexus_id, timeout=rename_deadline(budget) + 10
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent:
                raise
            # The participant's address and handle are not known here; never repeat the rename.
            return {
                "native_name": {
                    "outcome": "uncertain",
                    "requested_name": None,
                    "post_check": "unknown",
                    "result": {
                        "status": "uncertain",
                        "dispatch": "possible",
                        "cleanup": "unknown",
                        "reason": "rename-reply-lost",
                        "data": {},
                        "partial": True,
                        "truncated": False,
                        "evidence": [],
                    },
                }
            }

    @staticmethod
    def _control(url: str, arguments: dict[str, Any], nexus_id: str | None) -> Any:
        """Outlast the nexus host's own control deadline; a lost reply stays uncertain."""
        name = arguments.get("operation")
        budget = bounded_timeout(
            arguments.get("timeout_seconds"),
            CONTROL_DEFAULT_TIMEOUT.get(name, 10.0),
            CONTROL_MAX_TIMEOUT.get(name, 25.0),
        )
        try:
            return rpc(
                url,
                "session.control",
                arguments,
                nexus_id,
                timeout=control_deadline(budget) + ADOPTION_WAIT + 10,
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent:
                raise
            # The client does not resolve the target's vendor, so it cannot rule out an
            # applied control; never repeat it.
            return control_reply_lost(name, "control-reply-lost", possible=True)

    @staticmethod
    def _cancel(url: str, arguments: dict[str, Any], nexus_id: str | None) -> Any:
        """Outlast the host's cancel deadline (plus adoption); a lost reply stays uncertain."""
        budget = bounded_timeout(arguments.get("timeout_seconds"), 10.0, 25.0)
        try:
            return rpc(
                url,
                "session.cancel",
                arguments,
                nexus_id,
                timeout=control_deadline(budget) + ADOPTION_WAIT + 10,
            )
        except RpcUnavailable as exc:
            if not exc.may_have_sent:
                raise
            return control_reply_lost("cancel", "cancel-reply-lost", possible=True)

    def prepare(
        self, nexus_id: str, sender: dict | str, destination: dict | str, body: str, **options: Any
    ) -> Envelope:
        value = self.call(
            "prepare", {"sender": sender, "to": destination, "body": body, **options}, nexus_id
        )
        return Envelope.from_dict(value)

    def reply(self, nexus_id: str, original_id: str, sender: dict | str, body: str) -> Envelope:
        return Envelope.from_dict(
            self.call(
                "reply", {"original_id": original_id, "sender": sender, "body": body}, nexus_id
            )
        )

    def submit(self, envelope: Envelope | dict, attachments: list[Any] | None = None) -> dict:
        if isinstance(envelope, dict):
            envelope = Envelope.from_dict(envelope)
        self.machine.nexus(envelope.nexus_id)
        self.machine.save_envelope(envelope.id, envelope.nexus_id, envelope.as_dict())
        payload: dict[str, Any] = {"envelope": envelope.as_dict(), "message_id": envelope.id}
        if attachments is not None:
            payload["attachments"] = attachments
        for _ in range(2):
            try:
                accepted = self.call("accept", payload, envelope.nexus_id)
                self.machine.mark_outbox_accepted(envelope.id, accepted["accepted_at"])
                return accepted
            except RpcUnavailable:
                continue
        raise DeliveryError(
            "unavailable",
            f"Acceptance response unavailable for {envelope.id}; "
            "retry this retained hash instead of preparing another send",
        )

    def retry(self, message_id: str) -> dict:
        return self.submit(self.machine.envelope(message_id))
