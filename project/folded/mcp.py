"""FoldedSpace tools on the standard MCP SDK; every message selects its nexus."""

from __future__ import annotations

import asyncio
from typing import Annotated, Any, Literal

import pydantic_core
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError, UnexpectedToolError
from mcp.types import CallToolResult, TextContent, ToolAnnotations
from pydantic import StrictBool, StrictInt, ValidationError

from folded import contracts
from folded.client import Client, RpcUnavailable
from folded.event_protocol import CoordinatorEvents, event_capability
from folded.model import DeliveryError, Envelope, MessageTooLarge, canonical

# One home for the meaning of each served input parameter (audit A2 in
# briefs/mcp-tool-discovery-practices.md). Tool-specific entries win.
PARAMETER_DESCRIPTIONS: dict[str, str] = {
    "nexus_id": (
        "The NexusID to act in; every messaging and session operation names one explicitly."
    ),
    "participant": (
        "A native session: its handle or exact address {machine_id, harness, session_id}. An "
        "existing session that is not yet a participant is adopted on first use; coordinators"
        " are refused."
    ),
    "to": (
        "Destination: a handle, an exact address ({machine_id, harness, session_id} or "
        "{endpoint_id}), or a room selector ({room} or {room_id}). An existing session that "
        "is not yet a participant is adopted on first use."
    ),
    "sender": (
        "Your own sending endpoint, already a participant: your handle or your exact address "
        "({machine_id, harness, session_id} or {endpoint_id})."
    ),
    "handle": (
        "A participant handle: 1-63 ASCII letters, digits or hyphens starting with a letter "
        "or digit, normalized to lowercase, unique in this nexus."
    ),
    "endpoint_id": (
        "Pass the retained endpoint_id to reconnect as that coordinator; omit it to create a "
        "new coordinator, which needs an unused handle."
    ),
    "room": "A room selector: {room: name} or {room_id: id}.",
    "message_id": "The message ID returned when the envelope was prepared or accepted.",
    "envelope": (
        "The exact envelope object returned by prepare_message or prepare_reply, unmodified; "
        "resubmit the same object on retries."
    ),
    "original_id": "The message ID being replied to.",
    "body": "Natural-language message text.",
    "reply_to": "Optional message ID this message answers.",
    "limit": "Maximum number of items to return.",
    "max_bytes": (
        "Byte bound on the returned evidence; the tool description says exactly what it bounds."
    ),
    "timeout_seconds": (
        "Time budget for the native operation in seconds; each tool documents its own bound."
    ),
    "machine_id": "The MachineID to act on; defaults to this machine.",
    "harness": (
        "Native provider: claude, codex, agy or grok. Omitted on inventory, release and "
        "maintenance tools means claude and codex only; pass agy or grok explicitly."
    ),
    "allow_interactive": (
        "Claude only; omit it for Codex. Opts in to Harness typing into a temporary Claude "
        "frontend where a control needs it; never set for you."
    ),
    "descending": "Sort descending.",
    "participants": "1-50 handles or exact native addresses, all on one machine.",
    "registered": "When true, use every registered native participant on the machine (at most 50).",
    "components": "Limit the result to these provider components.",
    "cursor": "The next_cursor from a previous page, with otherwise identical parameters.",
    "state": "Native state filter, passed to Harness unchanged.",
    "since": "Lower time bound (ISO-8601), passed to Harness unchanged.",
    "until": "Upper time bound (ISO-8601), passed to Harness unchanged.",
    "all": "Set true to list every session when no query, state, since or until is given.",
    "allow_attach": (
        "Codex only: permit a temporary no-input viewer to capture the terminal; defaults off."
    ),
    "rows": "Terminal rows.",
    "cols": "Terminal columns.",
    "compaction": (
        "The compaction identifiers a session_compact result returned: Codex turn_id and "
        "item_id, or Claude/agy/grok boundary_id."
    ),
    "action": "subscribe or unsubscribe.",
    "prefix": "Match topic as a slash-segment prefix.",
    "after": "Return only messages after this message ID.",
    "url": "The nexus host's verified HTTPS URL.",
    "cwd": "Absolute working directory on the target machine for the new session.",
    "prompt": "First input to the new session; the default asks it to wait for messages.",
    "sandbox": (
        "Codex only: read-only blocks every file write (including temp dirs) and all network "
        "for commands it runs; omit to inherit the app server default, which may be full access."
    ),
    "approval_policy": "Codex only: untrusted, on-request or never.",
}
TOOL_PARAMETER_DESCRIPTIONS: dict[tuple[str, str], str] = {
    ("provider_update", "machine_id"): "The exact MachineID whose provider CLI to update.",
    ("provider_update", "harness"): "The one provider to update: claude, codex, agy or grok.",
    ("provider_update", "dry_run"): (
        "Required. true reads local help, version and metadata only and changes nothing; "
        "false runs the native CLI updater once."
    ),
    ("provider_update", "components"): (
        'Omit or ["cli"]; daemon and desktop refuse with component-unqualified.'
    ),
    ("provider_update", "expected_executable"): (
        "Required for a real update: the absolute route argv[0] a dry run reported. A "
        "mismatch refuses before the updater runs."
    ),
    ("provider_update", "timeout_seconds"): (
        "Dry run 0.1..25 (default 25); real update 0.1..600 (default 600)."
    ),
    ("inbox", "address"): "Your own coordinator address, {endpoint_id}, whose inbox to read.",
    ("acknowledge", "address"): (
        "Your own coordinator address, {endpoint_id}, that retrieved the message."
    ),
    ("membership", "address"): "The participant to subscribe or unsubscribe: an exact address.",
    ("guide", "nexus_id"): (
        "NexusID whose machine routing to use; required when machine_id names another "
        "machine, for either topic."
    ),
    ("workers", "nexus_id"): "Optional NexusID whose machine routing to use for machine_id.",
    ("start_worker", "nexus_id"): (
        "NexusID whose machine routing to use for machine_id. With it the new worker is "
        "registered under its unique name by default (register false skips that); naming "
        "needs the worker machine's Harness profile to qualify worker_name."
    ),
    ("stop_worker", "nexus_id"): "Optional NexusID whose machine routing to use.",
    ("join_nexus", "nexus_id"): "The remote nexus to join.",
    ("create_nexus", "name"): "Display name for the new nexus.",
    ("start_worker", "name"): (
        "Exact unique name for the new worker's native title and nexus handle; it must already "
        "be a valid handle. Refused before anything runs if the nexus has it."
    ),
    ("start_worker", "project"): (
        "Name prefix in place of the working directory's name; two random words follow."
    ),
    ("start_worker", "register"): (
        "Register the new worker in the nexus under its name; defaults to true with a "
        "nexus_id. false names the native title only, with no reservation or handle."
    ),
    ("rename_nexus", "name"): "New display name; the NexusID does not change.",
    ("create_room", "name"): "Room name, unique in this nexus.",
    ("guide", "topic"): "folded for these tools, or harness for the pinned Harness API guide.",
    ("history", "topic"): "Only messages with this topic.",
    ("history", "to"): (
        "Whose received history to read: a handle, an exact address or a room selector."
    ),
    ("message_limits", "to"): "Destination handle, exact address, or room selector. No adoption.",
    ("message_limits", "topic"): "Optional topic to include when calculating the byte budget.",
    (
        "message_limits",
        "attachments",
    ): "The attachment metadata or inputs planned for prepare_message.",
    ("prepare_message", "topic"): "Optional slash-separated conversation topic.",
    ("session_list", "query"): (
        "Case-folded literal substring over handle, session ID and working directory."
    ),
    ("discover_sessions", "query"): "Literal case-folded substring over session ID, name and cwd.",
    ("session_list", "sort"): "Sort field.",
    ("discover_sessions", "sort"): "Sort field.",
    ("register_thread", "route"): (
        "Observed native route: {cwd}, plus app_server_endpoint for Codex."
    ),
    ("start_worker", "route"): (
        "Codex only: {app_server_endpoint}; pass {} for Claude, agy or grok."
    ),
    ("register_thread", "address"): (
        "The exact native address {machine_id, harness, session_id} to register."
    ),
    ("mark_unmanaged", "address"): (
        "The exact Codex address {machine_id, harness, session_id} known not to be app-"
        "server-managed."
    ),
    ("rename_participant", "address"): "The participant's exact address.",
    ("stop_worker", "address"): "The exact address of a Folded-created worker.",
    ("session_settings_update", "model"): "New model, or omit to keep it.",
    ("session_settings_update", "effort"): "New effort, or omit to keep it.",
    ("session_settings_update", "execution_mode"): (
        'agy only: "auto" to set session-local Auto mode with native readback; omit to keep '
        "it unchanged. Refused for other providers and values."
    ),
    ("start_worker", "model"): "Explicit model; no provider default is used.",
    ("start_worker", "effort"): "Explicit effort; no provider default is used.",
    ("start_worker", "harness"): (
        "Native provider for the new session: claude, codex, agy or grok (Harness-owned agy/grok "
        "worker; needs provider trust_apply on that machine)."
    ),
    ("session_name_sync", "participant"): (
        "An existing participant's handle or exact address; adoption does not apply here."
    ),
    ("discover_sessions", "max_bytes"): (
        "Bound on the Harness page before Folded adds its registration annotations."
    ),
    ("session_trace", "max_bytes"): (
        "UTF-8 byte cap for the trace response (1024..262144, default 32768). Pass up to 262144 "
        "with a smaller limit to read a long turn without middle truncation; for deliverables "
        "over ~32 KiB, have the worker send a Folded attachment (up to 2 MiB, read via "
        "get_attachment)."
    ),
    ("guide", "machine_id"): (
        "Machine whose guide to read; omitted means the machine serving this call."
    ),
    ("operator_guide", "nexus_id"): (
        "NexusID to read nexus-wide operator guidance from and to route to a remote machine_id."
    ),
    ("operator_guide", "machine_id"): (
        "Target device MachineID whose constitutional files (and optional project cwd) to read; "
        "omitted means the machine serving this call."
    ),
    ("operator_guide", "cwd"): (
        "Optional absolute project directory on the target machine; reads only allowlisted "
        "constitutional files (e.g. AGENTS.md, CLAUDE.md) inside operator-configured project_roots."
    ),
    ("operator_guide", "scope"): (
        "Which guidance scopes to return: all (default: machine + nexus + project when cwd given), "
        "machine, nexus, or project (requires cwd)."
    ),
    ("operator_guide", "max_bytes"): (
        "UTF-8 byte cap per scope (1024..131072, default 65536); oversized text truncates cleanly."
    ),
    ("delete_messages", "before"): (
        "Optional UTC date (YYYY-MM-DD, interpreted as UTC midnight) or ISO-8601 timestamp with "
        "offset; permanently deletes messages accepted strictly before this cutoff."
    ),
    ("delete_messages", "max_bytes"): (
        "Optional positive integer byte limit on nexus on-disk occupancy; applied after any "
        "before cutoff by deleting oldest settled messages until at or below this limit."
    ),
    ("message_retention", "retain_days"): (
        "Set maximum age from nexus acceptance (1..36500 days). Expired mail stops being "
        "offered immediately and is reclaimed on daily sweeps. Omit to leave unchanged."
    ),
    ("message_retention", "max_bytes"): (
        "Set rolling on-disk byte limit (1..1024^5); enforced after any age limit by deleting "
        "oldest settled messages until at or below this limit. Omit to leave unchanged."
    ),
    ("message_retention", "clear_retain_days"): (
        "Set true to remove only the rolling age limit while leaving max_bytes unchanged."
    ),
    ("message_retention", "clear_max_bytes"): (
        "Set true to remove only the rolling disk-space limit while leaving retain_days unchanged."
    ),
    ("message_retention", "disable"): (
        "Set true to disable both rolling age and disk-space limits. Cannot combine with other "
        "retention parameters."
    ),
    ("prepare_message", "attachments"): (
        "Optional list (up to 10, 2 MiB each, 8 MiB total) of attachment objects: either "
        "{media_type, content_base64, filename?} or precomputed {media_type, size_bytes, sha256, "
        "filename?}. Only digest metadata enters the immutable envelope."
    ),
    ("submit_message", "attachments"): (
        "Required when the prepared envelope declares attachments: matching ordered list of "
        "base64 strings or {content_base64} objects whose exact bytes match the envelope digests."
    ),
    ("list_attachments", "requester"): (
        "Your participant handle or exact address; must be the sender, a message recipient, or "
        "(for room posts) a current room subscriber."
    ),
    (
        "get_attachment",
        "index",
    ): "Zero-based attachment position from the envelope or list_attachments.",
    ("get_attachment", "requester"): (
        "Your participant handle or exact address; must be the sender, a message recipient, or "
        "(for room posts) a current room subscriber."
    ),
    ("reconcile_outbox", "apply_digest"): (
        "Omit to preview. Supply the preview_digest to record exactly those acceptances, "
        "making their local copies eligible for ordinary retention."
    ),
    ("machine_storage", "nexus_id"): (
        "Optional NexusID whose machine routing to use when querying a remote machine_id."
    ),
    ("machine_retention", "nexus_id"): (
        "Optional NexusID whose machine routing to use when configuring a remote machine_id."
    ),
    ("machine_retention", "retain_days"): (
        "Set rolling age limit in days (1..36500, default 30) for disposable terminal attempts "
        "and already-accepted outbox entries. Never expires machine identity, workers or "
        "unresolved work."
    ),
    ("machine_retention", "max_bytes"): (
        "Set rolling on-disk byte limit for machine.sqlite (1..1024^5). Enforced on disposable "
        "records only; new admission refuses if protected/unresolved work fills the budget."
    ),
    ("machine_retention", "clear_retain_days"): (
        "Set true to disable only the machine-local rolling age limit."
    ),
    ("machine_retention", "clear_max_bytes"): (
        "Set true to disable only the machine-local rolling byte limit."
    ),
    ("machine_retention", "disable"): (
        "Set true to disable both machine-local rolling age and byte limits."
    ),
    ("machine_retention", "purge_now"): (
        "Set true to run an immediate cleanup pass of disposable machine.sqlite records now."
    ),
}


def _present(**fields: Any) -> dict[str, Any]:
    return {key: value for key, value in fields.items() if value is not None}


def describe_parameters(server: MCPServer) -> None:
    """Describe every served input parameter that lacks a description; validation is
    unaffected because it uses the function metadata, not the served schema."""
    for tool in server._tool_manager.list_tools():
        for name, schema in tool.parameters.get("properties", {}).items():
            text = TOOL_PARAMETER_DESCRIPTIONS.get((tool.name, name)) or PARAMETER_DESCRIPTIONS.get(
                name
            )
            if text and not schema.get("description"):
                schema["description"] = text


def success(value: dict[str, Any]) -> CallToolResult:
    text = pydantic_core.to_json(value, fallback=str, indent=2).decode()
    return CallToolResult(content=[TextContent(type="text", text=text)], structured_content=value)


def refusal(
    reason: str, detail: str, may_have_sent: bool | None = None, correction: dict | None = None
) -> CallToolResult:
    value: dict[str, Any] = {"reason": reason, "detail": detail}
    if correction is not None:
        value["correction"] = correction
    if may_have_sent is not None:
        value["may_have_sent"] = may_have_sent
    return CallToolResult(
        content=[TextContent(type="text", text=canonical(value))],
        structured_content=value,
        is_error=True,
    )


def refused(exc: DeliveryError) -> CallToolResult:
    sent = exc.may_have_sent if isinstance(exc, RpcUnavailable) else None
    return refusal(
        exc.reason, exc.detail, sent, exc.correction if isinstance(exc, MessageTooLarge) else None
    )


class FoldedSpace(MCPServer):
    """Every call to a published tool returns structured content, including failures the SDK
    raises around the tool body; an unpublished name stays a protocol-level error."""

    async def call_tool(self, name, arguments, context=None):  # type: ignore[override]
        try:
            return await super().call_tool(name, arguments, context)
        except UnexpectedToolError:
            if self._tool_manager.get_tool(name) is None:
                raise
            return refusal(
                "internal-error",
                "Folded could not return a conforming result; the operation may have run, "
                "so inspect its effect before repeating",
            )
        except ToolError as exc:
            if self._tool_manager.get_tool(name) is None or not isinstance(
                exc.__cause__, ValidationError
            ):
                raise
            return refusal("invalid-request", str(exc) + "; nothing was run")


def create_mcp(client: Client) -> MCPServer:
    server = FoldedSpace(
        "folded-space",
        title="FoldedSpace",
        version="0.5.3",
        extensions=[CoordinatorEvents(client)],
        middleware=[event_capability],
        instructions=(
            "Use these FoldedSpace tools for all Folded access; never reach Folded with curl or "
            "other raw HTTP, RPC or CLI requests — with one sanctioned fallback: if you are "
            "acting as a local coordinator whose endpoint_id has no active MCP Events wake "
            "subscription in events_status and your harness wakes reactively on background "
            "command completion (such as interactive Antigravity), you may run one local "
            "background `folded wait --nexus <NEXUS_ID> --endpoint <ENDPOINT_ID>` command "
            "instead of polling on a timer (defaults to unbounded `--timeout 0`, intended for "
            "staying on-call when not expecting another message any time soon and cancellable "
            "at any time; pass a positive `--timeout N` when expecting a timely reply), then "
            "read and acknowledge arriving mail through MCP inbox and acknowledge, re-arming "
            "if staying on-call. "
            "Select the destination NexusID for every messaging operation. Prepare one envelope, "
            "retain its exact bytes, and submit that same envelope on retries. A deliberate second "
            "send needs a new preparation. Delivered means target delivery, never completed work. "
            "Keep your coordinator endpoint_id per nexus and use that endpoint's inbox; reading "
            "does not acknowledge. When joining a nexus as a new bot or coordinator without a "
            "retained endpoint_id, call create_coordinator once with a distinct handle and retain "
            "the returned endpoint_id so peers can address you individually; check events_status "
            "for active push wake, and if you are a cloud bot without MCP Events push, use a "
            "scheduled inbox routine (no secrets) or ask the operator to bind a durable local "
            "webhook directly in their terminal (`folded webhook add --auth bearer "
            "--secret-prompt`; never ask the operator to paste webhook URLs or keys into chat) "
            "rather than calling events/subscribe. Rooms use explicit room or room_id selectors. "
            "Any native session that exists can be addressed by its exact address "
            "{machine_id, harness, session_id} with no registration step: its first use as a "
            "message destination, trace, snapshot, control or activity target records it in the "
            "nexus under the handle <harness>-<session_id> once its own machine confirms it "
            "exists, without changing its native name. "
            "A session that exists is deliverable even when finished or stopped: "
            "operations that need an active session revive it through Harness when necessary, "
            "while trace, history and discovery never revive and a snapshot needs a running "
            "session. A pending or refused delivery describes that attempt, never proof that "
            "the session cannot be revived. "
            "Call message_limits before drafting long messages. On message-too-large, shorten "
            "the text or attach the full content before preparing again. "
            "To deliver work: find the session (discover_sessions for native sessions on a "
            "machine, participants for handles), address it exactly, prepare_message once, "
            "submit_message the retained envelope (resubmit that same envelope on retry), then "
            "read delivery_status; pending or uncertain means wait or reconcile, never prepare "
            "a new message. Send screenshots, images and other files as actual Folded attachments "
            "(prepare_message and submit_message attachments, retrieved via list_attachments and "
            "get_attachment), never bare local filesystem paths; never assume a receiver can read "
            "the sender's filesystem, even when machines appear shared, and report the limitation "
            "if attachment transfer is unavailable. To diagnose a session: session_trace first, "
            "session_snapshot only while it is running. Call operator_guide (with nexus_id, "
            "target machine_id, and optional project cwd) to read each device's and project's "
            "explicitly published constitutional files and operator preferences before starting "
            "or steering workers. Call guide for the full procedures, "
            "refusal meanings and limits; tool text cached by a long-lived client can predate the "
            "running release, and guide always returns the current text. Actors are trusted."
        ),
    )
    read = ToolAnnotations(
        readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
    )
    write = ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
    )
    idem = ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False
    )
    stop = ToolAnnotations(
        readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=True
    )
    launch = ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=True
    )

    prepare = ToolAnnotations(
        readOnlyHint=True, destructiveHint=False, idempotentHint=False, openWorldHint=False
    )
    remote = ToolAnnotations(
        readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=True
    )
    cancel = ToolAnnotations(
        readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False
    )
    # Changes the installed provider CLI on the target machine; never repeated by Folded.
    update = ToolAnnotations(
        readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True
    )
    # Read-only, but each call may make a fresh public network request from the target machine.
    egress = ToolAnnotations(
        readOnlyHint=True, destructiveHint=False, idempotentHint=False, openWorldHint=True
    )

    async def invoke(
        operation: str, arguments: dict | None = None, nexus_id: str | None = None
    ) -> CallToolResult:
        try:
            return success(await asyncio.to_thread(client.call, operation, arguments, nexus_id))
        except DeliveryError as exc:
            return refused(exc)

    @server.tool(annotations=read)
    async def nexuses() -> Annotated[CallToolResult, contracts.NexusesResult]:
        """List hosted and joined destination nexuses without disconnecting any other nexus."""
        return await invoke("nexus.list")

    @server.tool(annotations=write)
    async def create_nexus(name: str) -> Annotated[CallToolResult, contracts.NexusResult]:
        """Create an empty new nexus on this machine; no existing data is migrated."""
        return await invoke("nexus.create", {"name": name})

    @server.tool(annotations=remote)
    async def join_nexus(
        nexus_id: str, url: str
    ) -> Annotated[CallToolResult, contracts.NexusResult]:
        """Join an explicit remote nexus as this machine's satellite using verified HTTPS."""
        return await invoke("nexus.join", {"nexus_id": nexus_id, "url": url})

    @server.tool(annotations=idem)
    async def rename_nexus(
        nexus_id: str, name: str
    ) -> Annotated[CallToolResult, contracts.NexusLabelResult]:
        """Change a nexus label without changing its stable NexusID."""
        return await invoke("nexus.rename", {"name": name}, nexus_id)

    @server.tool(annotations=read)
    async def evolve_nexus() -> Annotated[CallToolResult, contracts.EvolveResult]:
        """Report the future schema/protocol evolution stub; performs no upgrade or migration."""
        return await invoke("nexus.evolve")

    @server.tool(annotations=read)
    async def nexus_storage(
        nexus_id: str,
    ) -> Annotated[CallToolResult, contracts.NexusStorageResult]:
        """Report current on-disk SQLite storage occupancy (db, wal, shm, total_bytes, page stats,
        message_count, attachment_count, attachment_bytes, and effective limits) for one nexus.
        """
        return await invoke("nexus.storage", {}, nexus_id)

    @server.tool(annotations=idem)
    async def reconcile_outbox(
        nexus_id: str,
        apply_digest: str | None = None,
    ) -> Annotated[CallToolResult, contracts.OutboxReconciliationResult]:
        """Preview missing receipts on this machine for one nexus. Only exact host matches
        can be recorded. No send, retry or purge. Unknown pre-tracking rows and newer saves
        awaiting confirmation stay protected. Neither count proves delivery status.
        """
        return await invoke(
            "machine.reconcile", _present(nexus_id=nexus_id, apply_digest=apply_digest)
        )

    @server.tool(annotations=read)
    async def machine_storage(
        nexus_id: str | None = None,
        machine_id: str | None = None,
    ) -> Annotated[CallToolResult, contracts.MachineStorageResult]:
        """Report local machine.sqlite storage occupancy (db, wal, shm, total_bytes, outbox and
        attempt totals vs protected unresolved counts, workers, effective limits, and managed
        daemon log usage when enabled) for this machine or a remote joined machine via nexus_id.
        """
        return await invoke("machine.storage", _present(machine_id=machine_id), nexus_id)

    @server.tool(annotations=cancel)
    async def machine_retention(
        nexus_id: str | None = None,
        machine_id: str | None = None,
        retain_days: StrictInt | None = None,
        max_bytes: StrictInt | None = None,
        clear_retain_days: StrictBool = False,
        clear_max_bytes: StrictBool = False,
        disable: StrictBool = False,
        purge_now: StrictBool = False,
    ) -> Annotated[CallToolResult, contracts.MachineRetentionResult]:
        """Read, configure, disable, or run rolling retention for disposable local machine.sqlite
        records (terminal attempts and already-accepted outbox entries; defaults to 30 days).
        Never deletes machine identity, workers or unresolved work; when max_bytes is set and
        unresolved work fills the budget, new local admission refuses rather than dropping work.
        """
        if disable and (
            retain_days is not None or max_bytes is not None or clear_retain_days or clear_max_bytes
        ):
            return refusal(
                "invalid-request", "Pass disable alone without other retention parameters"
            )
        if retain_days is not None and clear_retain_days:
            return refusal("invalid-request", "Pass retain_days or clear_retain_days, not both")
        if max_bytes is not None and clear_max_bytes:
            return refusal("invalid-request", "Pass max_bytes or clear_max_bytes, not both")
        payload: dict[str, Any] = _present(machine_id=machine_id)
        if disable:
            payload["retain_days"] = None
            payload["max_bytes"] = None
        else:
            if retain_days is not None:
                payload["retain_days"] = retain_days
            elif clear_retain_days:
                payload["retain_days"] = None
            if max_bytes is not None:
                payload["max_bytes"] = max_bytes
            elif clear_max_bytes:
                payload["max_bytes"] = None
        if purge_now:
            payload["purge_now"] = True
        return await invoke("machine.retention", payload, nexus_id)

    @server.tool(annotations=write)
    async def create_coordinator(
        nexus_id: str, handle: str, endpoint_id: str | None = None
    ) -> Annotated[CallToolResult, contracts.EndpointResult]:
        """Create a coordinator endpoint, your own sending and inbox identity in this nexus.
        Retain the returned endpoint_id and pass it again with the same handle to reconnect;
        omitting it creates a new coordinator, which needs an unused handle. Native sessions do
        not need this.
        """
        return await invoke(
            "coordinator.create", {"handle": handle, "endpoint_id": endpoint_id}, nexus_id
        )

    @server.tool(annotations=write)
    async def register_thread(
        nexus_id: str, address: dict[str, str], handle: str, route: dict[str, str]
    ) -> Annotated[CallToolResult, contracts.RegisteredResult]:
        """Register an exact native triplet and route. Codex needs an observed managed Unix
        endpoint. Then tries once to set the native session name to the handle; native_name
        reports that separately from the committed registration.
        """
        return await invoke(
            "register", {"address": address, "handle": handle, "route": route}, nexus_id
        )

    @server.tool(annotations=cancel)
    async def mark_unmanaged(
        nexus_id: str, address: dict[str, str]
    ) -> Annotated[CallToolResult, contracts.EndpointResult]:
        """Record known Codex management loss; cancel retryable mail until fresh positive
        registration.
        """
        return await invoke("thread.mark_unmanaged", {"address": address}, nexus_id)

    @server.tool(annotations=read)
    async def participants(
        nexus_id: str, handle: str | None = None
    ) -> Annotated[CallToolResult, contracts.ParticipantsResult]:
        """List this nexus's participants (coordinators and native sessions, whether registered
        or adopted on first use), or look up one exact handle. Use session_list for native
        participants' observed state and discover_sessions to find native sessions on a machine
        that are not participants yet.
        """
        return (
            await invoke("lookup", {"value": handle}, nexus_id)
            if handle is not None
            else await invoke("participants", nexus_id=nexus_id)
        )

    @server.tool(annotations=read)
    async def session_list(
        nexus_id: str,
        query: str = "",
        sort: Literal["handle", "session_id", "machine_id"] = "handle",
        descending: bool = False,
        limit: int = 100,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.SessionListResult]:
        """List this nexus's native participants (registered or adopted) with each one's
        observed native state and name. Never starts or revives sessions; unknown observations
        remain explicit, and timestamps are not business progress. Use participants for
        coordinators and handles, and discover_sessions for sessions that are not participants.
        """
        return await invoke(
            "session.list",
            {
                "query": query,
                "sort": sort,
                "descending": descending,
                "limit": limit,
                "max_bytes": max_bytes,
            },
            nexus_id,
        )

    @server.tool(annotations=read)
    async def session_trace(
        nexus_id: str, participant: dict[str, str] | str, limit: int = 100, max_bytes: int = 32768
    ) -> Annotated[CallToolResult, contracts.TraceResult]:
        """Read bounded exact-session conversation evidence without starting/reviving; an
        unregistered session is adopted by its exact address on first use.
        Contains selected private session text; partial and unavailable evidence stays explicit.
        Default max_bytes is 32768 (32 KiB) and accepts up to 262144 (256 KiB); pass a higher
        max_bytes (and smaller limit) to inspect a long turn, or use Folded attachments (up to
        2 MiB via get_attachment) for large deliverables.
        """
        return await invoke(
            "session.trace",
            {"value": participant, "limit": limit, "max_bytes": max_bytes},
            nexus_id,
        )

    @server.tool(annotations=read)
    async def discover_sessions(
        nexus_id: str,
        harness: Literal["claude", "codex", "agy", "grok"],
        machine_id: str | None = None,
        query: str | None = None,
        state: str | None = None,
        sort: Literal["updated_at", "created_at", "name", "cwd", "session_id"] | None = None,
        descending: bool | None = None,
        since: str | None = None,
        until: str | None = None,
        cursor: str | None = None,
        limit: int | None = None,
        max_bytes: int | None = None,
        timeout_seconds: float | None = None,
        all: bool | None = None,
    ) -> Annotated[CallToolResult, contracts.DiscoveryResult]:
        """Find native sessions on one explicit machine through its pinned Harness, whether or
        not they are participants here (session_list shows participants only). Use it to learn
        a session's exact address; any existing session can then be addressed directly.
        Read-only: never registers, starts, revives or claims. Rows carry folded.registered
        and handle. Page with next_cursor from the identical query; complete=false or partial=true
        means more or unknown remains. max_bytes bounds the Harness page before annotation.
        Give query (literal substring over id, name and cwd), state, since or until; listing
        everything needs all=true. No transcript content is returned.
        """
        return await invoke(
            "session.discover",
            {
                key: value
                for key, value in {
                    "harness": harness,
                    "machine_id": machine_id,
                    "query": query,
                    "state": state,
                    "sort": sort,
                    "descending": descending,
                    "since": since,
                    "until": until,
                    "cursor": cursor,
                    "limit": limit,
                    "max_bytes": max_bytes,
                    "timeout_seconds": timeout_seconds,
                    "all": all,
                }.items()
                if value is not None
            },
            nexus_id,
        )

    @server.tool(annotations=idem)
    async def session_snapshot(
        nexus_id: str,
        participant: dict[str, str] | str,
        max_bytes: int = 32768,
        allow_attach: bool = False,
        rows: int = 40,
        cols: int = 132,
    ) -> Annotated[CallToolResult, contracts.SnapshotResult]:
        """Diagnostic only: bounded terminal evidence for investigating why a session
        may be stalled, usually read beside session_trace. Running sessions only: it never
        revives a stopped one. Never a state, model, settings or context source, and never a
        precondition for another tool. Default never attaches.
        Claude logs are partial history. Codex allow_attach explicitly permits a temporary
        no-input viewer: a concurrent unload may reload this same UUID. No daemon start or
        unarchive is requested. Requires qualified attach capability. May contain private text.
        """
        return await invoke(
            "session.snapshot",
            {
                "value": participant,
                "max_bytes": max_bytes,
                "allow_attach": allow_attach,
                "rows": rows,
                "cols": cols,
            },
            nexus_id,
        )

    async def control(
        nexus_id: str, participant: dict[str, str] | str, **fields: Any
    ) -> CallToolResult:
        arguments = {"value": participant}
        arguments.update({key: value for key, value in fields.items() if value is not None})
        return await invoke("session.control", arguments, nexus_id)

    @server.tool(annotations=write)
    async def session_context_usage(
        nexus_id: str,
        participant: dict[str, str] | str,
        allow_interactive: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.ContextUsageResult]:
        """Read a session's context occupancy and capacity with source, freshness
        and unknowns. Not message evidence. Claude reads its transcript's latest response (capacity
        null, freshness last-response, compacted-since or unknown) and never touches the
        terminal; allow_interactive has no effect. Codex may load or unarchive the thread
        through Harness's shared revival path to read it. timeout_seconds up to 25 (default 10).
        """
        return await control(
            nexus_id,
            participant,
            operation="context_usage",
            allow_interactive=allow_interactive,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
        )

    @server.tool(annotations=write)
    async def session_settings_read(
        nexus_id: str,
        participant: dict[str, str] | str,
        allow_interactive: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.SettingsReadResult]:
        """Read a session's model and effort with source and effect_scope. Codex
        reports session defaults and its model catalog; Claude reports what its latest response
        requested (effect_scope last_response) from the transcript, so a later change is not
        visible and nothing is woken. Codex may load or unarchive the thread through Harness's
        shared revival path to read it. timeout_seconds up to 25.
        """
        return await control(
            nexus_id,
            participant,
            operation="settings_read",
            allow_interactive=allow_interactive,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
        )

    @server.tool(annotations=write)
    async def session_settings_update(
        nexus_id: str,
        participant: dict[str, str] | str,
        model: str | None = None,
        effort: str | None = None,
        execution_mode: Literal["auto"] | None = None,
        allow_interactive: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.SettingsUpdateResult]:
        """Change an idle session's own model, effort and/or (agy only) session-local
        execution_mode ("auto"), once. Never retried: uncertain means it may have applied;
        re-read settings instead of repeating. For Claude the session-only settings control is
        unavailable in this release: Harness reports it unavailable and nothing changes.
        timeout_seconds up to 25.
        """
        return await control(
            nexus_id,
            participant,
            operation="settings_update",
            model=model,
            effort=effort,
            execution_mode=execution_mode,
            allow_interactive=allow_interactive,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
        )

    @server.tool(annotations=cancel)
    async def session_cancel(
        nexus_id: str,
        participant: dict[str, str] | str,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.SessionCancelResult]:
        """Cancel an active agy or grok turn on a live owned session without closing its frontend.
        Also answers any pending native permission callbacks solely with cancelled (never
        allow or deny). Non-starting: a closed frontend returns unavailable. Refused for
        Claude and Codex. timeout_seconds up to 25 (default 10).
        """
        return await invoke(
            "session.cancel",
            _present(
                value=participant,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=write)
    async def session_compact(
        nexus_id: str,
        participant: dict[str, str] | str,
        allow_interactive: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.CompactResult]:
        """Compact an idle session once. Success only when data.compaction.terminal
        is completed; ok alone is not completion. Claude needs a running idle background worker
        and allow_interactive (Harness types /compact; completion is a new transcript boundary).
        Reconcile later with session_compact_status (timeout_seconds up to 120, default 25).
        Never repeat after uncertain. Delivery to the session waits only while this call runs;
        a compaction can outlast it, so send nothing until compaction.terminal is completed here
        or in session_compact_status.
        """
        return await control(
            nexus_id,
            participant,
            operation="compact",
            allow_interactive=allow_interactive,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
        )

    @server.tool(annotations=write)
    async def session_compact_status(
        nexus_id: str,
        participant: dict[str, str] | str,
        compaction: dict[str, str],
        allow_interactive: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int = 32768,
    ) -> Annotated[CallToolResult, contracts.CompactResult]:
        """Reconcile one earlier compaction read-only: Codex {turn_id, item_id}, or Claude/agy
        {boundary_id}. Claude finds that exact boundary in the transcript: one same-session
        manual boundary is completed, otherwise terminal unknown; agy checks its native checkpoint.
        Never repeat automatically after uncertain. timeout_seconds up to 25.
        """
        return await control(
            nexus_id,
            participant,
            operation="compact_status",
            compaction=compaction,
            allow_interactive=allow_interactive,
            timeout_seconds=timeout_seconds,
            max_bytes=max_bytes,
        )

    present = _present

    @server.tool(annotations=read)
    async def session_activity(
        nexus_id: str,
        participant: dict[str, str] | str,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.ActivityResult]:
        """Sample one native session's activity on its own machine through that
        machine's Harness. A raced observation: unknown stays unknown, idle is never a promise
        that the session stays idle, and last_activity_at is null. Not message evidence.
        attention is needs_input only when Harness verified that the session waits for its
        operator; it never changes what delivery or steering allows. For agy, data.permissions
        exposes the read-only pending native permission queue (resolution unavailable; Folded
        never approves or denies native permission requests).
        """
        return await invoke(
            "session.activity",
            present(value=participant, timeout_seconds=timeout_seconds, max_bytes=max_bytes),
            nexus_id,
        )

    @server.tool(annotations=read)
    async def session_quiescence(
        nexus_id: str,
        participants: list[dict[str, str] | str] | None = None,
        registered: bool | None = None,
        machine_id: str | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.QuiescenceResult]:
        """Sample 1..50 registered native sessions on ONE machine, named in participants or all
        registered there (registered=true, machine_id defaults to this machine). quiescent true
        means each member was observed idle in turn during data.scope's window, never that it
        is safe to act: Folded neither pauses nor drains delivery, and other clients can start
        work at once. null means unknown. members maps targets back to handles.
        """
        return await invoke(
            "session.quiescence",
            present(
                participants=participants,
                registered=registered,
                machine_id=machine_id,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=read)
    async def machine_inventory(
        nexus_id: str,
        machine_id: str | None = None,
        harness: Literal["claude", "codex", "agy", "grok"] | None = None,
        limit: int | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.InventoryResult]:
        """Bounded snapshot of one machine's native providers and newest sessions: installed
        (never running) versions, namespaces and coverage gaps. No cursor; page exhaustively with
        discover_sessions. Without harness, both providers must be qualified on that machine.
        """
        return await invoke(
            "machine.inventory",
            present(
                machine_id=machine_id,
                harness=harness,
                limit=limit,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=egress)
    async def release_check(
        nexus_id: str,
        machine_id: str | None = None,
        harness: Literal["claude", "codex", "agy", "grok"] | None = None,
        components: list[Literal["cli", "daemon", "desktop"]] | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.ReleaseCheckResult]:
        """Compare one machine's installed provider versions with the public release feed. The
        target machine makes at most one unauthenticated request per selected CLI provider,
        never retried; rate limits are reported. Daemon and desktop sources are unqualified,
        so the default keeps the result partial: pass components=["cli"]. Pass harness
        explicitly; without it both providers must be qualified there.
        """
        return await invoke(
            "maintenance.release_check",
            present(
                machine_id=machine_id,
                harness=harness,
                components=components,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=egress)
    async def maintenance_plan(
        nexus_id: str,
        machine_id: str | None = None,
        harness: Literal["claude", "codex", "agy", "grok"] | None = None,
        components: list[Literal["cli", "daemon", "desktop"]] | None = None,
        participants: list[dict[str, str] | str] | None = None,
        registered: bool | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.MaintenancePlanResult]:
        """A nonexecuting maintenance plan for one machine: release evidence plus an optional
        sampled scope of registered sessions there. The scope is sampled, never a barrier;
        Folded neither pauses nor drains delivery. execution.supported is false and Folded
        offers no apply, upgrade or restart action. With the CLI component the target machine
        makes at most one public release-feed request per selected provider, without retry,
        and release_check must also be qualified there.
        """
        return await invoke(
            "maintenance.plan",
            present(
                machine_id=machine_id,
                harness=harness,
                components=components,
                participants=participants,
                registered=registered,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=update)
    async def provider_update(
        nexus_id: str,
        machine_id: str,
        harness: Literal["claude", "codex", "agy", "grok"],
        dry_run: StrictBool,
        components: list[Literal["cli"]] | None = None,
        expected_executable: str | None = None,
        timeout_seconds: float | None = None,
        max_bytes: int | None = None,
    ) -> Annotated[CallToolResult, contracts.ProviderUpdateResult]:
        """Update one provider's installed CLI on one machine through its pinned Harness, or
        dry-run it. CLI only: daemon and desktop refuse. Dry-run first and pass the route's
        argv[0] as expected_executable; the real update re-checks it and refuses on a
        mismatch before the updater runs. One attempt: uncertain means it may have updated,
        so reconcile with a dry run, never by repeating. You own the maintenance window and
        the affected sessions; version_change describes the installed CLI, not running ones.
        """
        return await invoke(
            "maintenance.update",
            present(
                machine_id=machine_id,
                harness=harness,
                dry_run=dry_run,
                components=components,
                expected_executable=expected_executable,
                timeout_seconds=timeout_seconds,
                max_bytes=max_bytes,
            ),
            nexus_id,
        )

    @server.tool(annotations=write)
    async def session_name_sync(
        nexus_id: str, participant: dict[str, str] | str, timeout_seconds: float | None = None
    ) -> Annotated[CallToolResult, contracts.NameSyncResult]:
        """Set a registered native session's harness name to its current handle, once. Read
        native_name.outcome: synchronized means Harness observed the name; uncertain may have
        renamed and must not be repeated automatically. timeout_seconds up to 25 (default 10).
        """
        arguments: dict[str, Any] = {"value": participant}
        if timeout_seconds is not None:
            arguments["timeout_seconds"] = timeout_seconds
        return await invoke("session.name_sync", arguments, nexus_id)

    @server.tool(annotations=idem)
    async def rename_participant(
        nexus_id: str, address: dict[str, str], handle: str
    ) -> Annotated[CallToolResult, contracts.RegisteredResult]:
        """Rename a participant handle without redirecting its already accepted mail, then try
        once to set the native session name to it; native_name reports that separately.
        """
        return await invoke("rename", {"address": address, "handle": handle}, nexus_id)

    @server.tool(annotations=read)
    async def message_limits(
        nexus_id: str,
        sender: dict[str, str] | str,
        to: dict[str, str] | str,
        topic: str | None = None,
        reply_to: str | None = None,
        attachments: list[dict[str, Any]] | None = None,
    ) -> Annotated[CallToolResult, contracts.MessageLimitsResult]:
        """Check Folded and verified destination UTF-8 budgets before composing. No send or
        session revival. Unknown destination limits stay explicit. Include planned metadata."""
        return await invoke(
            "message.limits",
            _present(sender=sender, to=to, topic=topic, reply_to=reply_to, attachments=attachments),
            nexus_id,
        )

    @server.tool(annotations=prepare)
    async def prepare_message(
        nexus_id: str,
        sender: dict[str, str] | str,
        to: dict[str, str] | str,
        body: str,
        topic: str | None = None,
        reply_to: str | None = None,
        attachments: list[dict[str, Any]] | None = None,
    ) -> Annotated[CallToolResult, contracts.PreparedResult]:
        """Prepare without sending. Submit the returned envelope verbatim, retaining it for every
        retry. Send screenshots, images and other files as actual Folded attachments (up to 10
        files, 2 MiB each, 8 MiB total) rather than bare local filesystem paths; never assume a
        receiver has access to your filesystem even when machines appear shared, and report the
        limitation if attachment transfer is unavailable. Only digest metadata enters the
        envelope; supply matching binary bytes on submit_message. Use message_limits before
        drafting long text. A message-too-large correction gives actual and allowed UTF-8 bytes.
        """
        try:
            options: dict[str, Any] = {"topic": topic, "reply_to": reply_to}
            if attachments is not None:
                options["attachments"] = attachments
            value = await asyncio.to_thread(client.prepare, nexus_id, sender, to, body, **options)
            return success({"message_id": value.id, "envelope": value.as_dict()})
        except DeliveryError as exc:
            return refused(exc)

    @server.tool(annotations=prepare)
    async def prepare_reply(
        nexus_id: str, original_id: str, sender: dict[str, str] | str, body: str
    ) -> Annotated[CallToolResult, contracts.PreparedResult]:
        """Prepare a reply to the original exact sender, including its correct coordinator inbox."""
        try:
            value = await asyncio.to_thread(client.reply, nexus_id, original_id, sender, body)
            return success({"message_id": value.id, "envelope": value.as_dict()})
        except DeliveryError as exc:
            return refused(exc)

    @server.tool(annotations=idem)
    async def submit_message(
        nexus_id: str,
        envelope: dict[str, Any],
        attachments: list[dict[str, Any] | str] | None = None,
    ) -> Annotated[CallToolResult, contracts.StatusResult]:
        """Accept the exact prepared envelope and any declared binary attachments (never send a
        bare local path in place of an attachment). Repeating this call cannot create another
        logical message or duplicate attachment blobs. Delivery to a session that exists revives
        it through Harness if necessary; raw blob bytes are never injected into native steering
        text, so receivers fetch files explicitly with list_attachments and get_attachment.
        """
        try:
            value = Envelope.from_dict(envelope)
            if value.nexus_id != nexus_id:
                raise DeliveryError(
                    "foreign-nexus", "Prepared envelope belongs to a different NexusID"
                )
            return success(await asyncio.to_thread(client.submit, value, attachments))
        except DeliveryError as exc:
            return refused(exc)

    @server.tool(annotations=read)
    async def list_attachments(
        nexus_id: str,
        message_id: str,
        requester: dict[str, str] | str,
    ) -> Annotated[CallToolResult, contracts.AttachmentListResult]:
        """Query attachment metadata (index, media_type, filename, size_bytes, sha256) for one
        message without loading any raw binary BLOB bytes. Requires authorized requester.
        """
        return await invoke(
            "attachment.list", {"message_id": message_id, "requester": requester}, nexus_id
        )

    @server.tool(annotations=read)
    async def get_attachment(
        nexus_id: str,
        message_id: str,
        index: StrictInt,
        requester: dict[str, str] | str,
    ) -> Annotated[CallToolResult, contracts.AttachmentResult]:
        """Explicitly retrieve one binary attachment's exact bytes (base64) and media_type after
        verifying recipient/sender authorization and stored SHA-256 digest integrity.
        """
        return await invoke(
            "attachment.get",
            {"message_id": message_id, "index": index, "requester": requester},
            nexus_id,
        )

    @server.tool(annotations=read)
    async def delivery_status(
        nexus_id: str, message_id: str
    ) -> Annotated[CallToolResult, contracts.StatusResult]:
        """Read per-recipient delivery evidence, uncertainty, reason and age; never infer work
        completion.
        """
        return await invoke("status", {"message_id": message_id}, nexus_id)

    @server.tool(annotations=cancel)
    async def withdraw_message(
        nexus_id: str, message_id: str
    ) -> Annotated[CallToolResult, contracts.StatusResult]:
        """Stop future attempts by message hash; cannot retract delivered or resolve uncertain
        input.
        """
        return await invoke("withdraw", {"message_id": message_id}, nexus_id)

    @server.tool(annotations=cancel)
    async def delete_messages(
        nexus_id: str,
        before: str | None = None,
        max_bytes: StrictInt | None = None,
    ) -> Annotated[CallToolResult, contracts.DeletedMessagesResult]:
        """Permanently delete messages from this nexus's store (not withdrawal), along with their
        deliveries and evidence, and reclaim SQLite disk space. Specify before (UTC date or
        offset-aware timestamp), max_bytes (on-disk byte limit), or both (before runs first, then
        oldest settled messages down to max_bytes). Age deletion skips in-flight deliveries.
        Space pressure also protects pending and uncertain copies. An unmet cap returns
        target_reached=false and unreached_reason. Backups and native transcripts are untouched.
        """
        return await invoke(
            "messages.delete", _present(before=before, max_bytes=max_bytes), nexus_id
        )

    @server.tool(annotations=cancel)
    async def message_retention(
        nexus_id: str,
        retain_days: StrictInt | None = None,
        max_bytes: StrictInt | None = None,
        clear_retain_days: StrictBool = False,
        clear_max_bytes: StrictBool = False,
        disable: StrictBool = False,
    ) -> Annotated[CallToolResult, contracts.MessageRetentionResult]:
        """Read, configure, or disable daily rolling permanent deletion for this nexus. With no
        options, returns the current policy and most recent sweep outcome. Defaults are 30 days
        from nexus acceptance and 2,000,000,000 bytes. Delivery stops at expiry. Daily sweeps
        remove expired messages first, then the oldest settled messages to meet the byte target.
        Active sends finish before removal. System backups and native transcripts are untouched.
        """
        if disable and (
            retain_days is not None or max_bytes is not None or clear_retain_days or clear_max_bytes
        ):
            return refusal(
                "invalid-request", "Pass disable alone without other retention parameters"
            )
        if retain_days is not None and clear_retain_days:
            return refusal("invalid-request", "Pass retain_days or clear_retain_days, not both")
        if max_bytes is not None and clear_max_bytes:
            return refusal("invalid-request", "Pass max_bytes or clear_max_bytes, not both")
        if disable:
            payload: dict[str, Any] = {"retain_days": None, "max_bytes": None}
        else:
            payload = {}
            if retain_days is not None:
                payload["retain_days"] = retain_days
            elif clear_retain_days:
                payload["retain_days"] = None
            if max_bytes is not None:
                payload["max_bytes"] = max_bytes
            elif clear_max_bytes:
                payload["max_bytes"] = None
        return await invoke("messages.retention", payload, nexus_id)

    @server.tool(annotations=read)
    async def inbox(
        nexus_id: str, address: dict[str, str], limit: int = 100
    ) -> Annotated[CallToolResult, contracts.MessagesResult]:
        """Read this endpoint's pending inbox without acknowledgment or another coordinator's
        identity.
        """
        return await invoke("inbox", {"address": address, "limit": limit}, nexus_id)

    @server.tool(annotations=idem)
    async def acknowledge(
        nexus_id: str, message_id: str, address: dict[str, str]
    ) -> Annotated[CallToolResult, contracts.StatusResult]:
        """Record exact recipient retrieval; acknowledgment establishes delivery and is
        repeat-safe.
        """
        return await invoke("acknowledge", {"message_id": message_id, "address": address}, nexus_id)

    @server.tool(annotations=write)
    async def create_room(
        nexus_id: str, name: str
    ) -> Annotated[CallToolResult, contracts.RoomResult]:
        """Create a nexus-local room with an independent stable room ID."""
        return await invoke("room.create", {"name": name}, nexus_id)

    @server.tool(annotations=read)
    async def rooms(
        nexus_id: str, room: dict[str, str] | None = None
    ) -> Annotated[CallToolResult, contracts.RoomsResult]:
        """List this nexus's rooms, or with a room selector ({room} or {room_id}) list that
        room's members. Use membership to subscribe or unsubscribe and topics for a room's
        topics.
        """
        return (
            await invoke("members", {"room": room}, nexus_id)
            if room is not None
            else await invoke("rooms", nexus_id=nexus_id)
        )

    @server.tool(annotations=cancel)
    async def membership(
        nexus_id: str,
        room: dict[str, str],
        address: dict[str, str],
        action: Literal["subscribe", "unsubscribe"],
    ) -> Annotated[CallToolResult, contracts.MembersResult]:
        """Subscribe or unsubscribe any participant. New members get future posts; history remains
        readable.
        """
        return await invoke(action, {"room": room, "address": address}, nexus_id)

    @server.tool(annotations=read)
    async def history(
        nexus_id: str,
        to: dict[str, str] | str,
        topic: str | None = None,
        prefix: bool = False,
        after: str | None = None,
        limit: int = 100,
    ) -> Annotated[CallToolResult, contracts.MessagesResult]:
        """Read explicit history without changing delivery status; topic prefixes respect slash
        segments.
        """
        return await invoke(
            "history",
            {"to": to, "topic": topic, "prefix": prefix, "after": after, "limit": limit},
            nexus_id,
        )

    @server.tool(annotations=read)
    async def topics(
        nexus_id: str, room: dict[str, str]
    ) -> Annotated[CallToolResult, contracts.TopicsResult]:
        """List the conversation topics already used in one explicit room ({room} or {room_id}).
        Use history with a topic to read those messages.
        """
        return await invoke("topics", {"room": room}, nexus_id)

    @server.tool(annotations=read)
    async def events_status(
        nexus_id: str,
    ) -> Annotated[CallToolResult, contracts.EventsStatusResult]:
        """Coordinator wake subscriptions on this nexus: status, expiry, recent callback receipts
        and subscribe/refresh attempts. Grants last at most 24 h; an expired one sends nothing until
        the subscriber subscribes again. Never shows callback URLs, secrets or message bodies.
        """
        return await invoke("event.status", {}, nexus_id)

    @server.tool(annotations=read)
    async def guide(
        topic: Literal["folded", "harness"] = "folded",
        nexus_id: str | None = None,
        machine_id: str | None = None,
    ) -> Annotated[CallToolResult, contracts.GuideResult]:
        """Agent guidance: topic folded explains these tools (agents use them, never raw HTTP);
        topic harness returns the pinned Harness adapter's own API guide with provenance.
        """
        return await invoke("guide", {"topic": topic, "machine_id": machine_id}, nexus_id)

    @server.tool(annotations=read)
    async def operator_guide(
        nexus_id: str | None = None,
        machine_id: str | None = None,
        cwd: str | None = None,
        scope: Literal["all", "machine", "nexus", "project"] = "all",
        max_bytes: int = 65536,
    ) -> Annotated[CallToolResult, contracts.OperatorGuideResult]:
        """Read explicitly operator-published constitutional files and preferences for a machine,
        nexus, and/or allowlisted project directory (routable to remote joined machines).
        Recommended for coordinators before starting or steering workers on a device or project.
        """
        args: dict[str, Any] = {"scope": scope, "max_bytes": max_bytes}
        if machine_id is not None:
            args["machine_id"] = machine_id
        if cwd is not None:
            args["cwd"] = cwd
        return await invoke("operator.guide", args, nexus_id)

    @server.tool(annotations=read)
    async def workers(
        nexus_id: str | None = None, machine_id: str | None = None
    ) -> Annotated[CallToolResult, contracts.WorkersResult]:
        """List native worker creation records, including unconfirmed and refused attempts."""
        return await invoke("worker.list", {"machine_id": machine_id}, nexus_id)

    @server.tool(annotations=launch)
    async def start_worker(
        harness: Literal["codex", "claude", "agy", "grok"],
        cwd: str,
        route: dict[str, str],
        model: str,
        effort: str,
        prompt: str = "Wait for messages.",
        nexus_id: str | None = None,
        machine_id: str | None = None,
        sandbox: Literal["read-only"] | None = None,
        approval_policy: Literal["untrusted", "on-request", "never"] | None = None,
        name: str | None = None,
        project: str | None = None,
        register: bool | None = None,
    ) -> Annotated[CallToolResult, contracts.StartedResult]:
        """Create a new native session under its ordinary permissions with an explicit model and
        effort for claude, codex or agy; no provider default is used. With a nexus_id the new
        worker is registered by default (register false skips it): its native title and nexus
        handle are one unique name, the working directory's name plus two random words, or the
        project prefix plus two words, or exactly name. A name already in the nexus refuses
        before anything runs. Unregistered, the name is the native title only. Codex
        requires an existing app server; its thread/start must report the same effective
        values or the new thread is refused before input. Claude receives --model and
        --effort; its effective settings are not observed at launch (launch.effective null).
        agy is created through Harness in verified session-local Auto mode and reports native
        readback with any mismatches. sandbox (read-only narrowing only: no file writes and no
        command network) and approval_policy are Codex-only. Claude and agy starts first have
        Harness ensure exact canonical cwd trust, or refuse before anything runs
        (invalid-request for a Harness scope refusal, approval-needed while this machine does
        not enable the write); an uncertain trust write launches nothing and keeps the name.
        Never retried: on any failure inspect workers first.
        """
        return await invoke(
            "worker.start",
            {
                "harness": harness,
                "cwd": cwd,
                "route": route,
                "prompt": prompt,
                "machine_id": machine_id,
                "model": model,
                "effort": effort,
                "sandbox": sandbox,
                "approval_policy": approval_policy,
                **_present(name=name, project=project, register=register),
            },
            nexus_id,
        )

    @server.tool(annotations=stop)
    async def stop_worker(
        address: dict[str, str], nexus_id: str | None = None
    ) -> Annotated[CallToolResult, contracts.StoppedResult]:
        """Stop only an exact recorded Folded-created native worker after rechecking native
        identity.
        """
        return await invoke("worker.stop", {"address": address}, nexus_id)

    describe_parameters(server)
    return server
