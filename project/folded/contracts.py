"""Published FoldedSpace tool results: each tool's success shape beside the Folded refusal.

Folded-owned records forbid unknown fields so a contract drift fails loudly. Objects that
Harness (harness.v1) produces are typed only where Folded relies on them and stay open
otherwise; their descriptions name Harness as the source.
"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, RootModel

from folded.model import REASONS, State

Reason = Literal[tuple(sorted(REASONS))]  # type: ignore[valid-type]
DeliveryState = Literal[tuple(state.value for state in State)]  # type: ignore[valid-type]
HarnessName = Literal["claude", "codex", "agy", "grok"]

UNKNOWN = "null means unknown or not observed, never false."
HARNESS = "Produced by the machine's pinned Harness (harness.v1); Folded passes it through."


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class HarnessObject(BaseModel):
    model_config = ConfigDict(extra="allow")


class SizeCorrection(Record):
    scope: Literal["native-message-array"]
    unit: Literal["UTF-8 bytes"]
    actual_bytes: int
    allowed_bytes: int


class MessageLimits(Record):
    """One canonical message array, including metadata. Binary content travels separately."""

    scope: Literal["native-message-array", "inbox-only"]
    unit: Literal["UTF-8 bytes"]
    actual_bytes: int
    allowed_bytes: int | None
    folded_max_bytes: int | None
    destination_prompt_bytes: int | None = Field(
        description="Smallest observed complete prompt cap. Null if none was verified."
    )
    destination_limit_unknown: bool
    max_body_bytes: int | None = Field(
        description="Space for JSON-escaped UTF-8 body content with these exact options."
    )
    max_attachments: int
    max_attachment_bytes: int
    max_total_attachment_bytes: int


class Refusal(Record):
    """Returned with isError: true when Folded refuses or cannot complete the call. Nothing
    is retried for you; read reason and detail before deciding anything."""

    correction: SizeCorrection | None = None
    reason: Reason = Field(description="Stable machine-readable refusal reason.")
    detail: str = Field(description="Human-readable explanation; may name what to inspect.")
    may_have_sent: bool | None = Field(
        default=None,
        description="Present only for reason unavailable from this surface's own service "
        "connection: false means the request never reached the service; true means it may "
        "have arrived and acted, so inspect before repeating.",
    )


class Thread(Record):
    machine_id: str = Field(description="MachineID of the machine running the native session.")
    harness: HarnessName
    session_id: str = Field(description="Native session ID on that machine.")


class Coordinator(Record):
    endpoint_id: str = Field(description="Stable coordinator endpoint ID; retain it per nexus.")


Address = Thread | Coordinator


class RoomRef(Record):
    room_id: str


class NexusOrigin(Record):
    nexus_id: str = Field(description="The nexus itself, sender of a transport bounce only.")


class Route(Record):
    cwd: str | None = Field(default=None, description="Absolute destination-machine directory.")
    app_server_endpoint: str | None = Field(
        default=None, description="Observed Codex app-server endpoint."
    )


class Endpoint(Record):
    address: Address
    handle: str = Field(description="Current nexus-unique handle.")
    route: Route
    managed: bool = Field(
        description="Delivery eligibility: false only for a Codex session known not to be "
        "app-server-managed; coordinators and Claude sessions are true."
    )


class HarnessResult(HarnessObject):
    """A Harness operation result as Folded returns it. status ok is the operation's own
    success; uncertain means it may have acted and must not be repeated automatically."""

    status: str | None = Field(
        default=None, description="ok, unavailable, uncertain or another Harness status."
    )
    dispatch: str | None = Field(
        default=None,
        description="not_started: nothing reached the session. possible: it may have.",
    )
    cleanup: str | None = Field(default=None, description="Harness cleanup outcome.")
    reason: str | None = Field(default=None, description="Why the result is not plain ok.")
    data: dict[str, Any] | None = Field(default=None, description=HARNESS)
    partial: bool | None = Field(default=None, description="Some evidence is unknown.")
    truncated: bool | None = Field(default=None, description="Bounded output was cut.")
    observed_at: str | None = Field(default=None, description="When Harness observed it.")
    evidence: list[dict[str, Any]] | None = Field(default=None, description=HARNESS)


class NameObservation(HarnessObject):
    observed_name: str | None = Field(
        default=None, description="null: the native source supplied no name."
    )
    name_observed: bool | None = None
    source: str | None = Field(
        default=None, description="native-thread-metadata (Codex) or native-agent-roster (Claude)."
    )
    observed_at: str | None = None
    identity: dict[str, Any] | None = Field(
        default=None, description="Exact native identity the observation was bound to."
    )
    state: dict[str, Any] | None = Field(
        default=None, description="Codex {loaded, storage}; Claude {kind, running, native_state}."
    )


class RenameEvidence(HarnessObject):
    requested_name: str | None = None
    before: NameObservation | None = Field(default=None, description="null: not observed.")
    after: NameObservation | None = Field(default=None, description="null: not observed.")
    attempted: bool | None = Field(
        default=None, description="True only after a native rename was sent."
    )
    acknowledged: bool | None = Field(
        default=None, description="null: unknown; false on a no-op; true when the setter replied."
    )
    observed_match: bool | None = Field(
        default=None, description="The after observation shows the requested name; null unknown."
    )
    no_op: bool | None = Field(default=None, description="The name already matched.")
    association_preserved: bool | None = Field(
        default=None, description="The same native session kept its identity; null unknown."
    )


class RenameData(HarnessObject):
    rename: RenameEvidence | None = Field(
        default=None, description="Optional; data may be {} when Harness bounded the reply."
    )
    lifecycle: dict[str, Any] | None = Field(
        default=None, description="Each wake/attach/resume step, all not_requested for a rename."
    )
    native_error_code: int | None = None


class RenameResult(HarnessResult):
    data: RenameData | dict[str, Any] | None = Field(default=None, description=HARNESS)


class Conflict(Record):
    nexus_id: str
    handle: str


class NativeName(Record):
    """One native session-name synchronization, reported separately from the committed
    handle, which is never rolled back."""

    outcome: Literal[
        "synchronized",
        "uncertain",
        "failed",
        "superseded",
        "conflict",
        "unsupported",
        "not-applicable",
    ] = Field(
        description="synchronized: Harness observed the name. uncertain: a rename may have "
        "applied; never repeat automatically. superseded: the handle changed meanwhile. "
        "not-applicable: a coordinator has no native name."
    )
    requested_name: str | None
    post_check: Literal["not-run", "unchanged", "changed", "unknown"] = Field(
        description="Whether the registry still named the same handle after the attempt."
    )
    result: RenameResult | None = Field(
        description="The Harness rename result, or Folded's refusal in the same shape."
    )
    conflicts: list[Conflict] | None = None


class NexusInfo(Record):
    nexus_id: str
    name: str = Field(description="Display label; never selects identity.")
    url: str = Field(description="Service URL of the nexus host.")
    host_machine_id: str
    hosted: bool = Field(description="True when this machine hosts the nexus.")


class Nexuses(Record):
    machine_id: str = Field(description="This machine's MachineID.")
    nexuses: list[NexusInfo]


class NexusLabel(Record):
    nexus_id: str
    name: str


class NexusStorage(Record):
    """Explicit on-disk nexus SQLite storage occupancy plus internal page and attachment stats."""

    nexus_id: str
    total_bytes: int = Field(
        description="Total on-disk bytes across the nexus SQLite file plus its WAL and SHM files."
    )
    db_bytes: int = Field(description="Size of the main nexus SQLite file on disk in bytes.")
    wal_bytes: int = Field(description="Size of the SQLite WAL sidecar file in bytes (0 if none).")
    shm_bytes: int = Field(description="Size of the SQLite SHM sidecar file in bytes (0 if none).")
    page_bytes: int = Field(description="SQLite page_count * page_size.")
    free_bytes: int = Field(description="SQLite freelist_count * page_size reclaimable by VACUUM.")
    message_count: int = Field(description="Current number of retained messages in this nexus.")
    attachment_count: int = Field(
        description="Current number of retained binary attachment blobs in this nexus."
    )
    attachment_bytes: int = Field(
        description="Sum of raw attachment payload sizes in bytes in this nexus."
    )
    retain_days: int | None = Field(
        description="Effective rolling age retention limit in days, or null if disabled."
    )
    max_bytes: int | None = Field(
        description="Effective rolling on-disk byte limit, or null if disabled."
    )


class DeletedMessages(Record):
    """Result of permanent message deletion and SQLite space reclamation."""

    nexus_id: str
    before: str | None = Field(
        description="Normalized UTC cutoff timestamp applied, or null if space-only."
    )
    max_bytes: int | None = Field(description="On-disk byte limit applied, or null if cutoff-only.")
    deleted_messages: int
    deleted_deliveries: int
    deleted_evidence: int
    deleted_attachments: int
    skipped_in_flight: int = Field(
        description="Eligible messages kept because they had an active in_flight delivery."
    )
    total_bytes: int = Field(
        description="Actual on-disk nexus occupancy in bytes after reclamation."
    )
    target_reached: bool | None = Field(
        description="When max_bytes is set, whether total_bytes <= max_bytes after reclamation; "
        "null when no max_bytes limit was requested."
    )
    unreached_reason: str | None = Field(
        description="Why total_bytes still exceeds max_bytes when target_reached is false; "
        "null otherwise."
    )


class RetentionSweep(DeletedMessages):
    """Outcome of the most recent background rolling-retention sweep."""

    swept_at: str = Field(description="UTC timestamp when the rolling sweep ran.")


class MessageRetention(Record):
    """Per-nexus daily rolling permanent-deletion policy and most recent sweep outcome."""

    nexus_id: str
    retain_days: int | None = Field(
        description="Rolling age limit in days (messages older than this are deleted first); "
        "null when disabled."
    )
    max_bytes: int | None = Field(
        description="Rolling on-disk byte limit enforced after age deletion; null when disabled."
    )
    sweep_interval_seconds: int = Field(
        description="Background sweep interval in seconds (86400 = once per day)."
    )
    last_sweep: RetentionSweep | None = Field(
        description="Most recent background rolling sweep in this server process, or null."
    )


class LogStorage(Record):
    """Managed daemon stdout/stderr log occupancy and active rotation limits."""

    directory: str
    total_bytes: int
    active_bytes: int
    archive_bytes: int
    archive_count: int
    max_bytes: int
    max_age_days: int
    rotate_bytes: int


class OutboxReconciliation(Record):
    machine_id: str
    nexus_id: str
    dry_run: bool
    already_receipted: int
    verified_accepted: int
    legacy_unknown: int
    pending_since_tracking: int
    preview_digest: str
    written: int


class MachineStorage(Record):
    """Local machine.sqlite occupancy, protected vs disposable counts, and optional daemon logs."""

    machine_id: str
    total_bytes: int = Field(
        description="Total on-disk bytes across machine.sqlite plus its WAL and SHM files."
    )
    db_bytes: int
    wal_bytes: int
    shm_bytes: int
    page_bytes: int
    free_bytes: int
    outbox_count: int
    unresolved_outbox_count: int = Field(
        description="Missing local receipts include older rows whose acceptance is unknown."
    )
    attempts_count: int
    unresolved_attempts_count: int = Field(
        description="Prepared, sending or uncertain attempts; protected from deletion."
    )
    workers_count: int = Field(description="Recorded Folded-created workers; never expired.")
    retain_days: int | None
    max_bytes: int | None
    logs: LogStorage | None = Field(
        description="Managed daemon log occupancy when --log-dir is enabled, else null."
    )


class MachineRetentionSweep(Record):
    machine_id: str
    swept_at: str
    before: str | None
    max_bytes: int | None
    deleted_attempts: int
    deleted_outbox: int
    protected_attempts: int
    protected_outbox: int
    total_bytes: int
    target_reached: bool | None
    unreached_reason: str | None


class MachineRetention(Record):
    """Per-machine rolling retention for disposable machine.sqlite records (never identity,
    workers or unresolved work)."""

    machine_id: str
    retain_days: int | None
    max_bytes: int | None
    sweep_interval_seconds: int
    last_sweep: MachineRetentionSweep | None


class Evolve(Record):
    implemented: Literal[False]
    detail: str


class Registered(Endpoint):
    native_name: NativeName


class Participants(Record):
    participants: list[Endpoint]


class Bounce(Record):
    original: str = Field(description="Message hash of the message that could not be sent.")
    failed_recipient: Address
    reason: str


class AttachmentRef(Record):
    """Digest-bound attachment metadata inside an immutable envelope; never contains blob bytes."""

    media_type: str = Field(description="Normalized ASCII MIME type/subtype.")
    size_bytes: int = Field(description="Exact raw binary payload size in bytes.")
    sha256: str = Field(description="SHA-256 hex digest of the raw binary payload.")
    filename: str = Field(default=None, description="Optional safe basename; absent when omitted.")


class AttachmentMeta(Record):
    """Stored attachment metadata returned by list_attachments without loading raw BLOB bytes."""

    attachment_id: str
    index: int = Field(description="Zero-based attachment position on the message.")
    media_type: str
    filename: str | None
    size_bytes: int
    sha256: str


class AttachmentList(Record):
    nexus_id: str
    message_id: str
    attachments: list[AttachmentMeta]


class AttachmentPayload(AttachmentMeta):
    """Explicit binary attachment retrieval with exact base64-encoded bytes and media type."""

    nexus_id: str
    message_id: str
    content_base64: str = Field(description="Exact raw binary bytes encoded as ASCII base64.")


class Envelope(Record):
    """The immutable envelope; its canonical bytes define message_id."""

    nexus_id: str
    sender: Thread | Coordinator | NexusOrigin
    to: Thread | Coordinator | RoomRef
    body: str
    sent_at: str
    nonce: str
    # Optional keys are omitted, never null: the envelope's canonical bytes define its hash.
    topic: str = Field(default=None, description="Normalized topic; absent when none.")
    reply_to: str = Field(default=None, description="Message hash this replies to.")
    bounce: Bounce = Field(default=None, description="Transport bounce metadata only.")
    attachments: list[AttachmentRef] = Field(
        default=None,
        description="Digest-bound binary attachment references; absent for text-only messages.",
    )


class Prepared(Record):
    message_id: str = Field(description="Hash of the canonical envelope.")
    envelope: Envelope = Field(description="Submit exactly these bytes, on every retry too.")


class Delivery(Record):
    recipient: Address
    state: DeliveryState = Field(
        description="pending: retained, not yet delivered. in_flight: an attempt is under "
        "way. uncertain: an attempt may have reached the session. delivered: native "
        "evidence or recipient acknowledgment. not_delivered: the exact attempt ended "
        "before native input and will not be queued again. Delivered never means the work is done."
    )
    reason: str
    attempt: str | None
    transmitting: bool
    cancellation_requested: bool
    cancellation_disposition: str | None
    updated_at: str
    bounce_id: str | None
    evidence: list[dict[str, Any]] = Field(
        description="Recorded delivery observations, oldest first."
    )


class MessageStatus(Record):
    """Accepted: the nexus retained the message. Delivery is per recipient below."""

    message_id: str
    nexus_id: str
    envelope: Envelope
    accepted_at: str
    age_seconds: float
    deliveries: list[Delivery]


class Message(Record):
    message_id: str
    envelope: Envelope


class Messages(Record):
    messages: list[Message] = Field(description="Oldest first; reading never acknowledges.")


class Room(Record):
    room_id: str
    name: str


class Rooms(Record):
    rooms: list[Room]


class Members(Record):
    members: list[Endpoint]


class Topics(Record):
    topics: list[str]


class EventReceipt(Record):
    event_id: str
    attempt: int
    at: float
    http_status: int
    reason: str


class EventSubscription(Record):
    id: str
    arguments: dict[str, str]
    expires: float | None = Field(
        description="Unix time the grant ends; null for durable operator webhooks."
    )
    status: str = Field(
        description="active, held, scope-unavailable, expired, unsubscribed or callback-gone."
    )
    pending_event: str | None
    receipts: list[EventReceipt]
    kind: Literal["mcp-events", "operator-webhook"] = "mcp-events"
    auth: Literal["standard-webhooks", "bearer"] = "standard-webhooks"
    label: str | None = None
    remind_after_seconds: int | None = None
    max_reminders: int | None = None


class EventAttempt(Record):
    at: float
    nexus_id: str | None
    endpoint_id: str | None
    outcome: str = Field(
        description="created, refreshed, renewed-after-expiry, or a refusal reason."
    )
    id: str | None = None
    detail: str | None = None


class EventsStatus(Record):
    now: float
    subscriptions: list[EventSubscription]
    attempts: list[EventAttempt]


class FoldedGuide(Record):
    topic: Literal["folded"]
    text: str


class HarnessGuideProvenance(HarnessObject):
    artifact_root: str
    api_md_sha256: str


class HarnessGuide(Record):
    topic: Literal["harness"]
    text: str = Field(description="The pinned Harness artifact's own API.md.")
    provenance: HarnessGuideProvenance
    machine_id: str


class OperatorGuideEntry(Record):
    label: str
    mode: Literal["snapshot", "live-file", "project-file"]
    status: Literal["ok", "unavailable"]
    sha256: str | None
    bytes: int
    truncated: bool
    redacted: bool
    text: str | None
    reason: str | None = None


class OperatorGuideScope(Record):
    present: bool
    updated_at: str | None
    entries: list[OperatorGuideEntry]
    truncated: bool
    total_bytes: int


class OperatorGuide(Record):
    machine_id: str
    nexus_id: str | None
    cwd: str | None
    scope: Literal["all", "machine", "nexus", "project"]
    machine: OperatorGuideScope | None
    nexus: OperatorGuideScope | None
    project: OperatorGuideScope | None


class Worker(Record):
    address: Thread
    route: Route
    native_id: str | None
    start_identity: str | None
    state: Literal["created", "refused", "stopped", "starting"] = Field(
        description="Folded's own launch and stop marker, never native liveness (read "
        "session_activity for that): created, refused or stopped. starting: a row an earlier "
        "Folded persisted before native identity binding, with no native identity; this "
        "release never writes it. "
        "It is persisted and unconfirmed, never proof that a worker ran: inspect native "
        "evidence before acting on it."
    )


class LaunchAttempt(HarnessObject):
    """A retained launch journal record; inspect it before any repeated creation."""

    launch_attempt_id: str
    state: str = Field(description="unconfirmed, created or refused.")


class Workers(Record):
    machine_id: str
    workers: list[Worker]
    launch_attempts: list[LaunchAttempt]


class Launch(Record):
    """Requested creation settings beside what was actually observed, never inferred."""

    requested: dict[str, str] = Field(
        description="Exactly the model, effort and any Codex sandbox/approval_policy or agy "
        "execution_mode requested."
    )
    effective: dict[str, Any] | None = Field(
        description="First-party effective settings; null when not observed at launch."
    )
    effective_source: Literal[
        "codex-thread-start",
        "agy-native-readback",
        "grok-native-readback",
        "not-observed-at-launch",
    ] = Field(
        description="codex-thread-start: Codex's own thread/start response, matched exactly "
        "before any input. agy-native-readback / grok-native-readback: Harness's native settings "
        "readback at creation (including original creation readback); mismatches "
        "are listed, the session exists. "
        "not-observed-at-launch: Claude reports no durable effective "
        "settings at creation and an unknown model is not detected at launch; read "
        "session evidence later instead of assuming them."
    )
    mismatches: list[str] | None = Field(
        description="Codex: empty on success, since any mismatch refuses. Claude: null, "
        "because nothing was compared. agy: any mismatches between requested settings and "
        "native readback; the session exists either way."
    )
    address: Thread | None = None
    observed_at: str | None = None
    state: Literal["created"] | None = None
    stop: dict[str, Any] | None = None
    launch_attempt_id: str | None = None


class NamingReceipt(Record):
    """The unique nexus handle reserved before any native effect; it is also the title."""

    state: Literal["reserved", "unreserved"] = Field(
        description="reserved: also the worker's unique nexus handle. unreserved: a native "
        "title only, for a worker that joins no nexus."
    )
    name: str | None
    source: Literal["explicit", "project", "generated", "unqualified-default"] = Field(
        description="explicit: the requested name exactly. project: the requested project "
        "prefix. generated: the working directory's name as prefix, plus two random words. "
        "unqualified-default: Harness naming is not qualified on that machine, so the title "
        "is Folded's internal one."
    )
    prefix: str | None
    draws: int = Field(description="Names drawn from Harness; a reserved name takes at most 5.")


class CreationReceipt(Record):
    state: Literal["created", "unconfirmed", "uncertain", "not-started"] = Field(
        description="created: the native session exists. unconfirmed: a launch ran but its "
        "identity was not attested. uncertain: the launch reply was lost after it may have "
        "run. not-started: nothing launched because the workspace trust write is uncertain "
        "(see trust). Never retried for you."
    )
    title: Literal["confirmed", "uncertain", "harness-metadata"] | None = None
    input: (
        Literal["confirmed", "uncertain", "not-sent", "not-requested", "launch-argument"] | None
    ) = None
    reason: str | None = None
    detail: str | None = None
    launch_attempt_id: str | None = None


class TrustReceipt(Record):
    """Claude and agy: whether the new worker's exact canonical directory was trusted first."""

    state: Literal["trusted", "applied", "uncertain", "not-checked", "observed-existing"] = Field(
        description="trusted: the provider already trusted exactly this directory, or did by the "
        "time of the write; nothing was written. applied: Harness set this directory's one "
        "trust setting once, then the launch followed. uncertain: the write may have "
        "happened; nothing launched, nothing is retried and the name stays reserved. "
        "not-checked: the launch ran as it did before this step, either because the machine's "
        "Harness profile does not qualify it, or (reason trust-management-repo-subdirectory) "
        "because a repository subdirectory is not eligible for automatic trust, so Claude's "
        "own trust check decides. observed-existing: a git submodule or nested repository, "
        "which Harness never trusts automatically, whose exact stored trust bit Harness "
        "observed true at observed_at; nothing was written and the launch ran unchanged. It "
        "is an observation of the stored bit, not proof that Claude will skip its dialog."
    )
    plan_sha256: str | None = Field(
        default=None, description="Harness's digest of the exact checked directory and setting."
    )
    correlation: str | None = Field(
        default=None, description="The one write attempt's correlation; never reused."
    )
    receipt: str | None = Field(
        default=None, description="Harness's retained receipt for the write, when it has one."
    )
    reason: str | None = Field(
        default=None, description="Harness's reason for uncertainty or for not checking."
    )
    observed_at: str | None = Field(
        default=None, description="When Harness observed the stored bit (observed-existing)."
    )


class RegistrationReceipt(Record):
    state: Literal["registered", "failed", "not-attempted"]
    handle: str | None = None
    reason: str | None = None
    detail: str | None = None


class Started(Record):
    """A created native worker. Creation is never retried for you."""

    address: Thread
    route: Route
    state: Literal["created"]
    launch_attempt_id: str = Field(description="The retained launch journal record.")
    launch: Launch
    name: str = Field(description="The native title the session was given.")
    title: Literal["confirmed", "uncertain", "harness-metadata"] = Field(
        description="uncertain: Codex created the thread but setting its title failed. "
        "harness-metadata: an agy worker; the name is Harness metadata, not a native title."
    )
    input: Literal["confirmed", "uncertain", "not-sent", "not-requested", "launch-argument"]
    after_create_error: str | None = None
    naming: NamingReceipt | None = None
    creation: CreationReceipt | None = None
    registration: RegistrationReceipt | None = None
    trust: TrustReceipt | None = None


class StartPending(Record):
    """A launch whose outcome is not known, or that did not run because its workspace trust
    write is uncertain; a reserved name stays reserved."""

    naming: NamingReceipt
    creation: CreationReceipt
    registration: RegistrationReceipt
    trust: TrustReceipt | None = None
    detail: str


class Stopped(Record):
    address: Thread
    state: Literal["stopped"]


class PermissionsObservation(HarnessObject):
    """Read-only agy pending native permission queue (harness.agy-permissions.v1).
    Folded never approves or denies native permission requests; when Fenric is
    configured and qualified (fenric_availability), requests may include a direct
    authenticated operator URL (resolution: external-operator-channel)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    schema_: str | None = Field(default=None, alias="schema")
    session_id: str | None = None
    generation: str | None = None
    state: str | None = Field(
        default=None,
        description="observed while the owned frontend is live; unavailable otherwise.",
    )
    observed_count: int | None = None
    omitted_count: int | None = None
    requests: list[dict[str, Any]] | None = None
    observed_at: str | None = None
    resolution: str | None = Field(
        default=None,
        description=(
            "unavailable when no external operator channel is active, or "
            "external-operator-channel when Fenric exposes an authenticated URL. "
            "Folded exposes no permission approval or denial tool."
        ),
    )
    reason: str | None = None


class SessionNative(Record):
    state: Any = Field(description=HARNESS + " " + UNKNOWN)
    exists: Any = Field(description=UNKNOWN)
    managed: Any = Field(description=UNKNOWN)
    native_id: Any
    pid: Any
    start_identity: Any
    name: Any
    name_source: Any
    name_observed: Any
    name_observed_at: Any
    permissions: PermissionsObservation | None = Field(
        default=None,
        description="agy only: read-only pending native permission queue "
        "(harness.agy-permissions.v1, resolution unavailable). null for other providers.",
    )


class SessionRow(Record):
    address: Thread
    handle: str
    status: str | None = Field(description="Harness observation status.")
    reason: str | None
    native: SessionNative
    name_matches_handle: bool | None = Field(description=UNKNOWN)
    updated_at: None
    updated_at_source: Literal["unavailable"]


class SessionList(Record):
    sessions: list[SessionRow]
    partial: bool
    truncated: bool
    unsupported_fields: list[str]
    scope: Literal["registered-nexus-participants"]


class Unavailable(Record):
    """Folded's bounded replacement when an observation cannot be returned whole."""

    status: Literal["unavailable"]
    reason: str
    data: dict[str, Any]
    partial: Literal[True]
    truncated: bool


class Diagnostic(HarnessResult):
    address: Thread | None = None
    nexus_id: str | None = None


class TraceRecord(HarnessObject):
    kind: str | None = Field(
        default=None,
        description="Claude user, assistant, queue-operation, queue-remove or queue-dequeue; "
        "Codex user, assistant or user-event.",
    )
    role: str | None = Field(default=None, description="user or assistant.")
    text: str | None = Field(default=None, description="Selected private session text.")
    timestamp: str | None = Field(default=None, description="Native timestamp; null unknown.")
    native_item_id: str | None = None


class TraceData(HarnessObject):
    records: list[TraceRecord] | None = Field(
        default=None, description="Newest records kept; truncated says older ones were cut."
    )
    state: str | None = Field(default=None, description="Claude saved; Codex active/archived.")


class Trace(Diagnostic):
    data: TraceData | None = Field(
        default=None,
        description=HARNESS + " " + "Optional; data may be {} when Harness bounded the reply.",
    )


class SnapshotData(HarnessObject):
    text: str | None = Field(
        default=None, description="Terminal text exactly as captured; never rewritten or marked up."
    )
    style: list[tuple[int, int, str | None, bool]] | None = Field(
        default=None,
        description="Non-default styling runs [start, end, fg, faint]: half-open Unicode "
        "code-point offsets into text, sorted and non-overlapping. fg is the foreground colour "
        "the terminal received: an ANSI colour name (red, brightblack, ...), #rrggbb for a "
        "256-colour value through the terminal palette or a truecolor value, or null for the "
        "default; faint is SGR 2. Raw style facts, never a classification of the text. "
        "null when Folded redacted credential text, since the offsets no longer apply.",
    )
    source: str | None = Field(
        default=None,
        description="native-terminal-log (Claude, partial recent output) or "
        "native-terminal-screen (Codex, explicit allow_attach viewer).",
    )
    lifecycle: dict[str, Any] | None = Field(
        default=None, description="What the capture did: viewer, attach, start or unarchive."
    )


class Snapshot(Diagnostic):
    """Diagnostic evidence for investigating why a session may be stalled, read by an agent
    beside session_trace; never a state, model, settings or context source."""

    data: SnapshotData | None = Field(
        default=None,
        description=HARNESS + " Optional; data may be {} when Harness bounded the reply.",
    )


class DiscoveredSession(HarnessObject):
    session_id: str | None = None
    name: str | None = Field(default=None, description=UNKNOWN)
    cwd: str | None = Field(default=None, description=UNKNOWN)
    state: str | None = Field(
        default=None, description="Claude running/saved or roster state; Codex active/archived."
    )
    updated_at: str | None = Field(default=None, description="Transcript mtime. " + UNKNOWN)
    created_at: str | None = Field(default=None, description=UNKNOWN)
    managed: bool | None = Field(default=None, description=UNKNOWN)
    folded: dict[str, Any] | None = Field(
        default=None,
        description="Folded's annotation: address, registered in this nexus, and its handle.",
    )


class DiscoveryData(HarnessObject):
    sessions: list[DiscoveredSession] | None = None
    next_cursor: str | None = Field(
        default=None, description="Pass back with the identical query; null when complete."
    )
    complete: bool | None = Field(default=None, description="Enumeration reached the end.")
    total_candidates: int | None = None
    total_matched: int | None = Field(default=None, description="Exact only when complete.")
    skipped: dict[str, Any] | None = None
    unsupported_fields: list[str] | None = None


class ActivityObservation(HarnessObject):
    state: str | None = Field(
        default=None,
        description="idle, executing, awaiting_approval (agy) or unknown. idle is a raced "
        "sample, never a promise.",
    )
    native_status: Any = None
    source: str | None = None
    observed_at: str | None = None
    last_activity_at: None = Field(default=None, description="Always null: unqualified.")
    reason: str | None = None
    attention: Any = Field(
        default=None,
        description="needs_input when Harness verified that the session is waiting for its "
        "operator (Claude background sessions); the only value Harness reports. Absent when "
        "Harness did not report it: an older Harness, Codex, an unsupported session or "
        "evidence that did not qualify. Absence never means the session is not waiting. Any "
        "waiting reason is Harness's raw detail. Reported only: it never changes what "
        "delivery, controls or steering allow, and any other value passes through unchanged.",
    )


class ActivityData(HarnessObject):
    identity: dict[str, Any] | None = Field(
        default=None, description="Observed native identity; fields vary by harness."
    )
    storage_disposition: dict[str, Any] | None = None
    activity: ActivityObservation | None = None
    native_waiting_for: Any = Field(
        default=None,
        description="Harness's raw Claude waiting reason after a stable two-read sample (at "
        "most 100 characters), with or without activity.attention; attention is reported only "
        "when it is input needed, permission prompt, sandbox request, worker request or dialog "
        "open. null when absent, malformed, too long or changed between reads; may be absent, "
        "which proves nothing. Folded scrubs credential syntax and controls as in every string. "
        "Raw detail only: no meaning is assigned to any value, and it is never a steering rule.",
    )
    running_versions: dict[str, Any] | None = Field(
        default=None, description="Running versions are never observed; values are null."
    )
    coverage_gaps: list[Any] | None = None
    external_client_race_possible: bool | None = None
    native_job_state: str | None = None
    permissions: PermissionsObservation | None = Field(
        default=None,
        description="agy only: read-only pending native permission queue "
        "(harness.agy-permissions.v1, generation-bound, resolution unavailable). Inspection "
        "only: Folded and Harness never approve or deny native permission requests.",
    )


class Scope(HarnessObject):
    digest: str | None = Field(default=None, description="SHA-256 of the exact ordered targets.")
    requested: int | None = None
    observed: int | None = None
    quiescent: bool | None = Field(
        default=None,
        description="true: every member observed idle in turn; false: one executing; "
        "null: unknown. Never a barrier: other clients may start work at once.",
    )
    observation_started_at: str | None = None
    observation_finished_at: str | None = None
    members: list[dict[str, Any]] | None = Field(
        default=None, description="Each target with state, reason, cleanup and identity."
    )
    coverage_gaps: list[Any] | None = None
    cooperative_lock_state: str | None = None
    external_client_race_possible: bool | None = None


class QuiescenceData(HarnessObject):
    scope: Scope | None = None


class InventoryData(HarnessObject):
    host: dict[str, Any] | None = Field(
        default=None, description="Local hostname, unauthenticated."
    )
    providers: list[dict[str, Any]] | None = Field(
        default=None,
        description="Per provider: namespace, installed (never running) CLI and desktop "
        "versions, completeness and coverage gaps.",
    )
    sessions: list[dict[str, Any]] | None = Field(
        default=None, description="Newest session metadata rows; no cursor."
    )
    complete: bool | None = None
    coverage_gaps: list[Any] | None = None


class ReleaseRow(HarnessObject):
    vendor: str | None = None
    component: str | None = Field(default=None, description="cli, daemon or desktop.")
    source: str | None = None
    retrieved_at: str | None = Field(
        default=None, description="null unless valid release evidence was retrieved."
    )
    release: dict[str, Any] | None = Field(default=None, description="tag, version, published_at.")
    installed: dict[str, Any] | None = None
    running: dict[str, Any] | None = None
    comparison: str | None = Field(
        default=None,
        description="older, equal, newer or unknown: version order only, never update "
        "readiness or preservation.",
    )
    reason: str | None = Field(default=None, description="null only for a complete CLI row.")


class ReleaseData(HarnessObject):
    components: list[ReleaseRow] | None = None


class UpdateObservation(HarnessObject):
    installed_version: str | None = Field(default=None, description="The installed CLI. " + UNKNOWN)
    running_version: str | None = Field(
        default=None,
        description="A running client's version, never filled from the CLI. " + UNKNOWN,
    )
    executable: str | None = None
    source: str | None = None
    observed_at: str | None = None


class UpdateRow(HarnessObject):
    component: str | None = Field(default=None, description="cli; Folded refuses the others.")
    attempted: bool | None = Field(default=None, description="Whether the updater was started.")
    route: dict[str, Any] | None = Field(
        default=None, description="argv the native updater runs (argv[0] is the executable)."
    )
    before: UpdateObservation | None = None
    after: UpdateObservation | None = None
    outcome: str | None = Field(
        default=None, description="planned for a dry run; the native result otherwise."
    )
    version_change: str | None = Field(
        default=None, description="changed, unchanged or unknown: the installed CLI only."
    )
    restoration: str | None = None
    reason: str | None = None


class UpdateBody(HarnessObject):
    vendor: str | None = None
    components: list[str] | None = None
    dry_run: bool | None = None
    rows: list[UpdateRow] | None = None


class UpdateData(HarnessObject):
    update: UpdateBody | None = None


class UpdatePreflightRow(HarnessObject):
    component: str | None = None
    outcome: str | None = None
    argv: list[str] | None = None
    installed_version: str | None = None
    executable: str | None = None
    reason: str | None = Field(default=None, description="The row's own cause when not planned.")


class UpdatePreflight(HarnessObject):
    """The real update's own dry run, compacted: the route it compared and what was
    installed before."""

    status: str | None = None
    reason: str | None = None
    rows: list[UpdatePreflightRow] | None = None


class PlanData(HarnessObject):
    execution: dict[str, Any] | None = Field(
        default=None, description="Always {supported: false}: Folded applies nothing."
    )
    session_coverage: str | None = None
    steps: list[str] | None = None
    components: list[ReleaseRow] | None = None
    scope: Scope | None = Field(default=None, description="Present only with a scope.")


class Discovery(HarnessResult):
    data: DiscoveryData | None = Field(default=None, description=HARNESS)
    scope: Literal["native-discovery"]
    nexus_id: str
    machine_id: str
    harness: HarnessName


class Control(HarnessResult):
    operation: str
    address: Thread | None = Field(default=None, description="Absent on a lost reply.")
    nexus_id: str | None = None


class ContextObservation(HarnessObject):
    used_tokens: int | None = Field(
        default=None,
        description="Codex: recent native token_count. Claude: input + cache-creation + "
        "cache-read tokens of the latest main-thread response's request. null unknown.",
    )
    capacity_tokens: int | None = Field(
        default=None, description="null when no durable source gives it (always for Claude)."
    )
    model: str | None = None
    turn_id: str | None = Field(default=None, description="Native turn or Claude record uuid.")
    units: str | None = None
    source: str | None = Field(
        default=None, description="Codex native rollout; Claude native-transcript-usage."
    )
    observed_at: str | None = Field(default=None, description="Native time, not request time.")
    estimation: str | None = Field(
        default=None, description="Claude native-request-input-tokens; never whole occupancy."
    )
    freshness: str | None = Field(
        default=None,
        description="Claude last-response, compacted-since or unknown; Codex also "
        "model-changed or model-unverified.",
    )
    cumulative_usage: Any = Field(default=None, description="Billed totals, not occupancy.")


class ContextData(HarnessObject):
    context: ContextObservation | None = None


class SettingsData(HarnessObject):
    observed: dict[str, Any] | None = Field(
        default=None, description="Observed model and effort; null values are unknown."
    )
    source: str | None = None
    effect_scope: str | None = Field(
        default=None,
        description="session_defaults (Codex) or last_response (Claude): a later change "
        "is not visible.",
    )
    freshness: str | None = None
    observed_at: str | None = None


class Compaction(HarnessObject):
    attempted: bool | None = None
    acknowledged: bool | None = Field(default=None, description="null unknown.")
    turn_id: str | None = None
    item_id: str | None = None
    boundary_id: str | None = Field(default=None, description="Claude or agy compaction boundary.")
    source: str | None = None
    native_status: Any = None
    terminal: str | None = Field(
        default=None,
        description="completed is the only success; failed or interrupted are observed "
        "failures; unknown needs reconciliation with session_compact_status.",
    )


class CompactData(HarnessObject):
    compaction: Compaction | None = None
    lifecycle: dict[str, Any] | None = Field(
        default=None,
        description="Frontend steps; unsubmitted_input true means /compact was typed but not "
        "submitted and the session's input line needs reconciling.",
    )


class ContextUsage(Control):
    data: ContextData | None = Field(default=None, description=HARNESS)


class SettingsRead(Control):
    data: SettingsData | None = Field(default=None, description=HARNESS)


class SettingsUpdate(Control):
    data: dict[str, Any] | None = Field(
        default=None,
        description=HARNESS + " Codex: requested values, applied, acknowledged, no_op, "
        "readback and protected_settings_comparisons. agy: model, effort and/or session-local "
        'execution_mode "auto" with native readback. Claude: unavailable, nothing changed.',
    )


class SessionCancel(Control):
    data: dict[str, Any] | None = Field(
        default=None,
        description=HARNESS
        + " agy active-turn cancellation; pending native permission callbacks are answered "
        "cancelled only, never allow or deny.",
    )


class Compact(Control):
    data: CompactData | None = Field(default=None, description=HARNESS)


class Member(Record):
    address: Thread
    handle: str
    managed: bool


class EvidenceResult(HarnessResult):
    operation: str
    machine_id: str
    nexus_id: str
    address: Thread | None = None
    handle: str | None = None
    members: list[Member] | None = None
    consumer_process: dict[str, Any] | None = None


class Activity(EvidenceResult):
    data: ActivityData | None = Field(default=None, description=HARNESS)


class Quiescence(EvidenceResult):
    data: QuiescenceData | None = Field(default=None, description=HARNESS)


class Inventory(EvidenceResult):
    data: InventoryData | None = Field(default=None, description=HARNESS)


class ReleaseCheck(EvidenceResult):
    data: ReleaseData | None = Field(default=None, description=HARNESS)


class ProviderUpdate(EvidenceResult):
    harness: HarnessName | None = None
    data: UpdateData | None = Field(default=None, description=HARNESS)
    preflight: UpdatePreflight | None = Field(
        default=None, description="Present on a real update: its own dry run."
    )
    executable_matches: bool | None = Field(
        default=None, description="A dry run's route compared with expected_executable."
    )
    attempted_any: bool | None = Field(
        default=None, description="Present only on a cut reply: whether an updater started."
    )


class MaintenancePlan(EvidenceResult):
    data: PlanData | None = Field(default=None, description=HARNESS)


class NameSync(Record):
    address: Address | None = Field(default=None, description="Absent on a lost reply.")
    handle: str | None = None
    native_name: NativeName


def result(name: str, *success: type[BaseModel]) -> type[RootModel]:
    """One tool's published output: any success arm, or a Refusal with isError: true."""
    arms = (*success, Refusal)
    union = arms[0]
    for arm in arms[1:]:
        union = union | arm
    return type(
        name,
        (RootModel[union],),
        {"model_config": ConfigDict(json_schema_extra={"type": "object"})},
    )


# One published output per tool family. The refusal arm is always last.
NexusesResult = result("NexusesResult", Nexuses)
NexusResult = result("NexusResult", NexusInfo)
NexusLabelResult = result("NexusLabelResult", NexusLabel)
NexusStorageResult = result("NexusStorageResult", NexusStorage)
OutboxReconciliationResult = result("OutboxReconciliationResult", OutboxReconciliation)
MachineStorageResult = result("MachineStorageResult", MachineStorage)
MachineRetentionResult = result("MachineRetentionResult", MachineRetention)
DeletedMessagesResult = result("DeletedMessagesResult", DeletedMessages)
MessageRetentionResult = result("MessageRetentionResult", MessageRetention)
EvolveResult = result("EvolveResult", Evolve)
EndpointResult = result("EndpointResult", Endpoint)
RegisteredResult = result("RegisteredResult", Registered)
ParticipantsResult = result("ParticipantsResult", Participants, Endpoint)
SessionListResult = result("SessionListResult", SessionList, Unavailable)
TraceResult = result("TraceResult", Unavailable, Trace)
SnapshotResult = result("SnapshotResult", Unavailable, Snapshot)
DiscoveryResult = result("DiscoveryResult", Discovery)
ContextUsageResult = result("ContextUsageResult", ContextUsage)
SettingsReadResult = result("SettingsReadResult", SettingsRead)
SettingsUpdateResult = result("SettingsUpdateResult", SettingsUpdate)
SessionCancelResult = result("SessionCancelResult", SessionCancel)
CompactResult = result("CompactResult", Compact)
ActivityResult = result("ActivityResult", Activity)
QuiescenceResult = result("QuiescenceResult", Quiescence)
InventoryResult = result("InventoryResult", Inventory)
ReleaseCheckResult = result("ReleaseCheckResult", ReleaseCheck)
MaintenancePlanResult = result("MaintenancePlanResult", MaintenancePlan)
ProviderUpdateResult = result("ProviderUpdateResult", ProviderUpdate)
NameSyncResult = result("NameSyncResult", NameSync)
MessageLimitsResult = result("MessageLimitsResult", MessageLimits)
PreparedResult = result("PreparedResult", Prepared)
AttachmentListResult = result("AttachmentListResult", AttachmentList)
AttachmentResult = result("AttachmentResult", AttachmentPayload)
StatusResult = result("StatusResult", MessageStatus)
MessagesResult = result("MessagesResult", Messages)
RoomResult = result("RoomResult", Room)
RoomsResult = result("RoomsResult", Rooms, Members)
MembersResult = result("MembersResult", Members)
TopicsResult = result("TopicsResult", Topics)
EventsStatusResult = result("EventsStatusResult", EventsStatus)
GuideResult = result("GuideResult", FoldedGuide, HarnessGuide)
OperatorGuideResult = result("OperatorGuideResult", OperatorGuide)
WorkersResult = result("WorkersResult", Workers)
StartedResult = result("StartedResult", Started, StartPending)
StoppedResult = result("StoppedResult", Stopped)
