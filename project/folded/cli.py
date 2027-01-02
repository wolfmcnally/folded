"""The isolated folded CLI: one server and direct per-nexus messaging clients."""

from __future__ import annotations

import argparse
import base64
import getpass
import json
import math
import mimetypes
import sys
import time
from collections.abc import Sequence
from contextlib import nullcontext
from hashlib import sha256
from importlib.resources import files
from pathlib import Path

from folded.client import Client, RpcUnavailable, rpc
from folded.machine import DEFAULT_PORT, Machine, server_url
from folded.model import (
    COMPONENTS,
    HARNESSES,
    UPDATABLE_HARNESSES,
    DeliveryError,
    Envelope,
    MessageTooLarge,
    identifier,
)

EVIDENCE_ACTIONS = {
    ("session", "activity"): "session.activity",
    ("session", "quiescence"): "session.quiescence",
    ("machine", "inventory"): "machine.inventory",
    ("maintenance", "release-check"): "maintenance.release_check",
    ("maintenance", "plan"): "maintenance.plan",
}
CONTROL_ACTIONS = {
    "context-usage": "context_usage",
    "settings-read": "settings_read",
    "settings-update": "settings_update",
    "compact": "compact",
    "compact-status": "compact_status",
}


def _value(text: str):
    if text.startswith("{"):
        try:
            value = json.loads(text)
        except ValueError as exc:
            raise argparse.ArgumentTypeError("Expected a JSON address or handle") from exc
        if not isinstance(value, dict):
            raise argparse.ArgumentTypeError("Expected a JSON object")
        return value
    return text


def _common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--state",
        type=Path,
        default=argparse.SUPPRESS,
        help="Explicit initialized new machine directory",
    )
    parser.add_argument(
        "--nexus",
        default=argparse.SUPPRESS,
        help="Destination NexusID; labels never select identity",
    )


def _room(parser: argparse.ArgumentParser, *, destination: bool = False) -> None:
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--room-name")
    group.add_argument("--room-id")
    if destination:
        group.add_argument("--to", type=_value)


def _selector(args: argparse.Namespace):
    if getattr(args, "room_id", None) is not None:
        return {"room_id": args.room_id}
    if getattr(args, "room_name", None) is not None:
        return {"room": args.room_name}
    return args.to


def _export_plugin(output: Path, url: str) -> dict:
    if url.endswith("/mcp"):
        url = url[:-4]
    url = server_url(url) + "/mcp"
    output = output.resolve()
    try:
        output.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise DeliveryError(
            "already-exists", "Plugin export refuses an existing directory"
        ) from exc
    source = files("folded").joinpath("plugin_assets")
    for name in ["plugin.json", "mcp.json", "README.md"]:
        text = source.joinpath(name).read_text(encoding="utf-8")
        if name == "mcp.json":
            value = json.loads(text)
            value["mcpServers"]["folded-space"]["url"] = url
            text = json.dumps(value, ensure_ascii=False, indent=2) + "\n"
        (output / name).write_text(text)
    return {"plugin": "FoldedSpace", "server": "folded-space", "path": str(output), "url": url}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="folded",
        description="Trusted message delivery between coding-agent sessions and coordinators.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Agents: start with `folded guide`. It explains the CLI, the MCP server and the\n"
            "equivalent JSON RPC. `folded guide harness --state DIR` prints the guide of the\n"
            "Harness adapter this machine actually runs.\n\n"
            f"One `folded serve` per machine serves, by default on http://127.0.0.1:{DEFAULT_PORT}:\n"
            '  POST /rpc   JSON {"operation", "arguments", "nexus_id"} -> {"result"} or {"error"}\n'
            "  /mcp        Streamable HTTP MCP server folded-space (tools and MCP Events)\n"
            "  GET /health machine identity\n"
            "Run `folded <command> --help` for each command."
        ),
    )
    parser.add_argument("--state", type=Path, help="Explicit new machine directory")
    parser.add_argument("--nexus", help="Destination NexusID")
    commands = parser.add_subparsers(dest="command")

    def command(name: str, help: str = "") -> argparse.ArgumentParser:
        child = commands.add_parser(name, help=help)
        _common(child)
        return child

    guide = command("guide", "Agent guidance for Folded's CLI/MCP/RPC, or the pinned Harness")
    guide.add_argument("topic", nargs="?", choices=["folded", "harness"], default="folded")
    guide.add_argument("--machine-id", help="Read another joined machine's Harness guide")
    command("init", "Initialize a new isolated machine directory")
    serve = command("serve", "Run the unified machine server in the foreground")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    serve.add_argument("--advertise", help="Reachable server origin; HTTPS outside loopback")
    serve.add_argument("--cert", type=Path)
    serve.add_argument("--key", type=Path)
    serve.add_argument(
        "--log-dir",
        type=Path,
        help="Directory for rotating, age- and size-bounded daemon stdout/stderr logs",
    )
    serve.add_argument(
        "--log-max-bytes",
        type=int,
        help="Aggregate byte limit for --log-dir (default 200000000)",
    )
    serve.add_argument(
        "--log-max-age-days",
        type=int,
        help="Age limit in days for logs in --log-dir (default 30)",
    )
    serve.add_argument(
        "--log-rotate-bytes",
        type=int,
        help="Per-stream active log rotation threshold in bytes",
    )
    plugin = command(
        "plugin", "Export a fresh FoldedSpace plugin bundle; does not install or deploy"
    )
    plugin.add_argument("--output", type=Path, required=True)
    plugin.add_argument("--url", default=f"http://127.0.0.1:{DEFAULT_PORT}")
    nexus = command("nexus").add_subparsers(dest="action", required=True)
    for action in ["create", "list", "join", "rename", "evolve", "storage"]:
        child = nexus.add_parser(action)
        _common(child)
        if action in {"create", "rename"}:
            child.add_argument("name")
        if action == "join":
            child.add_argument("--url", required=True)
    coordinator = command("coordinator", "Create or re-register a stable coordinator endpoint")
    coordinator.add_argument("handle")
    coordinator.add_argument("--endpoint-id")
    register = command("register", "Register an exact native address; Codex management is observed")
    register.add_argument("--address", type=_value, required=True)
    register.add_argument("--handle", required=True)
    register.add_argument("--cwd", required=True)
    register.add_argument("--app-server-endpoint")
    command("lookup").add_argument("value", type=_value)
    rename = command("rename")
    rename.add_argument("--address", type=_value, required=True)
    rename.add_argument("handle")
    command("participants")
    command("mark-unmanaged", "Record known Codex management loss").add_argument(
        "--address", type=_value, required=True
    )
    room = command("room").add_subparsers(dest="action", required=True)
    for action in ["create", "list", "members", "subscribe", "unsubscribe"]:
        child = room.add_parser(action)
        _common(child)
        if action == "create":
            child.add_argument("name")
        if action in {"members", "subscribe", "unsubscribe"}:
            _room(child)
        if action in {"subscribe", "unsubscribe"}:
            child.add_argument("--address", type=_value, required=True)
    send = command("send", "Prepare once, retain exact bytes, then submit")
    send.add_argument("body")
    limits = command("message-limits", "Check the UTF-8 budget before composing a message")
    for delivery in (send, limits):
        delivery.add_argument("--from", dest="sender", type=_value, required=True)
        _room(delivery, destination=True)
        delivery.add_argument("--topic")
        delivery.add_argument("--reply-to")
        delivery.add_argument(
            "--attach",
            action="append",
            type=Path,
            dest="attachments",
            help="Attach a binary file (repeatable; up to 10 files, 2 MiB each, 8 MiB total)",
        )
        delivery.add_argument(
            "--media-type",
            action="append",
            dest="media_types",
            help="Optional explicit MIME type matching each --attach in order",
        )
    attachment_cmd = command(
        "attachment", "List attachment metadata or retrieve exact binary bytes"
    ).add_subparsers(dest="action", required=True)
    att_list = attachment_cmd.add_parser("list", help="List attachment metadata without blob bytes")
    _common(att_list)
    att_list.add_argument("message_id")
    att_list.add_argument("--as", dest="requester", type=_value, required=True)
    att_get = attachment_cmd.add_parser("get", help="Retrieve one binary attachment")
    _common(att_get)
    att_get.add_argument("message_id")
    att_get.add_argument("--index", type=int, required=True)
    att_get.add_argument("--as", dest="requester", type=_value, required=True)
    att_get.add_argument("--output", type=Path, help="Write exact raw bytes to this file")
    reply = command("reply")
    reply.add_argument("message_id")
    reply.add_argument("--from", dest="sender", type=_value, required=True)
    reply.add_argument("body")
    for name in ["retry", "status", "withdraw"]:
        command(name).add_argument("message_id")
    messages_cmd = command(
        "messages", "Permanent message deletion and rolling time/space retention"
    ).add_subparsers(dest="action", required=True)
    msg_delete = messages_cmd.add_parser(
        "delete",
        help="Permanently delete messages before a cutoff and/or down to a disk-space byte limit",
    )
    _common(msg_delete)
    msg_delete.add_argument(
        "--before", help="UTC date (YYYY-MM-DD) or ISO-8601 timestamp with offset"
    )
    msg_delete.add_argument(
        "--max-bytes", type=int, help="Maximum on-disk nexus occupancy in bytes after reclamation"
    )
    msg_retention = messages_cmd.add_parser(
        "retention", help="Read, configure or disable daily rolling age/space permanent deletion"
    )
    _common(msg_retention)
    days_group = msg_retention.add_mutually_exclusive_group()
    days_group.add_argument("--days", type=int, help="Delete messages older than this many days")
    days_group.add_argument(
        "--clear-days", action="store_true", help="Remove only the rolling age limit"
    )
    bytes_group = msg_retention.add_mutually_exclusive_group()
    bytes_group.add_argument(
        "--max-bytes", type=int, help="Keep nexus on-disk occupancy at or below this many bytes"
    )
    bytes_group.add_argument(
        "--clear-max-bytes", action="store_true", help="Remove only the rolling space limit"
    )
    msg_retention.add_argument(
        "--disable", action="store_true", help="Disable both rolling age and space limits"
    )
    history = command("history")
    _room(history, destination=True)
    history.add_argument("--topic")
    history.add_argument("--prefix", action="store_true")
    history.add_argument("--after")
    history.add_argument("--limit", type=int, default=100)
    _room(command("topics"))
    inbox = command("inbox")
    inbox.add_argument("--address", type=_value, required=True)
    inbox.add_argument("--limit", type=int, default=100)
    wait = command(
        "wait",
        "Block until pending mail arrives in a coordinator inbox (wake signal only; "
        "does not read bodies or acknowledge)",
    )
    wait.add_argument("--endpoint", required=True, help="Coordinator endpoint_id UUID")
    wait.add_argument(
        "--url",
        default=None,
        help=f"Folded server origin (default http://127.0.0.1:{DEFAULT_PORT} unless --state given)",
    )
    wait.add_argument(
        "--timeout",
        type=float,
        default=0.0,
        help="Total seconds to wait (0 for unbounded default, or 0.1..86400)",
    )
    ack = command("acknowledge")
    ack.add_argument("message_id")
    ack.add_argument("--address", type=_value, required=True)
    webhook = command(
        "webhook",
        "Manage durable local operator-configured coordinator webhooks (e.g. Grok Bots); "
        "secrets stay in private local event state and are never sent over RPC or MCP",
    ).add_subparsers(dest="action", required=True)
    wh_add = webhook.add_parser("add", help="Register or update a durable coordinator webhook")
    _common(wh_add)
    wh_add.add_argument("--endpoint", required=True, help="Coordinator endpoint_id UUID")
    wh_add.add_argument(
        "--url",
        default=None,
        help="Public HTTPS webhook trigger URL (omit with --secret-prompt to enter masked)",
    )
    secret_src = wh_add.add_mutually_exclusive_group(required=True)
    secret_src.add_argument(
        "--secret-file",
        type=Path,
        help="Private (0600) file containing the signing secret or bearer token",
    )
    secret_src.add_argument(
        "--secret-stdin",
        action="store_true",
        help="Read the signing secret or bearer token from stdin",
    )
    secret_src.add_argument(
        "--secret-prompt",
        action="store_true",
        help="Prompt interactively with masked input for key (and URL if --url is omitted)",
    )
    wh_add.add_argument(
        "--auth",
        choices=["standard-webhooks", "bearer"],
        default="standard-webhooks",
        help="Signing/auth mode (default: standard-webhooks with whsec_... HMAC-SHA256)",
    )
    wh_add.add_argument("--topic-prefix", default=None, help="Optional topic prefix filter")
    wh_add.add_argument("--label", default=None, help="Optional non-secret operator label")
    wh_add.add_argument(
        "--remind-after",
        type=int,
        default=None,
        help="Opt-in seconds (60..86400) before re-waking on unacknowledged inbox mail",
    )
    wh_add.add_argument(
        "--max-reminders",
        type=int,
        default=None,
        help="Max reminder re-wakes per unacked message (1..20, default 3; needs --remind-after)",
    )
    wh_list = webhook.add_parser("list", help="List operator webhooks (non-secret view)")
    _common(wh_list)
    wh_update = webhook.add_parser(
        "update",
        help="Update stale-unacked reminders on an operator webhook without re-entering secrets",
    )
    _common(wh_update)
    wh_update.add_argument("subscription_id", help="Operator webhook ID (wh_...)")
    wh_rem_group = wh_update.add_mutually_exclusive_group(required=True)
    wh_rem_group.add_argument(
        "--remind-after",
        type=int,
        default=None,
        help="Enable/set reminder interval in seconds (60..86400)",
    )
    wh_rem_group.add_argument(
        "--disable-reminders",
        action="store_true",
        help="Disable stale-unacked reminder re-wakes",
    )
    wh_update.add_argument(
        "--max-reminders",
        type=int,
        default=None,
        help="Max reminder re-wakes per unacknowledged message (1..20, default 3)",
    )
    wh_resume = webhook.add_parser(
        "resume", help="Re-activate a held operator webhook without re-entering its secret"
    )
    _common(wh_resume)
    wh_resume.add_argument("subscription_id", help="Operator webhook ID (wh_...)")
    wh_remove = webhook.add_parser("remove", help="Retire an operator webhook and scrub secrets")
    _common(wh_remove)
    wh_remove.add_argument("subscription_id", help="Operator webhook ID (wh_...)")
    doctor_cmd = command(
        "doctor",
        "Read-only local readiness check (server health, harness.json hashes, events, MCP configs)",
    )
    doctor_cmd.add_argument(
        "--url",
        default=None,
        help=f"Loopback or server URL to probe (default http://127.0.0.1:{DEFAULT_PORT})",
    )
    onboard_cmd = command(
        "onboard",
        "Print copy-pasteable, non-secret MCP and agent-onboarding snippets, or preview/apply "
        "opt-in reversible local harness MCP config changes",
    )
    onboard_cmd.add_argument(
        "--url",
        default=None,
        help="Override MCP origin URL (defaults to this machine's configured server_url)",
    )
    onboard_cmd.add_argument("--factotum-handle", default=None, help="Optional factotum handle")
    onboard_cmd.add_argument(
        "--factotum-endpoint", default=None, help="Optional factotum endpoint_id UUID"
    )
    local_mcp_mode = onboard_cmd.add_mutually_exclusive_group()
    local_mcp_mode.add_argument(
        "--install-local",
        action="store_true",
        help="Preview (or with --apply, install) folded-space in local harness MCP configs",
    )
    local_mcp_mode.add_argument(
        "--uninstall-local",
        action="store_true",
        help="Preview (or with --apply, remove) only folded-space from local harness MCP configs",
    )
    onboard_cmd.add_argument(
        "--clients",
        default=None,
        help="Comma-separated local MCP clients (claude,codex,agy,grok); default detected only",
    )
    onboard_cmd.add_argument(
        "--apply",
        action="store_true",
        help="Write planned local MCP config changes (requires confirmation or --yes)",
    )
    onboard_cmd.add_argument(
        "--yes",
        action="store_true",
        help="Confirm --apply non-interactively after reviewing preview",
    )
    harness_cmd = command(
        "harness",
        "Manage hash-pinned Harness profiles (preview by default; explicit qualification)",
    ).add_subparsers(dest="action", required=True)
    h_pin = harness_cmd.add_parser(
        "pin",
        help="Generate (preview by default) or atomically write a hash-pinned harness.json",
    )
    _common(h_pin)
    h_pin.add_argument(
        "--harness-repo",
        type=Path,
        required=True,
        help="Path to local Harness checkout root (or its project/ directory)",
    )
    h_pin.add_argument(
        "--qualify",
        action="append",
        default=None,
        help="Explicitly qualify vendor operations: VENDOR=op1,op2 (repeatable)",
    )
    h_pin.add_argument(
        "--qualify-feature",
        action="append",
        default=None,
        help="Explicitly qualify vendor features: VENDOR=feat1,feat2 (repeatable)",
    )
    h_pin.add_argument(
        "--preserve-qualification",
        action="store_true",
        help="Explicitly carry forward qualified_operations/features from existing harness.json",
    )
    h_pin.add_argument(
        "--apply",
        action="store_true",
        help="Write harness.json atomically with backup (requires confirmation or --yes)",
    )
    h_pin.add_argument(
        "--yes",
        action="store_true",
        help="Confirm --apply non-interactively after reviewing preview",
    )
    op_guide_cmd = command(
        "operator-guide",
        "Manage explicitly published machine/nexus constitutional files and project roots "
        "(preview by default; read-only over MCP)",
    ).add_subparsers(dest="action", required=True)
    og_set = op_guide_cmd.add_parser(
        "set",
        help="Preview (default) or save machine/nexus constitutional files and project roots",
    )
    _common(og_set)
    og_set.add_argument(
        "--file",
        action="append",
        dest="snapshot_files",
        default=None,
        help="Copy UTF-8 snapshot file ([LABEL=]PATH; repeatable)",
    )
    og_set.add_argument(
        "--live-file",
        action="append",
        dest="live_files",
        default=None,
        help="Pin canonical regular file for live reads ([LABEL=]PATH; repeatable)",
    )
    og_set.add_argument(
        "--project-root",
        action="append",
        dest="project_roots",
        default=None,
        help="Allowlist a project root dir for scoped constitutional reads (repeatable)",
    )
    og_set.add_argument(
        "--project-filename",
        action="append",
        dest="project_filenames",
        default=None,
        help="Override allowed constitutional filenames inside project_roots (repeatable)",
    )
    og_set.add_argument(
        "--apply",
        action="store_true",
        help="Write 0600 operator_guide config atomically with backup (confirm or --yes)",
    )
    og_set.add_argument(
        "--yes",
        action="store_true",
        help="Confirm --apply non-interactively after reviewing preview",
    )
    og_show = op_guide_cmd.add_parser(
        "show",
        help="Read published operator guidance (local or routed to a remote machine_id)",
    )
    _common(og_show)
    og_show.add_argument("--machine-id", default=None, help="Optional target MachineID")
    og_show.add_argument("--cwd", default=None, help="Optional project directory path")
    og_show.add_argument(
        "--scope",
        choices=["all", "machine", "nexus", "project"],
        default="all",
        help="Guidance scope to read (default: all)",
    )
    og_show.add_argument("--max-bytes", type=int, default=65536)
    og_clear = op_guide_cmd.add_parser(
        "clear",
        help="Preview (default) or reversibly clear machine/nexus operator guide config",
    )
    _common(og_clear)
    og_clear.add_argument(
        "--apply",
        action="store_true",
        help="Remove config after creating 0600 backup (requires confirmation or --yes)",
    )
    og_clear.add_argument(
        "--yes",
        action="store_true",
        help="Confirm --apply non-interactively after reviewing preview",
    )
    session = command(
        "session", "Bounded registered-session diagnostics; snapshot attach is explicit"
    ).add_subparsers(dest="action", required=True)
    for action in ["list", "trace", "snapshot"]:
        child = session.add_parser(action)
        _common(child)
        child.add_argument("--max-bytes", type=int, default=32768)
        if action != "snapshot":
            child.add_argument("--limit", type=int, default=100)
        if action == "list":
            child.add_argument("--query", default="")
            child.add_argument(
                "--sort", choices=["handle", "session_id", "machine_id"], default="handle"
            )
            child.add_argument("--descending", action="store_true")
        else:
            child.add_argument("participant", type=_value)
        if action == "snapshot":
            child.add_argument(
                "--allow-attach",
                action="store_true",
                help="Permit qualified no-input Codex viewer; same UUID may reload",
            )
            child.add_argument("--rows", type=int, default=40)
            child.add_argument("--cols", type=int, default=132)
    discover = session.add_parser(
        "discover",
        help="Enumerate native sessions on one machine via Harness, registered or not; read-only",
    )
    _common(discover)
    discover.add_argument("--harness", choices=list(HARNESSES), required=True)
    discover.add_argument("--machine-id", help="Destination machine; default this machine")
    scope = discover.add_mutually_exclusive_group()
    scope.add_argument("--query", help="Literal case-folded match over id, name and cwd")
    scope.add_argument(
        "--here",
        action="store_true",
        help="Query this directory; substring, so subdirectories and prefixed siblings match",
    )
    discover.add_argument(
        "--all", action="store_true", help="List everything when no query or filter is given"
    )
    discover.add_argument(
        "--native-state", help="Exact native state filter, e.g. running, saved, active"
    )
    discover.add_argument(
        "--sort", choices=["updated_at", "created_at", "name", "cwd", "session_id"]
    )
    discover.add_argument("--descending", action="store_true", default=None)
    discover.add_argument("--since", help="ISO-8601 with offset; inclusive on updated_at")
    discover.add_argument("--until", help="ISO-8601 with offset; inclusive on updated_at")
    discover.add_argument("--cursor", help="Opaque next_cursor from the same query")
    discover.add_argument("--limit", type=int)
    discover.add_argument("--max-bytes", type=int)
    discover.add_argument("--timeout-seconds", type=float)
    for action, text in (
        ("context-usage", "Context occupancy/capacity of a registered session; not evidence"),
        ("settings-read", "Model/effort defaults of a registered session"),
        ("settings-update", "Change an idle registered session's model/effort once; no retry"),
        ("compact", "Compact once; success only when data.compaction.terminal is completed"),
        ("compact-status", "Reconcile one earlier compaction; late Claude checks stay unknown"),
    ):
        child = session.add_parser(action, help=text)
        _common(child)
        child.add_argument("participant", type=_value)
        child.add_argument(
            "--allow-interactive",
            action="store_true",
            default=None,
            help="Claude only: permit the temporary native frontend and command input",
        )
        child.add_argument(
            "--timeout-seconds", type=float, help="Up to 120 for compact, 25 otherwise"
        )
        child.add_argument("--max-bytes", type=int)
        if action == "settings-update":
            child.add_argument(
                "--model", help="Codex catalog id, exact Claude label, agy id or grok id"
            )
            child.add_argument("--effort")
            child.add_argument(
                "--execution-mode",
                choices=["auto"],
                help="agy only: session-local Auto mode with native readback",
            )
        if action == "compact-status":
            child.add_argument("--turn-id", help="Codex compaction turn id")
            child.add_argument("--item-id", help="Codex compaction item id")
            child.add_argument("--boundary-id", help="Claude, agy or grok compaction boundary id")
    cancel_turn = session.add_parser(
        "cancel",
        help="agy/grok only: cancel active turn and pending permission callbacks without closing",
    )
    _common(cancel_turn)
    cancel_turn.add_argument("participant", type=_value)
    cancel_turn.add_argument("--timeout-seconds", type=float, help="0.1..25 (default 10)")
    cancel_turn.add_argument("--max-bytes", type=int)
    name_sync = session.add_parser(
        "name-sync", help="Set a registered session's native name to its handle once; no retry"
    )
    _common(name_sync)
    name_sync.add_argument("participant", type=_value)
    name_sync.add_argument("--timeout-seconds", type=float, help="Up to 25 (default 10)")
    activity = session.add_parser(
        "activity",
        help="Sample one registered session's native activity; unknown stays unknown; "
        "Needs Input is reported, never a steering rule",
    )
    _common(activity)
    activity.add_argument("participant", type=_value)
    quiescence = session.add_parser(
        "quiescence",
        help="Sample 1..50 registered sessions on one machine; never a barrier, no drain",
    )
    _common(quiescence)
    members = quiescence.add_mutually_exclusive_group(required=True)
    members.add_argument("--participant", action="append", type=_value, dest="participants")
    members.add_argument("--registered", action="store_true", default=None)
    quiescence.add_argument("--machine-id", help="With --registered; default this machine")
    machine_command = command(
        "machine", "Read-only machine evidence from its pinned Harness"
    ).add_subparsers(dest="action", required=True)
    inventory = machine_command.add_parser(
        "inventory", help="Installed providers, namespaces and newest sessions; no cursor"
    )
    _common(inventory)
    inventory.add_argument("--machine-id", help="Destination machine; default this machine")
    inventory.add_argument("--harness", choices=list(HARNESSES))
    inventory.add_argument("--limit", type=int)
    m_storage = machine_command.add_parser(
        "storage", help="Report machine.sqlite and managed daemon log disk usage"
    )
    _common(m_storage)
    m_storage.add_argument("--machine-id", help="Destination machine; default this machine")
    m_retention = machine_command.add_parser(
        "retention", help="Read, configure, disable or purge disposable machine.sqlite records"
    )
    _common(m_retention)
    m_retention.add_argument("--machine-id", help="Destination machine; default this machine")
    m_days_group = m_retention.add_mutually_exclusive_group()
    m_days_group.add_argument("--days", type=int, help="Retain disposable records this many days")
    m_days_group.add_argument("--clear-days", action="store_true", help="Disable age limit")
    m_bytes_group = m_retention.add_mutually_exclusive_group()
    m_bytes_group.add_argument(
        "--max-bytes", type=int, help="Cap machine.sqlite occupancy in bytes"
    )
    m_bytes_group.add_argument("--clear-max-bytes", action="store_true", help="Disable byte limit")
    m_retention.add_argument("--disable", action="store_true", help="Disable both machine limits")
    m_retention.add_argument(
        "--purge", action="store_true", help="Run disposable machine.sqlite cleanup immediately"
    )
    maintenance = command(
        "maintenance", "Release evidence, nonexecuting plans and one provider CLI update"
    ).add_subparsers(dest="action", required=True)
    maintenance_evidence = []
    for action, text in (
        ("release-check", "Compare installed versions with the public release feed, once"),
        ("plan", "Nonexecuting plan: release evidence and an optional sampled scope"),
    ):
        child = maintenance.add_parser(action, help=text)
        _common(child)
        child.add_argument("--machine-id", help="Destination machine; default this machine")
        child.add_argument("--harness", choices=list(HARNESSES))
        child.add_argument(
            "--component", action="append", choices=list(COMPONENTS), dest="components"
        )
        if action == "plan":
            scope = child.add_mutually_exclusive_group()
            scope.add_argument("--participant", action="append", type=_value, dest="participants")
            scope.add_argument("--registered", action="store_true", default=None)
        maintenance_evidence.append(child)
    for child in (activity, quiescence, inventory, *maintenance_evidence):
        child.add_argument("--timeout-seconds", type=float, help="0.1..25 (default 10)")
        child.add_argument("--max-bytes", type=int)
    update = maintenance.add_parser(
        "update",
        help="Update one provider's installed CLI once, or dry-run it; daemon and desktop refuse",
    )
    _common(update)
    update.add_argument("--machine-id", required=True, help="The exact machine to update")
    update.add_argument("--harness", choices=list(UPDATABLE_HARNESSES), required=True)
    update.add_argument(
        "--dry-run",
        action="store_true",
        default=False,
        help="Read local metadata only and change nothing; may combine with --expected-executable",
    )
    update.add_argument(
        "--expected-executable",
        help="Absolute route argv[0] a dry run reported; required for a real update",
    )
    update.add_argument(
        "--timeout-seconds", type=float, help="Dry run 0.1..25; real update 0.1..600 (default 600)"
    )
    update.add_argument("--max-bytes", type=int)
    events_cmd = command("events", "Coordinator wake-event diagnostics").add_subparsers(
        dest="action", required=True
    )
    _common(
        events_cmd.add_parser("status", help="Show coordinator wake subscriptions and attempts")
    )
    worker = command("worker").add_subparsers(dest="action", required=True)
    for action in ["start", "stop", "list"]:
        child = worker.add_parser(action)
        _common(child)
        if action in {"start", "list"}:
            child.add_argument("--machine-id")
        if action == "start":
            child.add_argument("--harness", choices=list(HARNESSES), required=True)
            child.add_argument("--cwd", required=True)
            child.add_argument("--app-server-endpoint")
            child.add_argument("--prompt", default="Wait for messages.")
            settings = child.add_argument_group(
                "Launch settings",
                "model and effort are required for claude, codex, agy and grok; no provider "
                "default is "
                "used. Codex effective values must match its thread/start reply or the new thread "
                "is refused before input; Claude effective values are not observed at launch; agy "
                "reports native readback with any mismatches. Claude and agy starts first have "
                "Harness trust exactly their canonical cwd, or refuse before anything runs.",
            )
            settings.add_argument(
                "--model", required=True, help="Exact model, e.g. opus or gpt-6.1-sol"
            )
            settings.add_argument("--effort", required=True, help="Exact effort, e.g. high")
            posture = child.add_argument_group("Codex-only narrowing")
            posture.add_argument(
                "--sandbox",
                choices=["read-only"],
                help="Narrow the sandbox to read-only: no file writes, no command network",
            )
            posture.add_argument("--approval-policy", choices=["untrusted", "on-request", "never"])
            naming = child.add_argument_group(
                "New-worker naming",
                "With a NexusID the worker is registered by default; its native title and handle "
                "are one unique name. A name already in the nexus refuses before anything runs.",
            )
            naming.add_argument("--name", help="Exact name; must already be a valid handle")
            naming.add_argument("--project", help="Name prefix instead of the directory's name")
            naming.add_argument(
                "--register",
                action=argparse.BooleanOptionalAction,
                default=None,
                help="Register in the nexus (default with a NexusID)",
            )
        if action == "stop":
            child.add_argument("--address", type=_value, required=True)

    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0
    if args.command == "guide" and args.topic == "folded" and not args.machine_id:
        from folded.service import folded_guide

        print(folded_guide(), end="")
        return 0
    if args.command not in {"plugin", "wait"} and args.state is None:
        parser.error("--state must select an explicit new machine directory")
    try:
        if args.command == "plugin":
            result = _export_plugin(args.output, args.url)
        elif args.command == "wait":
            if not args.nexus:
                raise DeliveryError("invalid-request", "Select the destination --nexus UUID")
            if args.url is not None and args.state is not None:
                raise DeliveryError("invalid-request", "Pass either --url or --state, not both")
            if not math.isfinite(args.timeout) or (
                args.timeout != 0.0 and not 0.1 <= args.timeout <= 86400.0
            ):
                raise DeliveryError(
                    "invalid-request", "--timeout must be 0 (unbounded) or a number in 0.1..86400"
                )
            nexus_id = identifier(args.nexus)
            endpoint_id = identifier(args.endpoint)
            if args.state is not None:
                target_url = Machine.open(args.state).nexus(nexus_id)["url"]
            else:
                target_url = server_url(args.url or f"http://127.0.0.1:{DEFAULT_PORT}")
            deadline = None if args.timeout == 0.0 else time.monotonic() + args.timeout
            try:
                while True:
                    if deadline is None:
                        step = 30.0
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            outcome = {"state": "timeout", "pending_count": 0}
                            break
                        step = min(30.0, max(0.1, remaining))
                    outcome = rpc(
                        target_url,
                        "inbox.wait",
                        {"address": {"endpoint_id": endpoint_id}, "timeout_seconds": step},
                        nexus_id,
                        timeout=step + 15.0,
                    )
                    if outcome.get("state") in {"ready", "stopping"}:
                        break
            except KeyboardInterrupt:
                return 130
            payload = {
                "nexus_id": nexus_id,
                "endpoint_id": endpoint_id,
                "state": outcome["state"],
                "pending_count": outcome["pending_count"],
            }
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            if outcome["state"] == "ready":
                return 0
            if outcome["state"] == "timeout":
                return 124
            return 2
        elif args.command == "init":
            result = Machine.create(args.state).info()
        elif args.command == "webhook":
            from folded.events import EventSource

            machine = Machine.open(args.state)
            source = EventSource(machine)
            if args.action == "add":
                if not args.nexus:
                    raise DeliveryError("invalid-request", "Select the destination --nexus UUID")
                url = args.url
                label = args.label
                if url is None and not args.secret_prompt:
                    raise DeliveryError(
                        "invalid-request",
                        "Pass --url or use --secret-prompt to enter the webhook URL interactively",
                    )
                if args.secret_prompt:
                    nid = identifier(args.nexus)
                    eid = identifier(args.endpoint)
                    selected = machine.store(nid).lookup({"endpoint_id": eid})
                    if selected["address"] != {"endpoint_id": eid} or not selected["managed"]:
                        raise DeliveryError(
                            "invalid-request", "Expected an eligible exact coordinator endpoint"
                        )
                    print(
                        f"Target bot: handle={selected['handle']} "
                        f"endpoint_id={eid} nexus_id={nid} auth={args.auth}",
                        file=sys.stderr,
                    )
                    if url is None:
                        url = getpass.getpass("Webhook POST URL (hidden): ").strip()
                    secret = getpass.getpass("Webhook Bearer key / secret (hidden): ").strip()
                    if label is None:
                        label = selected["handle"]
                elif args.secret_file is not None:
                    sf = args.secret_file
                    if not sf.is_file() or sf.is_symlink():
                        raise DeliveryError(
                            "invalid-request", "Webhook secret file must be a regular file"
                        )
                    if sf.stat().st_mode & 0o077:
                        raise DeliveryError(
                            "invalid-request",
                            "Webhook secret file must not be group- or world-accessible (0600)",
                        )
                    secret = sf.read_text(encoding="utf-8").strip()
                else:
                    secret = sys.stdin.read().strip()
                if args.auth == "bearer":
                    if secret.startswith("Authorization:"):
                        secret = secret[len("Authorization:") :].strip()
                    if secret.startswith("Bearer "):
                        secret = secret[len("Bearer ") :].strip()
                result = source.add_webhook(
                    nexus_id=args.nexus,
                    endpoint_id=args.endpoint,
                    url=url,
                    secret=secret,
                    auth=args.auth,
                    topic_prefix=args.topic_prefix,
                    label=label,
                    remind_after_seconds=args.remind_after,
                    max_reminders=args.max_reminders,
                )
            elif args.action == "list":
                nexus_filter = identifier(args.nexus) if args.nexus else None
                result = {"webhooks": source.list_webhooks(nexus_filter)}
            elif args.action == "update":
                result = source.update_webhook_reminders(
                    args.subscription_id,
                    remind_after_seconds=None if args.disable_reminders else args.remind_after,
                    max_reminders=None if args.disable_reminders else args.max_reminders,
                )
            elif args.action == "resume":
                result = source.resume_webhook(args.subscription_id)
            else:
                result = source.remove_webhook(args.subscription_id)
        elif args.command == "doctor":
            from folded.onboarding import doctor

            result = doctor(args.state, url=args.url)
        elif args.command == "onboard":
            from folded.onboarding import manage_local_mcp, onboard

            if not args.nexus:
                raise DeliveryError("invalid-request", "Select the destination --nexus UUID")
            local_mode = (
                "install" if args.install_local else ("uninstall" if args.uninstall_local else None)
            )
            if (args.apply or args.yes or args.clients) and local_mode is None:
                raise DeliveryError(
                    "invalid-request",
                    "--clients, --apply, and --yes require --install-local or --uninstall-local",
                )
            if args.yes and not args.apply:
                raise DeliveryError("invalid-request", "--yes requires --apply")
            if local_mode is None:
                result = onboard(
                    args.state,
                    nexus_id=args.nexus,
                    url=args.url,
                    factotum_handle=args.factotum_handle,
                    factotum_endpoint=args.factotum_endpoint,
                )
            else:
                client_list = (
                    [part for part in args.clients.split(",") if part.strip()]
                    if args.clients is not None
                    else None
                )
                preview = manage_local_mcp(
                    args.state,
                    nexus_id=args.nexus,
                    mode=local_mode,
                    url=args.url,
                    clients=client_list,
                    apply=False,
                )
                if not args.apply:
                    result = preview
                elif not preview["any_changes"]:
                    result = manage_local_mcp(
                        args.state,
                        nexus_id=args.nexus,
                        mode=local_mode,
                        url=args.url,
                        clients=client_list,
                        apply=True,
                    )
                else:
                    expected = {
                        row["config_path"]: row["before_sha256"]
                        for row in preview["clients"]
                        if row["action"] != "skipped"
                    }
                    if not args.yes:
                        print("Planned local MCP config changes:", file=sys.stderr)
                        for row in preview["clients"]:
                            if row["changed"]:
                                print(
                                    f"  - {row['client']}: {row['action']} -> {row['config_path']}",
                                    file=sys.stderr,
                                )
                        if not sys.stdin.isatty():
                            raise DeliveryError(
                                "invalid-request",
                                "Refusing non-interactive local MCP write without --yes; "
                                "review preview first or pass --apply --yes",
                            )
                        reply = input("Apply these local MCP config changes? [y/N]: ").strip()
                        if reply.lower() not in {"y", "yes"}:
                            raise DeliveryError(
                                "invalid-request",
                                "Aborted by operator; no config files were modified",
                            )
                    result = manage_local_mcp(
                        args.state,
                        nexus_id=args.nexus,
                        mode=local_mode,
                        url=args.url,
                        clients=client_list,
                        apply=True,
                        expected_digests=expected,
                    )
                    if result.get("partial_failure"):
                        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                        print(
                            "Partial local MCP apply failure (multi-client writes are NOT "
                            f"transactional): {result.get('error')}",
                            file=sys.stderr,
                        )
                        if result.get("recovery_commands"):
                            print(
                                "Manual recovery for already-modified files:",
                                file=sys.stderr,
                            )
                            for cmd in result["recovery_commands"]:
                                print(f"  {cmd}", file=sys.stderr)
                        return 1
        elif args.command == "harness" and args.action == "pin":
            from folded.onboarding import harness_pin

            if args.yes and not args.apply:
                raise DeliveryError("invalid-request", "--yes requires --apply")
            preview = harness_pin(
                args.state,
                harness_repo=args.harness_repo,
                qualify=args.qualify,
                qualify_feature=args.qualify_feature,
                preserve_qualification=args.preserve_qualification,
                apply=False,
            )
            if not args.apply:
                result = preview
            elif not preview["changed"]:
                result = harness_pin(
                    args.state,
                    harness_repo=args.harness_repo,
                    qualify=args.qualify,
                    qualify_feature=args.qualify_feature,
                    preserve_qualification=args.preserve_qualification,
                    apply=True,
                    expected_sha256=preview["before_sha256"],
                )
            else:
                if not args.yes:
                    vendors = ", ".join(sorted(preview["qualified_operations"])) or "none"
                    print(
                        f"Planned harness pin: {preview['target_path']} "
                        f"({preview['artifact_count']} artifacts, qualified vendors: {vendors}, "
                        f"qualification_source={preview['qualification_source']})",
                        file=sys.stderr,
                    )
                    if not sys.stdin.isatty():
                        raise DeliveryError(
                            "invalid-request",
                            "Refusing non-interactive harness.json write without --yes; "
                            "review preview first or pass --apply --yes",
                        )
                    reply = input("Write pinned harness.json? [y/N]: ").strip()
                    if reply.lower() not in {"y", "yes"}:
                        raise DeliveryError(
                            "invalid-request",
                            "Aborted by operator; harness.json was not modified",
                        )
                result = harness_pin(
                    args.state,
                    harness_repo=args.harness_repo,
                    qualify=args.qualify,
                    qualify_feature=args.qualify_feature,
                    preserve_qualification=args.preserve_qualification,
                    apply=True,
                    expected_sha256=preview["before_sha256"],
                )
        elif args.command == "operator-guide":
            from folded.operator_guide import clear_operator_guide, set_operator_guide

            if args.action == "show":
                client = Client(Machine.open(args.state))
                values: dict[str, object] = {"scope": args.scope, "max_bytes": args.max_bytes}
                if args.machine_id:
                    values["machine_id"] = args.machine_id
                if args.cwd:
                    values["cwd"] = args.cwd
                result = client.call("operator.guide", values, args.nexus)
            elif args.action == "set":
                if args.yes and not args.apply:
                    raise DeliveryError("invalid-request", "--yes requires --apply")
                preview = set_operator_guide(
                    args.state,
                    nexus_id=args.nexus,
                    snapshot_files=args.snapshot_files,
                    live_files=args.live_files,
                    project_roots=args.project_roots,
                    project_filenames=args.project_filenames,
                    apply=False,
                )
                if not args.apply:
                    result = preview
                elif not preview["changed"]:
                    result = set_operator_guide(
                        args.state,
                        nexus_id=args.nexus,
                        snapshot_files=args.snapshot_files,
                        live_files=args.live_files,
                        project_roots=args.project_roots,
                        project_filenames=args.project_filenames,
                        apply=True,
                        expected_sha256=preview["before_sha256"],
                    )
                else:
                    if not args.yes:
                        print(
                            f"Planned operator-guide ({preview['scope']}): "
                            f"{preview['target_path']} ({len(preview['entries'])} files, "
                            f"{len(preview['project_roots'])} project roots)",
                            file=sys.stderr,
                        )
                        if not sys.stdin.isatty():
                            raise DeliveryError(
                                "invalid-request",
                                "Refusing non-interactive operator-guide write without --yes; "
                                "review preview first or pass --apply --yes",
                            )
                        reply = input("Write operator-guide config? [y/N]: ").strip()
                        if reply.lower() not in {"y", "yes"}:
                            raise DeliveryError(
                                "invalid-request",
                                "Aborted by operator; operator-guide config was not modified",
                            )
                    result = set_operator_guide(
                        args.state,
                        nexus_id=args.nexus,
                        snapshot_files=args.snapshot_files,
                        live_files=args.live_files,
                        project_roots=args.project_roots,
                        project_filenames=args.project_filenames,
                        apply=True,
                        expected_sha256=preview["before_sha256"],
                    )
            else:
                if args.yes and not args.apply:
                    raise DeliveryError("invalid-request", "--yes requires --apply")
                preview = clear_operator_guide(args.state, nexus_id=args.nexus, apply=False)
                if not args.apply or not preview["changed"]:
                    result = clear_operator_guide(
                        args.state,
                        nexus_id=args.nexus,
                        apply=args.apply,
                        expected_sha256=preview["before_sha256"],
                    )
                else:
                    if not args.yes:
                        print(
                            f"Planned operator-guide clear ({preview['scope']}): "
                            f"{preview['target_path']}",
                            file=sys.stderr,
                        )
                        if not sys.stdin.isatty():
                            raise DeliveryError(
                                "invalid-request",
                                "Refusing non-interactive operator-guide clear without --yes; "
                                "review preview first or pass --apply --yes",
                            )
                        reply = input("Clear operator-guide config? [y/N]: ").strip()
                        if reply.lower() not in {"y", "yes"}:
                            raise DeliveryError(
                                "invalid-request",
                                "Aborted by operator; operator-guide config was not modified",
                            )
                    result = clear_operator_guide(
                        args.state,
                        nexus_id=args.nexus,
                        apply=True,
                        expected_sha256=preview["before_sha256"],
                    )
        elif args.command == "serve":
            import uvicorn

            from folded.logs import BoundedLogManager
            from folded.model import DEFAULT_LOG_MAX_AGE_DAYS, DEFAULT_LOG_MAX_BYTES
            from folded.service import SHUTDOWN_GRACE, Service, StoppingServer, create_app

            if not 1 <= args.port <= 65535:
                raise DeliveryError("invalid-request", "Choose a port from 1 to 65535")
            if bool(args.cert) != bool(args.key):
                raise DeliveryError("invalid-request", "TLS requires both --cert and --key")
            if args.log_dir is None and any(
                value is not None
                for value in (args.log_max_bytes, args.log_max_age_days, args.log_rotate_bytes)
            ):
                raise DeliveryError("invalid-request", "Log retention options require --log-dir")
            local = args.host in {"127.0.0.1", "::1", "localhost"}
            if not local and (not args.cert or not args.advertise):
                raise DeliveryError(
                    "invalid-request",
                    "Non-loopback serving requires existing --cert/--key "
                    "and a reachable HTTPS --advertise origin",
                )
            host = "[" + args.host + "]" if ":" in args.host else args.host
            url = server_url(
                args.advertise or f"{'https' if args.cert else 'http'}://{host}:{args.port}"
            )
            if not local and not url.startswith("https://"):
                raise DeliveryError(
                    "invalid-request", "Advertised off-machine origin must be HTTPS"
                )
            service = Service(Machine.open(args.state))
            log_config = uvicorn.config.LOGGING_CONFIG
            redirect = nullcontext()
            if args.log_dir is not None:
                log_manager = BoundedLogManager(
                    args.log_dir,
                    max_bytes=(
                        DEFAULT_LOG_MAX_BYTES if args.log_max_bytes is None else args.log_max_bytes
                    ),
                    max_age_days=(
                        DEFAULT_LOG_MAX_AGE_DAYS
                        if args.log_max_age_days is None
                        else args.log_max_age_days
                    ),
                    rotate_bytes=args.log_rotate_bytes,
                )
                service.log_manager = log_manager
                redirect = log_manager.redirect_stdio()
                # Uvicorn resolves sys.stdout/stderr during configuration.
                log_config = {
                    **log_config,
                    "loggers": {
                        **log_config["loggers"],
                        "folded": log_config["loggers"]["uvicorn"],
                    },
                }
            with redirect:
                config = uvicorn.Config(
                    create_app(service, advertised_url=url),
                    host=args.host,
                    port=args.port,
                    ssl_certfile=str(args.cert) if args.cert else None,
                    ssl_keyfile=str(args.key) if args.key else None,
                    timeout_graceful_shutdown=SHUTDOWN_GRACE,
                    log_config=log_config,
                )
                StoppingServer(config, service).run()
            return 0
        else:
            client = Client(Machine.open(args.state))
            nexus_id = args.nexus
            if (
                args.command not in {"nexus", "worker", "retry", "guide"}
                and not (args.command == "machine" and args.action in {"storage", "retention"})
                and not nexus_id
            ):
                raise DeliveryError("invalid-request", "Select the destination --nexus UUID")
            operation, values = args.command, {}
            if args.command == "guide":
                values = {"topic": args.topic}
                if args.machine_id:
                    values["machine_id"] = args.machine_id
                result = client.call("guide", values, nexus_id)
                print(result.pop("text"), end="")
                print(json.dumps(result, ensure_ascii=False, sort_keys=True), file=sys.stderr)
                return 0
            if args.command == "nexus":
                operation = "nexus." + args.action
                if args.action in {"create", "rename"}:
                    values = {"name": args.name}
                if args.action == "join":
                    if not nexus_id:
                        raise DeliveryError(
                            "invalid-request", "Satellite join requires --nexus UUID"
                        )
                    values = {"url": args.url, "nexus_id": nexus_id}
                    nexus_id = None
                if args.action in {"create", "list", "evolve"}:
                    nexus_id = None
            elif args.command == "session" and args.action == "discover":
                operation = "session.discover"
                values = {
                    key: getattr(args, key)
                    for key in (
                        "harness",
                        "machine_id",
                        "query",
                        "sort",
                        "descending",
                        "since",
                        "until",
                        "cursor",
                        "limit",
                        "max_bytes",
                        "timeout_seconds",
                    )
                    if getattr(args, key) is not None
                }
                if args.native_state is not None:
                    values["state"] = args.native_state
                if args.here:
                    values["query"] = str(Path.cwd())
                if args.all:
                    values["all"] = True
            elif args.command == "session" and args.action in CONTROL_ACTIONS:
                operation = "session.control"
                values = {"value": args.participant, "operation": CONTROL_ACTIONS[args.action]}
                for key in ("allow_interactive", "timeout_seconds", "max_bytes"):
                    if getattr(args, key) is not None:
                        values[key] = getattr(args, key)
                if args.action == "settings-update":
                    values.update(
                        {
                            k: getattr(args, k)
                            for k in ("model", "effort", "execution_mode")
                            if getattr(args, k) is not None
                        }
                    )
                if args.action == "compact-status":
                    values["compaction"] = {
                        k: getattr(args, k)
                        for k in ("turn_id", "item_id", "boundary_id")
                        if getattr(args, k) is not None
                    }
            elif args.command == "machine" and args.action == "storage":
                operation = "machine.storage"
                values = {"machine_id": args.machine_id} if args.machine_id else {}
            elif args.command == "machine" and args.action == "retention":
                operation = "machine.retention"
                has_other = (
                    args.days is not None
                    or args.clear_days
                    or args.max_bytes is not None
                    or args.clear_max_bytes
                )
                if args.disable and has_other:
                    raise DeliveryError(
                        "invalid-request", "Pass --disable alone without other retention options"
                    )
                values = {"machine_id": args.machine_id} if args.machine_id else {}
                if args.disable:
                    values["retain_days"] = None
                    values["max_bytes"] = None
                else:
                    if args.days is not None:
                        values["retain_days"] = args.days
                    elif args.clear_days:
                        values["retain_days"] = None
                    if args.max_bytes is not None:
                        values["max_bytes"] = args.max_bytes
                    elif args.clear_max_bytes:
                        values["max_bytes"] = None
                if args.purge:
                    values["purge_now"] = True
            elif (args.command, getattr(args, "action", None)) in EVIDENCE_ACTIONS:
                operation = EVIDENCE_ACTIONS[(args.command, args.action)]
                values = {
                    key: getattr(args, key)
                    for key in (
                        "machine_id",
                        "harness",
                        "limit",
                        "components",
                        "participants",
                        "registered",
                        "timeout_seconds",
                        "max_bytes",
                    )
                    if getattr(args, key, None) is not None
                }
                if args.action == "activity":
                    values["value"] = args.participant
            elif args.command == "events" and args.action == "status":
                operation, values = "event.status", {}
            elif args.command == "maintenance" and args.action == "update":
                if not args.dry_run and not args.expected_executable:
                    raise DeliveryError(
                        "invalid-request",
                        "Pass --dry-run, --expected-executable (for a real update), or both",
                    )
                operation = "maintenance.update"
                values = {
                    "machine_id": args.machine_id,
                    "harness": args.harness,
                    "dry_run": bool(args.dry_run),
                }
                for key in ("expected_executable", "timeout_seconds", "max_bytes"):
                    if getattr(args, key) is not None:
                        values[key] = getattr(args, key)
            elif args.command == "session" and args.action == "cancel":
                operation = "session.cancel"
                values = {"value": args.participant}
                for key in ("timeout_seconds", "max_bytes"):
                    if getattr(args, key) is not None:
                        values[key] = getattr(args, key)
            elif args.command == "session" and args.action == "name-sync":
                operation = "session.name_sync"
                values = {"value": args.participant}
                if args.timeout_seconds is not None:
                    values["timeout_seconds"] = args.timeout_seconds
            elif args.command == "session":
                operation = "session." + args.action
                values = {"max_bytes": args.max_bytes}
                if args.action != "snapshot":
                    values["limit"] = args.limit
                if args.action == "list":
                    values.update(query=args.query, sort=args.sort, descending=args.descending)
                else:
                    values["value"] = args.participant
                    if args.action == "snapshot":
                        values.update(
                            allow_attach=args.allow_attach, rows=args.rows, cols=args.cols
                        )
            elif args.command == "coordinator":
                operation, values = (
                    "coordinator.create",
                    {"handle": args.handle, "endpoint_id": args.endpoint_id},
                )
            elif args.command == "register":
                route = {"cwd": args.cwd}
                if args.app_server_endpoint:
                    route["app_server_endpoint"] = args.app_server_endpoint
                values = {"address": args.address, "handle": args.handle, "route": route}
            elif args.command == "lookup":
                values = {"value": args.value}
            elif args.command == "rename":
                values = {"address": args.address, "handle": args.handle}
            elif args.command == "mark-unmanaged":
                operation, values = "thread.mark_unmanaged", {"address": args.address}
            elif args.command == "room":
                operation = {"create": "room.create", "list": "rooms"}.get(args.action, args.action)
                if args.action == "create":
                    values = {"name": args.name}
                elif args.action != "list":
                    values = {"room": _selector(args)}
                    if args.action in {"subscribe", "unsubscribe"}:
                        values["address"] = args.address
            elif args.command in {"send", "message-limits"}:
                refs = None
                encoded_blobs = None
                if args.attachments:
                    types = args.media_types or []
                    if types and len(types) != len(args.attachments):
                        raise DeliveryError(
                            "invalid-request",
                            "Provide either no --media-type or one per --attach in order",
                        )
                    refs = []
                    encoded_blobs = []
                    for idx, file_path in enumerate(args.attachments):
                        raw = file_path.read_bytes()
                        guessed = (
                            types[idx]
                            if types
                            else (
                                mimetypes.guess_type(file_path.name)[0]
                                or "application/octet-stream"
                            )
                        )
                        refs.append(
                            {
                                "media_type": guessed,
                                "size_bytes": len(raw),
                                "sha256": sha256(raw).hexdigest(),
                                "filename": file_path.name,
                            }
                        )
                        encoded_blobs.append(base64.b64encode(raw).decode("ascii"))
                prepare_opts = {"topic": args.topic, "reply_to": args.reply_to}
                if refs is not None:
                    prepare_opts["attachments"] = refs
                if args.command == "message-limits":
                    result = client.call(
                        "message.limits",
                        {"sender": args.sender, "to": _selector(args), **prepare_opts},
                        nexus_id,
                    )
                    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                    return 0
                envelope = client.prepare(
                    nexus_id,
                    args.sender,
                    _selector(args),
                    args.body,
                    **prepare_opts,
                )
                result = client.submit(envelope, encoded_blobs)
                print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                return 0
            elif args.command == "attachment" and args.action == "list":
                operation = "attachment.list"
                values = {"message_id": args.message_id, "requester": args.requester}
            elif args.command == "attachment" and args.action == "get":
                result = client.call(
                    "attachment.get",
                    {
                        "message_id": args.message_id,
                        "index": args.index,
                        "requester": args.requester,
                    },
                    nexus_id,
                )
                if args.output is not None:
                    raw = base64.b64decode(result.pop("content_base64").encode("ascii"))
                    args.output.write_bytes(raw)
                    result["output"] = str(args.output)
                print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                return 0
            elif args.command == "reply":
                result = client.submit(
                    client.reply(nexus_id, args.message_id, args.sender, args.body)
                )
                print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                return 0
            elif args.command == "retry":
                value = Envelope.from_dict(client.machine.envelope(args.message_id))
                if nexus_id and value.nexus_id != nexus_id:
                    raise DeliveryError(
                        "foreign-nexus", "Retained envelope belongs to another NexusID"
                    )
                result = client.retry(args.message_id)
                print(json.dumps(result, ensure_ascii=False, sort_keys=True))
                return 0
            elif args.command in {"status", "withdraw"}:
                values = {"message_id": args.message_id}
            elif args.command == "messages" and args.action == "delete":
                operation = "messages.delete"
                values = {
                    key: getattr(args, key)
                    for key in ("before", "max_bytes")
                    if getattr(args, key) is not None
                }
            elif args.command == "messages" and args.action == "retention":
                operation = "messages.retention"
                has_other = (
                    args.days is not None
                    or args.clear_days
                    or args.max_bytes is not None
                    or args.clear_max_bytes
                )
                if args.disable and has_other:
                    raise DeliveryError(
                        "invalid-request", "Pass --disable alone without other retention options"
                    )
                if args.disable:
                    values = {"retain_days": None, "max_bytes": None}
                else:
                    values = {}
                    if args.days is not None:
                        values["retain_days"] = args.days
                    elif args.clear_days:
                        values["retain_days"] = None
                    if args.max_bytes is not None:
                        values["max_bytes"] = args.max_bytes
                    elif args.clear_max_bytes:
                        values["max_bytes"] = None
            elif args.command == "history":
                values = {
                    "to": _selector(args),
                    "topic": args.topic,
                    "prefix": args.prefix,
                    "after": args.after,
                    "limit": args.limit,
                }
            elif args.command == "topics":
                values = {"room": _selector(args)}
            elif args.command in {"inbox", "acknowledge"}:
                values = {"address": args.address}
                values.update(
                    {"limit": args.limit}
                    if args.command == "inbox"
                    else {"message_id": args.message_id}
                )
            elif args.command == "worker":
                operation = "worker." + args.action
                if args.action == "stop":
                    values = {"address": args.address}
                else:
                    values = {"machine_id": args.machine_id}
                    if args.action == "start":
                        route = (
                            {"app_server_endpoint": args.app_server_endpoint}
                            if args.app_server_endpoint
                            else {}
                        )
                        values.update(
                            harness=args.harness, cwd=args.cwd, route=route, prompt=args.prompt
                        )
                        values.update(
                            {
                                key: getattr(args, key)
                                for key in (
                                    "model",
                                    "effort",
                                    "sandbox",
                                    "approval_policy",
                                    "name",
                                    "project",
                                    "register",
                                )
                                if getattr(args, key) is not None
                            }
                        )
            result = client.call(operation, values, nexus_id)
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    except DeliveryError as exc:
        body: dict[str, object] = {"reason": exc.reason, "detail": exc.detail}
        if isinstance(exc, MessageTooLarge):
            body["correction"] = exc.correction
        if isinstance(exc, RpcUnavailable):
            body["may_have_sent"] = exc.may_have_sent
        print(json.dumps({"error": body}), file=sys.stderr)
        return 1
    except OSError as exc:
        print(json.dumps({"error": {"reason": "unavailable", "detail": str(exc)}}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
