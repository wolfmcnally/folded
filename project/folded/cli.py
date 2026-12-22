"""The isolated folded CLI: one server and direct per-nexus messaging clients."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from importlib.resources import files
from pathlib import Path

from folded.client import Client, RpcUnavailable
from folded.machine import DEFAULT_PORT, Machine, server_url
from folded.model import COMPONENTS, HARNESSES, UPDATABLE_HARNESSES, DeliveryError, Envelope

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
    plugin = command(
        "plugin", "Export a fresh FoldedSpace plugin bundle; does not install or deploy"
    )
    plugin.add_argument("--output", type=Path, required=True)
    plugin.add_argument("--url", default=f"http://127.0.0.1:{DEFAULT_PORT}")
    nexus = command("nexus").add_subparsers(dest="action", required=True)
    for action in ["create", "list", "join", "rename", "evolve"]:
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
    send.add_argument("--from", dest="sender", type=_value, required=True)
    _room(send, destination=True)
    send.add_argument("body")
    send.add_argument("--topic")
    send.add_argument("--reply-to")
    reply = command("reply")
    reply.add_argument("message_id")
    reply.add_argument("--from", dest="sender", type=_value, required=True)
    reply.add_argument("body")
    for name in ["retry", "status", "withdraw"]:
        command(name).add_argument("message_id")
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
    ack = command("acknowledge")
    ack.add_argument("message_id")
    ack.add_argument("--address", type=_value, required=True)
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
            child.add_argument("--model", help="Codex catalog id, exact Claude label or agy id")
            child.add_argument("--effort")
            child.add_argument(
                "--execution-mode",
                choices=["auto"],
                help="agy only: session-local Auto mode with native readback",
            )
        if action == "compact-status":
            child.add_argument("--turn-id", help="Codex compaction turn id")
            child.add_argument("--item-id", help="Codex compaction item id")
            child.add_argument("--boundary-id", help="Claude or agy compaction boundary id")
    cancel_turn = session.add_parser(
        "cancel",
        help="agy only: cancel an active turn and pending permission callbacks without closing",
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
                "model and effort are required for claude, codex and agy; no provider default is "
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
    if args.command != "plugin" and args.state is None:
        parser.error("--state must select an explicit new machine directory")
    try:
        if args.command == "plugin":
            result = _export_plugin(args.output, args.url)
        elif args.command == "init":
            result = Machine.create(args.state).info()
        elif args.command == "serve":
            import uvicorn

            from folded.service import SHUTDOWN_GRACE, Service, StoppingServer, create_app

            if not 1 <= args.port <= 65535:
                raise DeliveryError("invalid-request", "Choose a port from 1 to 65535")
            if bool(args.cert) != bool(args.key):
                raise DeliveryError("invalid-request", "TLS requires both --cert and --key")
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
            config = uvicorn.Config(
                create_app(service, advertised_url=url),
                host=args.host,
                port=args.port,
                ssl_certfile=str(args.cert) if args.cert else None,
                ssl_keyfile=str(args.key) if args.key else None,
                timeout_graceful_shutdown=SHUTDOWN_GRACE,
            )
            StoppingServer(config, service).run()
            return 0
        else:
            client = Client(Machine.open(args.state))
            nexus_id = args.nexus
            if args.command not in {"nexus", "worker", "retry", "guide"} and not nexus_id:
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
            elif args.command == "send":
                envelope = client.prepare(
                    nexus_id,
                    args.sender,
                    _selector(args),
                    args.body,
                    topic=args.topic,
                    reply_to=args.reply_to,
                )
                result = client.submit(envelope)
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
        if isinstance(exc, RpcUnavailable):
            body["may_have_sent"] = exc.may_have_sent
        print(json.dumps({"error": body}), file=sys.stderr)
        return 1
    except OSError as exc:
        print(json.dumps({"error": {"reason": "unavailable", "detail": str(exc)}}), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
