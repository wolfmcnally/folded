<p>
  <img src="images/folded-space-logo-horizontal-color.svg" alt="Folded Space" width="420" />
</p>

# Folded Space

> **Preview:** Folded Space is in early preview (`0.5.1`, source-available Git checkout; there is no public package registry or binary installer channel yet). Features, commands and tool schemas may change without notice, and no guarantees are made. Feedback is welcome via [GitHub Issues](https://github.com/wolfmcnally/folded/issues).

**One point of contact for many agents, across harnesses and machines.** With Folded Space, you can ask a single **Chief-of-Staff / Factotum** to assign work, follow up, and gather results from agents running in different harnesses on different devices. A **ChatGPT Dot** can fill that role today through the FoldedSpace MCP connector.

The coordinator addresses each worker by its session, not its terminal window. The nexus queues and routes messages; each worker stays in its own harness, with its native permissions intact.

A delivered message reached its destination; that does not establish that its requested work completed. Workers report progress and completion in ordinary messages. The product is Folded Space. The Python package and CLI are `folded`. The ChatGPT plugin is `FoldedSpace`, and its MCP server is `folded-space`, without a nexus-name qualification.

## Agent-to-agent coordination

A Chief-of-Staff is your point of contact, not a mandatory relay. Agents with Folded Space access can message each other directly through the same nexus, whether they share a device or run on different devices. They can also start new workers or steer existing ones through supported host and harness operations. Native sessions keep their own capabilities and permission checks.

## Trust boundaries

Folded Space is designed for a **trusted environment**, not for mutually untrusted users or agents. Callers that can reach its API can use messaging and worker controls, so expose it only through access paths intended for trusted callers. A private network such as Tailscale can restrict who reaches the service, but it does not turn a nexus into a multi-tenant permission boundary. Nexuses do not forward messages to one another.

**Communication across trust boundaries is future work.** For example, my agents and your agents cannot communicate through separate Folded Space environments while remaining on opposite sides of a trust boundary. Do not connect untrusted participants to a trusted nexus to approximate that feature.

## Supported harnesses

| Harness | Worker creation and settings | Delivery and revival | Controls, cancel and rename | Diagnostics, snapshots and permissions | Updates and release checks |
|---|---|---|---|---|---|
| **Claude Code** (`claude`) | `claude --bg` with required `--model` and `--effort` (`low`, `medium`, `high`, `xhigh`, `max`); exact-cwd workspace trust preflight (`worker_trust`; write requires `trust_apply`); effective launch settings are not observed at launch (`not-observed-at-launch`). | Delivers to and revives extant background/stopped sessions via `shared_revival`; live interactive Claude terminals remain unavailable. Stop acts only on live managed background jobs without reviving. | Transcript-based `context_usage` and `settings_read` (no terminal touch); `settings_update` unavailable; `compact` needs an idle background session plus `allow_interactive: true` and reconciles by `boundary_id`; native `rename` via `/rename`; `session_cancel` unavailable. | `session_trace`; partial terminal-log `session_snapshot`; `session_activity` reports verified `attention: "needs_input"` when available. | `provider_update` (CLI only) and `release_check` supported. |
| **OpenAI Codex** (`codex`) | Connects to `--app-server-endpoint`, invoking qualified `daemon_ensure` once on a missing/refused canonical default socket before `thread/start`; verifies first-party effective `model`, `effort` and optional Codex-only `--sandbox read-only` (no file writes or command network) and `--approval-policy`. | Delivers and revives via `shared_revival` (Harness `deliver` owns default-daemon startup); cold saved threads register at Harness's default endpoint unless `unmanaged`. | `context_usage`, `settings_read`, `settings_update` (`model`/`effort`), `compact` and `compact_status` (`turn_id`/`item_id`), and native `rename`; `session_cancel` unavailable. | `session_trace`; strict `session_snapshot` is unavailable unless separately qualified `allow_attach` (`attach_snapshot`) opens a temporary no-input viewer (may reload the same UUID on concurrent unload). | `provider_update` (CLI only) and `release_check` supported. |
| **Antigravity (AGY)** (`agy`) | Harness-owned sessions only (`create` via `agy acp`) in verified session-local `execution_mode: "auto"` with required `--model` and `--effort`, native readback and mandatory `trust_apply`; `--sandbox`/`--approval-policy` refused; name is Harness metadata; initial `input` is `uncertain` when a prompt is sent (`not-requested` when empty). | Deliveries stay `uncertain` until evidence-only reconciliation confirms a native `user-input` transcript receipt (`agy-user-request-v1`); clean revival (`shared_revival` on `deliver`/`settings_update`/`compact`) restores Auto mode; `worker stop` marks `stopped` only on verified Harness cleanup. | `settings_update` (`model`, `effort`, `execution_mode: "auto"`), `session_cancel` (cancels active turn and pending permission callbacks solely with `cancelled` without closing the frontend), `context_usage`, `settings_read` (with observed `inference_model`), `compact` and `compact_status` (`boundary_id`); native `rename` unavailable. | `session_trace` (native log tail plus managed attempts); pending permission queues on `session_activity` and `session_list` with optional Fenric `availability` URL relay (`fenric_availability` feature, deduplicated `approvals/fenric` coordinator notifications) or graceful `resolution: "unavailable"` fallback; `session_snapshot` and Folded-mediated approval unavailable. | `provider_update` (CLI only) and `release_check` (via `antigravity.google/api/releases.json`) supported. |
| **Grok Build** (`grok`) | Harness-owned sessions only (`create` via `grok agent --no-leader stdio`) with required `--model` and `--effort`, native readback (`grok-native-readback`), native `_x.ai/session/rename` title, and mandatory `trust_apply` (`trusted_folders.toml`); `--sandbox`/`--approval-policy`/`--execution-mode` refused. | Deliveries confirm on native `updates.jsonl` user-input receipts (`grok-user-request-v1`); clean revival (`shared_revival` on `deliver`/`settings_update`/`compact`/`rename`); `worker stop` marks `stopped` only on verified Harness cleanup. | `settings_update` (`model`, `effort`), `session_cancel` (cancels active turn and pending permission callbacks solely with `cancelled`), native `rename` (`_x.ai/session/rename`), `context_usage` (`_x.ai/session/info` + `signals.json`), `settings_read` (`inference_model`/`inference_effort`), `compact` and `compact_status` (`boundary_id`). | `session_trace` (native updates tail plus managed attempts); pending permission queues (`harness.grok-permissions.v1`) on `session_activity` and `session_list` with optional Fenric `availability` URL relay (`fenric_availability`, deduplicated `approvals/fenric` coordinator alerts) or graceful `resolution: "unavailable"` fallback; `session_snapshot` unavailable. | `provider_update` (CLI only) and `release_check` (via `https://x.ai/cli/stable`) supported. |

## Quick start and installation

**Source, version and channel:** folded `0.5.1` is distributed as a source-available Git checkout only (locked in `project/pyproject.toml` and `project/uv.lock`; there is no public package registry or binary installer channel yet). Running `./bin/setup` provisions an isolated virtualenv in `project/.venv` invoked via `./bin/python -m folded.cli` (or `uv sync --locked` and `uv run --locked folded` from `project/`). Source setup does not install a global package, configure a live `harness.json` adapter profile, start a background service or deploy a plugin.

**Prerequisites:** a Unix environment with native Unix sockets (qualified on macOS arm64; Linux and Windows are not qualified), `uv` `>= 0.9.26` and managed Python `3.11` (`project/.python-version`; runtime requires Python `>= 3.11`). Native worker delivery and observation additionally require a separate local checkout of [Harness `v0.3.2`](https://github.com/wolfmcnally/harness/releases/tag/v0.3.2) (issues: [Harness Issues](https://github.com/wolfmcnally/harness/issues)) and a qualified `harness.v1` profile (`harness.json`) on each machine; the smoke check below needs none.

Verify `uv`, install the locked source environment, check CLI help and run the offline-safe disposable loopback smoke check:

```sh
uv --version
```

```sh
./bin/setup
```

```sh
./bin/python -m folded.cli --help
```

```sh
./bin/python project/examples/coordinator_demo.py
```

Expect `SETUP PASS` from `./bin/setup` and JSON output with `server_stopped: true` and `temporary_state_removed: true` from `coordinator_demo.py`. This disposable same-machine walkthrough exercises local coordinator messaging in temporary state on an ephemeral loopback port without touching any existing installation; it is separate from starting or messaging a real native worker, which requires a separately qualified `harness.v1` profile (`harness.json`). For hands-on commands add `--interactive`, or run `./bin/test project/tests/test_process.py` to verify offline wheel packaging and restart recovery.

**Where to troubleshoot:** run `./bin/python -m folded.cli guide` (or call MCP `guide`) for exact CLI/MCP/RPC rules and refusal categories, and `./bin/python -m folded.cli guide harness --state PATH` for the pinned Harness adapter contract. Inspect delivery and launch state with `status MESSAGE_ID` (`delivery_status`), `worker list` (`launch_attempts`), `session trace` and `session activity`. For setup diagnostics, Harness pinning, [direct MCP setup for all supported harnesses](installation_runbook.md#direct-mcp-setup-for-supported-harnesses), [connecting ChatGPT and a ChatGPT Dot](installation_runbook.md#connecting-chatgpt-and-a-chatgpt-dot), [connecting Grok Bots over Tailscale and per-bot webhooks](installation_runbook.md#connecting-grok-bots-over-tailscale-and-per-bot-webhooks), native interoperability checks and HTTPS/plugin operations, use the [installation and operations guide](installation_runbook.md).

## Identity and names

A native thread is its machine, harness and native session ID. A coordinator has a separate endpoint ID within each nexus. Handles and nexus names are mutable labels. Renaming a handle or reusing it for another endpoint cannot redirect mail already accepted for the original address. The same native thread may use different handles on multiple nexuses; each send selects its destination nexus directly. At the persistence boundary a bare destination string selects an endpoint handle; rooms use an explicit `{"room":"name"}` or `{"room_id":"UUID"}` selector. A UUID-shaped room name remains a name, without aliasing another room's ID.

## Delivery evidence

Each deliberate send creates a fresh nonce and canonical envelope hash. Envelope strings must be valid UTF-8; UTC send timestamps use ASCII digits and exactly six fractional digits. Retrying that send reuses the exact envelope. Room posts keep one hash with a separate delivery status for each subscriber, excluding the sender.

| State | Meaning |
|---|---|
| `pending` | Accepted and waiting for delivery; offline mail has no arbitrary expiry. Coordinator replies remain here until retrieval is acknowledged. |
| `in_flight` | One recipient tranche is reserved. Its transmission marker records whether transmission began; a resolved terminal copy may retain that historical marker. |
| `uncertain` | Transmission may have happened. Reconcile exact native or recipient evidence; do not automatically replay. |
| `delivered` | Correlated evidence establishes delivery to this recipient. |
| `withdrawn` | Future delivery attempts were stopped before transmission, or a cancelled attempt definitively rejected delivery. |
| `unsubscribed` | This subscriber's undelivered copy was stopped when membership ended. |
| `unmanaged` | A known unmanaged Codex endpoint was refused. Fresh positive registration does not replay these terminal copies. |
| `bounced` | A definitive destination failure created one return message for this recipient copy. |
| `dead_letter` | A bounce failed definitively or cannot reach its known unmanaged return endpoint; no further bounce is generated. |

Status includes the immutable envelope, acceptance time, age measured from acceptance, reason, attempt reference and recipient evidence. Age uses the nexus clock and is clamped to zero if that clock moves backward. An absent delivery signal does not prove non-delivery. A cancellation request on an in-flight or uncertain copy preserves that state; later positive evidence can still establish delivery. If further cancellation operations arrive before that attempt is resolved, the latest cancellation cause becomes the visible requested disposition; earlier events remain in the evidence history.

## Rooms, inboxes and withdrawal

Any participant can enumerate rooms and members and subscribe or unsubscribe any registered endpoint. Bare strings in room membership and topic operations select room names, never room IDs; use `{"room_id":"UUID"}` for a stable ID. New subscribers receive future posts only; explicit room history remains readable. History, topic and status reads do not mark delivery. Topics are slash-separated conversation labels and prefix reads respect segment boundaries.

Coordinator inbox reads return only pending addressed copies in send-time order, with the message hash breaking ties. Reading does not acknowledge receipt. A separate acknowledgment establishes retrieval and removes that copy from the pending inbox; repeating it is harmless. Replies go to the original sender's exact endpoint by default, including its own coordinator inbox.

Possessing a message hash suffices to withdraw it; no sender proof is required in this trusted system. Withdrawal stops future attempts and cannot retract delivered mail or prove what happened during an unresolved transmission. Unsubscription follows the same rule for that subscriber's room copies.

## Try a disposable coordinator walkthrough

From this checkout, run:

```sh
./bin/python project/examples/coordinator_demo.py --interactive
```

The walkthrough creates fresh temporary machine state, chooses an ephemeral loopback port and starts its own foreground child service. It creates two coordinator inboxes and a second independent nexus deliberately reusing one endpoint ID, retries one retained envelope, reads without acknowledgment, explicitly acknowledges, replies and posts to a room. It prints the actual generated identifiers and observed states, followed by exact commands for another terminal. No native thread, model call, existing Folded data, plugin installation or deployment is involved. Endpoint IDs need uniqueness within a nexus; reusing one in another nexus does not merge their inboxes. Startup diagnostics on standard error identify the owned child PID, MachineID and temporary state directory.

Try the printed inbox command twice, acknowledge the pending room copy, send your own reply and inspect room history. Use the second-nexus command to inspect its separate inbox. Compare the output with `state_after_read: pending`, `state_after_acknowledge: delivered`, identical original/retry hashes, and a room recipient list containing only the other coordinator. These are delivery observations; they say nothing about completion of requested work.

Press Enter in the walkthrough terminal when finished. Once the commands are printed, terminal Ctrl-C also unwinds its context managers. Shutdown waits for that recorded child, and the walkthrough removes only its own temporary directory. The stopped-process observation is not a promise that a second forced Ctrl-C completed application lifespan shutdown; unresolved native input still follows the conservative restart rules. The noninteractive form runs the same coordinator flow and exits with a JSON result, including shutdown and temporary-state cleanup observations:

```sh
./bin/python project/examples/coordinator_demo.py
```

The automated process proof separately kills only its recorded isolated server child with SIGKILL after the durable transmission markers and a possible fake-native write. Restart must record uncertainty, reconcile the original exact native item and retain the original attempt without replay or sender resubmission. This establishes actual Folded process recovery against the synthetic native protocol; it does not establish live vendor behavior.

## Check a package artifact

The development environment locks the wheel backend with its dependencies. The package proof builds offline without build isolation, then runs a stdlib-only interpreter with `-I -S`, imports from the resulting wheel outside the checkout, checks its command/resource records and exports FoldedSpace. It also verifies that an existing export is refused without changing its bytes. The editable checkout cannot supply missing resources to that proof.

```sh
./bin/test project/tests/test_process.py
```

These checks create temporary artifacts only; they neither install a package globally nor publish it. The runtime requires Python3.11 or newer and Unix native sockets. Qualification in this checkout uses the selected macOS environment; no Linux or Windows result is claimed. Live native interoperability and the manual checks below remain prerequisites to a separately authorized rollout.

## Start an isolated machine server

Install the locked environment with `./bin/setup`. From the repository root, use `./bin/python -m folded.cli` for the examples below; an installed package provides the equivalent `folded` executable. Every command selecting runtime data requires an explicit new machine directory. Initialization refuses an existing directory; opening refuses missing or unknown state, and state is never inferred from ambient directories.

```sh
./bin/python -m folded.cli init --state /tmp/folded-demo
```

```sh
./bin/python -m folded.cli serve --state /tmp/folded-demo
```

Keep the foreground server running in its terminal. One process owns the machine directory, including the hosted nexuses, satellite executor, native launcher and MCP endpoint. A second server refuses ownership. The default origin is `http://127.0.0.1:47437`; JSON RPC is `/rpc`, health is `/health`, and Streamable HTTP MCP is `/mcp`. For parallel demonstrations select a different directory and `--port`.

Non-loopback serving requires existing `--cert`, `--key` and a reachable HTTPS `--advertise` origin. Folded creates no certificate, tunnel, credential or access grant. Remote client URLs require HTTPS with normal certificate and hostname verification. This is a trusted system: every caller reaching it can operate its messaging and launcher tools. Arrange network access for the intended trusted environment before a separately authorized deployment.

## Coordinator walkthrough

Create a nexus while the server is running:

```sh
./bin/python -m folded.cli --state /tmp/folded-demo nexus create demo
```

Copy the returned `nexus_id` in place of `NEXUS_ID` below. Create two independent coordinator inboxes; retain each returned address, especially its `endpoint_id`, for reconnect.

```sh
./bin/python -m folded.cli --state /tmp/folded-demo --nexus NEXUS_ID coordinator lead
```

```sh
./bin/python -m folded.cli --state /tmp/folded-demo --nexus NEXUS_ID coordinator other
```

```sh
./bin/python -m folded.cli --state /tmp/folded-demo --nexus NEXUS_ID send --from lead --to other 'Please report progress here.'
```

Save the returned `message_id`. If the acceptance response is lost, the CLI reports an error after retaining the exact envelope in this machine's outbox. Recover that hash from the reported result or the outbox and use `retry MESSAGE_ID`; repeating `send` expresses a second deliberate message. A retry accepts only the retained envelope and cannot retarget its nexus.

Inspect delivery with `status MESSAGE_ID`. Read the other coordinator with `inbox --address '{"endpoint_id":"OTHER_ID"}'`, then separately acknowledge retrieval with `acknowledge MESSAGE_ID --address '{"endpoint_id":"OTHER_ID"}'`. Use `reply MESSAGE_ID --from other 'Progress report'` to prepare and submit a fresh message to the original exact sender. JSON addresses are emitted by coordinator creation; use the whole returned address if its shape includes additional fields. Reconnect with `coordinator other --endpoint-id OTHER_ID`; a fresh endpoint ID creates a different inbox.

Use `room create standup`, then `room subscribe --room-name standup --address 'JSON_ADDRESS'` for each participant. Send with `send --from lead --room-name standup --topic build/core 'Build update'`. `room members`, `room unsubscribe`, `history` and `topics` accept explicit `--room-name` or `--room-id`. `withdraw MESSAGE_ID` cancels future attempts under the evidence rules above. Each subcommand's `--help` shows its required selectors.

## Native threads and workers

Discover native UUIDs with `session discover` (MCP `discover_sessions`, read-only via the pinned Harness) or through the harness itself. Any extant native session is addressable directly by its exact address `{"machine_id":"MACHINE_ID","harness":"claude","session_id":"NATIVE_ID"}` without prior registration: its first use adopts it in the nexus under `<harness>-<session_id>` once its machine confirms existence, without changing its native name. To assign a chosen handle (and attempt one native rename), register explicitly with `register --address '{"machine_id":"MACHINE_ID","harness":"claude","session_id":"NATIVE_ID"}' --handle worker --cwd /absolute/workspace`. Use the machine ID returned by initialization. For Codex set `harness` to `codex` and provide `--app-server-endpoint unix:///absolute/socket`. Registration never starts or reconfigures an app server: Codex registration accepts live management at the given endpoint, or a saved unloaded thread at the default app-server endpoint Harness reports unless it was already marked `unmanaged`. Unknown management refuses registration; a temporary connection failure keeps previously accepted mail pending. `mark-unmanaged --address 'JSON_ADDRESS'` explicitly records known loss and cancels retryable incoming and outgoing copies. Fresh positive registration restores eligibility for new mail without replaying cancelled copies.

Native message delivery, observation and evidence-only reconciliation use the generic `harness.v1` adapter. Folded owns durable envelopes, exact routing, no-replay fences and owned-worker custody. Harness owns the native input seam. A queue receipt never establishes delivery. A confirmed native user-input receipt remains positive even if adapter cleanup fails. Missing or malformed output after a helper started is uncertain, with no fallback transport. A native session that cannot be positively observed remains pending rather than being bounced merely because a bounded lookup found nothing.

Each machine requires an explicitly qualified artifact profile at `MACHINE_STATE/harness.json`. The profile contains `protocol` (`harness.v1`), absolute `python`, `python_sha256`, absolute artifact `root` and `entrypoint`, a `sha256` object mapping relative artifact paths to SHA-256 digests, `qualified_operations` mapping `claude`, `codex` and optionally `agy` to independently qualified operation names, and `qualified_features` mapping vendors to qualified feature-name lists. Operations that use Harness's shared same-session revival path additionally require `shared_revival` in `qualified_features` (`deliver`, `rename` and `compact` for `claude`; `deliver`, `rename`, `compact`, `settings_update`, `context_usage` and `settings_read` for `codex`; `deliver`, `settings_update` and `compact` for `agy`). Keyset session discovery requires `keyset_sessions`; named or registered worker creation requires `worker_name`; automatic exact-cwd workspace trust writes require `trust_apply` (mandatory for every `agy` start); optional direct-to-operator Fenric permission availability URLs and coordinator `approvals/fenric` push alerts require `fenric_availability` for `agy`; and cold Codex managed-daemon startup during `worker start` requires `daemon_ensure` in `qualified_operations.codex`. Live interactive Claude terminal input is currently unavailable; the adapter returns an explicit pending capability gap. Pin the entrypoint (`harness`), `harness_library.py`, `harness_runtime.py`, `harness_api.py`, `harness_core.py`, `harness_worker.py`, `harness_storage.py`, `harness_providers.py`, `harness_controls.py`, `harness_maintenance.py`, `harness_proxy.py`, `harness_lock.py`, `requirements.txt`, `harness_agy.py`, `harness_agy_acp.py`, `harness_agy_store.py` (the three `agy` modules are required for every `agy` call) and every other executable local module. The entrypoint stays required and hashed even though Folded never executes it directly. No credentials belong in this file. Dependency identities and native CLI versions are recorded during artifact qualification; the runtime hash checks do not independently hash the installed distribution tree. Requalify after changing that environment. File hashes are checked before calls; the profile's capability declarations are qualification evidence supplied during installation, not automatic proof that vendor behavior works. Missing, changed or unqualified configuration returns unavailable. Source-package installation alone does not configure a live adapter.

For each call, Folded launches its small child adapter (`folded/harness_call.py`) in Python isolated mode (`-I`) using the profile's exact Harness virtual environment interpreter, passing only the verified artifact root. The child checks `harness_library.py`'s resolved origin inside that root before importing and calls `harness_library.execute` once over bounded stdin/stdout JSON, keeping per-call environment isolation, artifact pinning and the parent's process-group deadline and cleanup supervision. The child inherits the ordinary native environment, including an absent or explicitly selected `CLAUDE_CONFIG_DIR`, `CODEX_HOME`, vendor CLI `PATH` and shared `HARNESS_STATE_DIR`. Explicit lifecycle configuration overrides also select the adapter's Claude namespace (create, stop and cancel inherit the base environment). Folded does not copy trust, create credentials or isolate its locks from the human harness CLI. Model and effort remain native session settings. `folded guide harness --state PATH` reads `API.md` from the selected artifact root and reports its digest separately.

Routine revival of any extant session is normal delivery through Harness's single shared same-session revival path (`shared_revival`). Delivery readiness checks session existence; Folded sends no identity guard of its own, and native start stamps are reported evidence only, never Folded custody. Harness owns the exact-session check, revival and refusals for live interactive Claude terminals, ambiguous identity or sessions active under another driver. There is no direct-delivery fallback for an unavailable adapter capability. Native permission/input requests remain for the native user to resolve.

A previously registered Codex route can revive its exact session when the same endpoint answers and saved identity remains available; registration accepts live management at the given endpoint or a cold saved thread at Harness's default endpoint (unless already `unmanaged`). A partial storage search cannot negate a positive exact native association. Reconciliation accepts full session-bound `user-input` receipts from `vendor-transcript` (including `agy-user-request-v1` for `agy`) under its normal 32 KiB budget, and checks only bounded native history. A just-sent delivery that returned uncertain gets one priority evidence-only reconciliation after two seconds ahead of the backlog rotation (alternating so neither starves) before entering the two-to-sixty-second backoff. Input older than the adapter's retained tail can remain uncertain indefinitely; this never authorizes resend. An explicit correlated recipient acknowledgment can still establish delivery. Transport batches have a byte limit; an oversized accepted envelope remains visibly pending and intact while later fitting copies may proceed. Delivery is best effort, without a strict per-recipient ordering guarantee.

`worker start --harness claude --cwd /absolute/workspace --model opus --effort medium --prompt 'Wait for messages.'` creates a fresh attachable native background session with ordinary native permissions. Explicit `--model` and `--effort` are required for `claude`, `codex` and `agy`; no provider default is ever used, and unsupported route overrides are rejected rather than silently ignored. With `--nexus`, `worker start` registers the new worker by default under a unique Harness-generated or explicit name (requires `worker_name`; pass `--no-register` to skip registration). Before launching a Claude worker, Folded runs Harness's exact-cwd workspace trust check (`worker_trust`; writing an untrusted directory requires `trust_apply` in the machine profile). Codex start additionally takes `--app-server-endpoint` and accepts Codex-only `--sandbox read-only` and `--approval-policy`; if connecting to the socket fails with a missing or refused socket, Folded asks the pinned Harness for `daemon_ensure` once within the original launch deadline (requiring `daemon_ensure` in `qualified_operations.codex`; Harness admits only its exact canonical default managed socket) and retries once before `thread/start`, while custom endpoints still require an already-running app server. Codex `thread/start` must confirm matching effective settings before naming or input. Claude background dispatch lets the native CLI generate its session identity. Folded retains a separate launch-attempt token, passes a unique display name, then binds the returned short ID only after verifying the full native session UUID, name, workspace, background kind and start identity. `worker list` returns the worker registry separately from `launch_attempts`; inspect each record’s state and native evidence, including preserved historical uncertainty. An attempt token is not a native address. Start is a deliberate creation operation: after an ambiguous response inspect both collections and the native client before considering another creation. No failure triggers automatic retry. `worker start --harness agy --cwd /absolute/workspace --model MODEL --effort LEVEL` creates a Harness-owned Antigravity session in verified session-local Auto mode through Harness `create`; it needs the machine's profile to qualify `create`, `worker_trust` and the agy `trust_apply` feature, because Harness agy creation may add the exact workspace to agy's trusted workspaces. Its name is Harness metadata, its initial input is `uncertain` when a prompt is sent (`not-requested` when empty) and every delivery stays `uncertain` until a native transcript receipt is reconciled, clean revival restores confirmed session-local Auto mode with pre-input readback, `session cancel` cancels an active agy turn and pending permission callbacks (cancelled only, never allow/deny) without closing the frontend, `session activity` and `session list` expose pending permission queues (with optional Fenric `availability` URLs when `fenric_availability` is qualified and configured, or `resolution: unavailable` otherwise), `provider update` (CLI only) and `release check` are supported for `agy`, and rename, snapshot and Folded-mediated permission approval remain unavailable for `agy`. The agent guide (`folded guide`) states the full agy limits. Stop with `worker stop --address 'JSON_ADDRESS'`; only a recorded Folded-created worker can be stopped (Claude stop acts only on a live managed background job of that exact session without reviving it; `agy` stop closes the owned session through Harness `stop` and records `stopped` only on verified cleanup `ok` or `not_needed`). No raw PID kill or permission override is used. Stopping a worker ends its current native execution and leaves its mail retained. Active delivery may wake that same exact session again when mail is pending. Withdraw pending messages or unsubscribe from a room to stop future delivery attempts; stop is not a persistent delivery hold.

## Observe registered native sessions

MCP exposes `session_list`, `discover_sessions`, `session_trace`, `session_snapshot`, `session_activity`, `session_quiescence`, `session_cancel` (`agy` only), `session_name_sync`, the five existing-session controls (`session_context_usage`, `session_settings_read`, `session_settings_update`, `session_compact`, `session_compact_status`), `machine_inventory`, `release_check`, `maintenance_plan`, `provider_update`, `events_status` and `guide`; CLI exposes the corresponding `session`, `machine`, `maintenance`, `events` and `guide` subcommands. Select the destination nexus explicitly. A participant selector is a current handle or exact native address `{machine_id, harness, session_id}` (never an arbitrary filesystem path): `session_trace`, `session_snapshot`, `session_activity`, `session_cancel` and existing-session controls adopt an unregistered extant native session on first use, while `session_list`, `session_quiescence` and `session_name_sync` act on existing nexus participants only. Coordinator endpoints have no native trace or terminal snapshot. Run `folded guide` or call MCP `guide` for the complete current tool reference.

Enumeration queries only registered native targets through their destination machine route. It supports a literal handle/session/cwd query and stable handle/session-ID/machine-ID sort. Results default to 100 sessions, at most 500, and a shared ten-second deadline. Unobserved targets remain unknown, not absent. No unrelated roster rows or vendor-wide totals are exposed. Native observation timestamps do not establish project activity; unavailable timestamps stay null.

Trace and snapshot default to 32 KiB, at most 256 KiB, with at most 500 events. Limits cover the complete public JSON response. Results identify partial, truncated and unavailable evidence. Claude terminal-log snapshots are partial terminal history, not atomic rendered screens. Unsupported Codex snapshots stay unavailable. Default diagnostic reads never start a daemon, revive a session or deliver input. The explicit separately qualified snapshot viewer option below discloses its possible same-session reload effect. They can contain private text from the selected session: known credential syntax and terminal controls are filtered, but arbitrary prose is not guaranteed secret-free. The trusted installation's existing caller access scope is unchanged.

### Try disposable diagnostics

Run this from the source checkout to create temporary synthetic participants and an owned loopback server:

```sh
./bin/python project/examples/diagnostics_demo.py --interactive
```

The script prints actual CLI commands for its generated state and nexus, plus session enumeration, a partial trace, partial terminal history and an unavailable Codex snapshot. Its peer is explicitly synthetic, with no native CLI or model call. Delivery is disabled. Run the printed commands while the prompt waits, then press Enter to stop its recorded server and remove temporary state. Omit `--interactive` for the same self-contained observation and cleanup as JSON. This demonstrates the Folded consumer and public surfaces; it is not live harness qualification or a profile to copy to production.

## Multiple machines and nexuses

Run a separately initialized server on each machine. A satellite joins with `nexus join --nexus HOST_NEXUS_ID --url https://host.example`, registering its own reachable advertised HTTPS origin with the host. The host must be able to contact that satellite for native execution. Select the destination NexusID for every messaging operation; joined clients connect directly to that nexus's host. One server can host and join several nexuses concurrently, and a native triplet can have different handles in each. No nexus forwards mail to another nexus.

Persist the machine directory to retain MachineID, nexus associations, exact CLI outbox envelopes, worker records and executor evidence. Restart `serve` with that directory to resume pending delivery and reconcile uncertain attempts automatically, without sender resubmission. Unavailable recipients and unresolved evidence are revisited with a bounded backoff of two to sixty seconds; a fresh positive registration clears availability backoff. An unready probe does not mint another transmission attempt or duplicate an unchanged readiness observation. If readiness changes before input and delivery returns pending, the retry interval still grows toward sixty seconds. A possible native write is never replayed merely because a response was lost. Do not clone a machine directory onto another running machine: two copies share an identity. A responding old URL refuses a conflicting rebind, but offline clone detection is not provided. Moving a native transcript to a different MachineID does not redirect accepted mail. `nexus rename` changes only a label; `nexus evolve` reports the unimplemented evolution stub and performs no migration.

## FoldedSpace

Export a fresh portable plugin bundle:

```sh
./bin/python -m folded.cli plugin --output /tmp/FoldedSpace --url https://folded.example
```

Export refuses an existing directory. Its plugin display name is `FoldedSpace`; `mcp.json` contains only the `folded-space` server at the selected `/mcp` URL. Export does not install, publish or deploy. ChatGPT access needs a reachable HTTPS service and a separately authorized plugin installation.

The MCP tools expose explicit nexus selection, participants, rooms, messages and native worker lifecycle. Keep one coordinator endpoint ID per nexus. Prepare a message or reply once, retain the full returned envelope, and submit that same envelope on every retry. Reading an inbox is separate from acknowledging it. MCP session reconnect does not create, merge or replace coordinator identity.

Automated validation uses isolated HTTP/MCP services, fake native CLIs, Unix sockets and temporary transcripts. It does not establish live vendor interoperability, actual native permission interactions, ChatGPT installation or manual product acceptance. Those remain operator checks before live rollout.

## Native interoperability checks before live use

The installed Claude help and [current vendor agent-view documentation](https://code.claude.com/docs/en/agent-view) establish the agents JSON flags, native background IDs, state fields and restart of stopped background sessions. Verify transcript user-input receipts on an isolated installed Claude session before relying on automatic positive delivery evidence. Native peer messages may be annotated, held, refused or dropped by inbound policy; absent exact user evidence remains uncertain. Start stamps are reported evidence only, never Folded delivery custody: Harness's shared revival path owns exact-session verification and refusal.

Cold Codex queue survival across subscriber disconnect/unload and the native effect of disconnecting with an outstanding approval remain unverified on the installed app server. Before live use, resume an isolated unloaded thread, queue one uniquely identified message, disconnect, wait beyond the native unload delay, and inspect native items and queued submissions. Separately inspect a pending native approval through the normal native client. Folded sends no approval response and makes no claim about the server’s disconnect policy. These are operator acceptance probes, not results established by the fake endpoints.

A definite native launch refusal, such as a missing executable, remains visible as a `refused` creation record rather than a running or unconfirmed worker. No native worker exists to stop for that record. A possibly issued launch stays unconfirmed and requires inspection before another deliberate start. An operator attaching during a native wake can still race the final liveness check; avoid concurrent native attach/restart while that wake is settling. Inspect native start timestamps before and after an isolated respawn when qualifying live use, since the asynchronous refresh timing is not established by synthetic fixtures.

The successor contract accepts at most 65536 UTF-8 prompt bytes. Folded reserves smaller batches with room for its envelope header and escaped request; an individually oversized accepted envelope stays intact and pending while fitting later mail proceeds. No input is split or replayed.

`session_snapshot` defaults to strict observation. Optional `allow_attach=true` (`--allow-attach` in the CLI) requires a separately qualified `attach_snapshot` feature for the vendor. For Codex it opens a temporary exact-session, no-input viewer after positive loaded proof, with bounded `rows` (10–200) and `cols` (20–500). A concurrent unload can cause this same UUID to reload; the returned lifecycle evidence discloses that race. It requests no daemon start or unarchive. This optional effect is why the MCP tool does not advertise itself as always read-only. Strict unavailable snapshots are reported honestly.

Claude's native running-process and stopped-job stamps can differ; Folded records start stamps as observational metadata only and relies on Harness's `shared_revival` path for exact-session revival and refusal rather than enforcing start-stamp custody itself. Ordinary verified revival needs no approval gate.
