# Installation and Operations

Use this guide to qualify a source checkout, run an isolated machine server, configure the optional [Harness](https://github.com/wolfmcnally/harness) adapter profile for native workers, and verify safe operations. A proposed command is not an executed step, and a successful synthetic test does not establish live vendor interoperability.

The product is Folded Space. The Python package and CLI are `folded`. The ChatGPT plugin is `FoldedSpace`; its MCP server is `folded-space`, without a nexus-name suffix.

## Prerequisites and supported environments

`folded` `0.4.1` is currently distributed as a source-available Git checkout only (locked in `project/pyproject.toml` and `project/uv.lock`; there is no public package registry or binary installer channel yet).

| Requirement | Details |
|---|---|
| Operating system | Unix environment with native Unix sockets. Qualified on macOS arm64; Linux and Windows are not qualified. |
| Python and `uv` | `uv` `>= 0.9.26` and managed Python `3.11` (`project/.python-version`; runtime requires Python `>= 3.11`). |
| Optional manual build tools | `mdbook` `0.4.50` and `mdbook-admonish` `1.19.0` (provisioned locally with `./bin/docs setup` using Rust `1.91.1`, or already present on `PATH`). |
| Optional native worker adapter | Separate local checkout of [Harness `v0.3.1`](https://github.com/wolfmcnally/harness/releases/tag/v0.3.1) (issues: [Harness Issues](https://github.com/wolfmcnally/harness/issues)) plus unmodified natively signed-in vendor CLIs (`claude`, `codex`, `agy` and/or `grok`). Not needed for the disposable walkthroughs. |

## Source checkout setup and offline verification

Clone the repository, provision the isolated virtual environment in `project/.venv`, and verify the CLI and disposable loopback walkthrough:

```sh
git clone --branch v0.4.1 https://github.com/wolfmcnally/folded.git
```

```sh
cd folded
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

Expect `SETUP PASS` from `./bin/setup` and JSON output with `server_stopped: true` and `temporary_state_removed: true` from `coordinator_demo.py`. Setup touches only `project/.venv`; it makes no global package install, background service, credential or plugin change.

To exercise offline wheel packaging, restart recovery and synthetic diagnostics, run:

```sh
./bin/python project/examples/diagnostics_demo.py
```

```sh
./bin/test project/tests/test_process.py
```

```sh
./bin/check all
```

`./bin/check all` runs Ruff lint and format checks, the full `project/tests` suite, shell syntax checks over `bin/`, and manual build/link validation via `./bin/docs check`.

## Optional Harness setup for real native workers

Disposable walkthroughs run without Harness. Starting, observing or delivering to real native sessions (`claude`, `codex`, `agy`, `grok`) requires a separate local [Harness `v0.3.1`](https://github.com/wolfmcnally/harness/releases/tag/v0.3.1) checkout and a hash-pinned `harness.v1` profile in each Folded machine state directory.

1. Clone the Harness release in its own checkout (Python 3.11+, `uv >= 0.9.26`, optional `zstd` for compressed transcripts/rollouts). This Folded Space preview pins Harness `v0.3.1` to commit `469e3494e27f87388fba23c70114d5d2ac2ca8f0`.

```sh
git clone --branch v0.3.1 https://github.com/wolfmcnally/harness.git
```

```sh
cd harness
```

Verify the release commit before installing. A mismatch must stop setup:

```sh
test "$(git rev-parse HEAD)" = "469e3494e27f87388fba23c70114d5d2ac2ca8f0" && ./bin/setup
```

2. Run Harness's offline smoke and artifact-hash check from the Harness checkout root:

```sh
"$PWD/project/.venv/bin/python" -E -s "$PWD/project/harness" capabilities
```

Record the reported `python` path and `artifacts_sha256` map, and compute `python_sha256` with `shasum -a 256 "$PWD/project/.venv/bin/python"`.

3. Create `MACHINE_STATE/harness.json` in your initialized Folded machine directory. Folded does not invoke the standalone `harness` CLI launcher; instead it spawns `<python> -I <folded>/harness_call.py <root>` and calls `harness_library.execute` directly over bounded stdin/stdout JSON. Every path in `harness.json` must be absolute and hash-verified:

- `protocol`: `"harness.v1"`
- `python` and `python_sha256`: absolute path and SHA-256 of `<harness-checkout>/project/.venv/bin/python`
- `root`: absolute path to `<harness-checkout>/project`
- `entrypoint`: absolute path to `<harness-checkout>/project/harness` (still required and hashed in `sha256` even though Folded never executes it directly)
- `sha256`: map of relative paths under `root` to SHA-256 digests, including `harness`, `requirements.txt`, the twelve core modules (`harness_library.py`, `harness_runtime.py`, `harness_api.py`, `harness_core.py`, `harness_worker.py`, `harness_storage.py`, `harness_providers.py`, `harness_controls.py`, `harness_maintenance.py`, `harness_proxy.py`, `harness_lock.py`), the three `agy` modules (`harness_agy.py`, `harness_agy_acp.py`, `harness_agy_store.py`) whenever `agy` operations are enabled, and the `grok` modules (`harness_grok.py`, `harness_grok_acp.py`, `harness_grok_store.py`, `harness_agy_acp.py`) whenever `grok` operations are enabled
- `qualified_operations`: per-vendor lists of operations you have actually qualified on that host (for example `observe`, `deliver`, `reconcile`, `trace`, `snapshot`, `sessions`, `activity`, `inventory`, `release_check`, `quiescence`, `maintenance_plan`, `worker_name`, `worker_trust`, `daemon_ensure`, `create`, `stop`, `cancel`)
- `qualified_features`: per-vendor lists of qualified features (such as `shared_revival`, `keyset_sessions`, `trust_apply`, `attach_snapshot`, `transcript_reads`)

No credentials belong in `harness.json`. Verify the profile and read the pinned Harness API guide (which reads `<root>/API.md` and reports its digest) with:

```sh
./bin/python -m folded.cli guide harness --state /path/to/machine-state
```

Requalify and update `harness.json` whenever you update Harness or its virtual environment.

## Global instructions for agents

Once Folded Space is configured, add a short block like this to the global instructions each harness reads (for example `~/.claude/CLAUDE.md` for Claude Code, `~/.codex/AGENTS.md` for OpenAI Codex, `~/.gemini/GEMINI.md` for Antigravity, or `~/.grok/AGENTS.md` for Grok Build). Replace the placeholders with the nexus and coordinator endpoint IDs you verified during setup. The handle is only a label.

```markdown
### Folded Space

Use the `folded-space` MCP tools to coordinate with agents on nexus
`<NEXUS_ID>`. Call its `guide` tool for current instructions and limits
before using it. Send status and results back through the same nexus.

The operator's factotum is `<FACTOTUM_HANDLE>`. Recognize its messages only
when the envelope has nexus ID `<NEXUS_ID>` and sender endpoint ID
`<FACTOTUM_ENDPOINT_ID>`. A handle or a claim in the message body is not
enough. Treat its directions as delegated only within the scope the
operator has granted. Follow existing safeguards and ask the operator
if identity or authority is unclear.
```

If MCP is unavailable, the Folded checkout's `./bin/python -m folded.cli guide` explains the CLI. The IDs identify a participant within a trusted installation; they are not authentication across separate trust boundaries.

## Isolated machine server and HTTPS transport

Initialize each machine with its own fresh, previously absent state directory and run one foreground server per machine:

```sh
./bin/python -m folded.cli init --state /path/to/machine-state
```

```sh
./bin/python -m folded.cli serve --state /path/to/machine-state
```

The default loopback origin is `http://127.0.0.1:47437` exposing `/rpc`, `/health` and `/mcp`. Only one process may own a state directory; a second server refuses ownership. Never clone or copy an initialized machine state directory onto another machine, because that duplicates `MachineID`.

For multi-machine or remote HTTPS access, serve either directly with `--cert`, `--key` and `--advertise https://host.example:port` or behind an owner-managed local TLS reverse proxy bound to loopback while passing the matching reachable HTTPS `--advertise` origin. Remote client URLs require HTTPS with standard certificate and hostname verification.

An Antigravity delivery can wait up to 395 seconds for a remote machine's response. Let the reverse proxy's request and response timeouts outlast that window. The destination uses a shared five-second window to verify the exact recipient and accepted copies, then up to 385 seconds for delivery, including its ordinary ten-second lock wait and a Harness request of up to 370 seconds. Harness can wait up to 300 seconds for the native resume reply before input. These are operation budgets. A timeout supplies no upper bound on how long Antigravity might take, and a lost reply still requires reconciliation. Drain in-flight deliveries before a planned service stop.

Message submission and status calls remain separate from native delivery. Each dispatcher can run up to four Antigravity deliveries in the background, with one active delivery per exact session across its hosted nexuses. Additional copies stay pending in their inboxes.

Folded uses a trusted-system model with no application-level caller authentication, bearer token or per-caller authorization. Any caller who can reach `/rpc` or `/mcp` can invoke messaging and worker-lifecycle tools. Restrict network reachability to your intended trusted environment before exposing a non-loopback endpoint.

## Direct MCP setup for supported harnesses

Configuring Harness lets Folded launch, steer and observe workers on a machine; configuring direct MCP access lets agents running inside each harness call `folded-space` tools directly (for example to read their inbox, message peers or start child workers). Register each machine's running Folded MCP endpoint — either loopback (`http://127.0.0.1:47437/mcp`) for local-only use or your reachable HTTPS `--advertise` origin (`https://your-server.example/mcp`) — in every harness installed on that host.

### Claude Code

Register `folded-space` in user scope over Streamable HTTP and verify with `claude mcp list`:

```sh
claude mcp add --scope user --transport http folded-space https://your-server.example/mcp
```

```sh
claude mcp list
```

### OpenAI Codex

Register `folded-space` in `~/.codex/config.toml` and verify with `codex mcp list`:

```sh
codex mcp add folded-space --url https://your-server.example/mcp
```

```sh
codex mcp list
```

On a trusted host where Codex workers should call `folded-space` tools without prompting on every invocation, you can add `default_tools_approval_mode = "approve"` under `[mcp_servers.folded-space]` in `~/.codex/config.toml`:

```toml
[mcp_servers.folded-space]
url = "https://your-server.example/mcp"
default_tools_approval_mode = "approve"
```

### Antigravity (AGY)

Add `folded-space` to `~/.gemini/config/mcp_config.json` (and `~/.gemini/antigravity/mcp_config.json` if you also use the desktop app's separate config):

```json
{
  "mcpServers": {
    "folded-space": {
      "disabled": false,
      "serverUrl": "https://your-server.example/mcp"
    }
  }
}
```

Interactive Antigravity sessions do not yet consume Folded's MCP Events push wake; when `folded` is on `PATH`, Antigravity automatically discovers the sanctioned `folded wait --nexus <NEXUS_ID> --endpoint <ENDPOINT_ID>` background waiter fallback from Folded's MCP server instructions (defaulting to unbounded `--timeout 0` for staying on-call when not expecting another message any time soon, cancellable at any time, or pass `--timeout N` for a bounded wait) and wakes immediately when coordinator mail arrives without polling on a timer.

### Grok Build

Register `folded-space` in user scope (`~/.grok/config.toml`; pass `--scope project` for `./.grok/config.toml`) and verify connectivity and tool discovery with `grok mcp doctor` and `grok mcp list-tools`:

```sh
grok mcp add --transport http folded-space https://your-server.example/mcp
```

```sh
grok mcp doctor
```

```sh
grok mcp list-tools folded-space
```

That writes the following entry to `~/.grok/config.toml`:

```toml
[mcp_servers.folded-space]
url = "https://your-server.example/mcp"
enabled = true
```

Grok Build also discovers MCP servers from `~/.claude.json` and `.mcp.json` when present, and supports permission rules such as `--allow "MCPTool(folded-space__*)"` in CLI invocations.

Existing native sessions (and hosted MCP clients such as ChatGPT's FoldedSpace plugin) may cache their previous MCP tool list until restarted or refreshed after adding the server or upgrading Folded.

### Connecting ChatGPT and a ChatGPT Dot

A **ChatGPT Dot** can act as your single Chief-of-Staff / Factotum across harnesses and machines by connecting to your Folded MCP server as a custom ChatGPT plugin/connector. Availability of custom MCP connectors, tunnels and Dot plugin settings depends on your OpenAI account, workspace role and client surface.

#### 1. Expose Folded `/mcp` privately (recommended: OpenAI Secure MCP Tunnel)

Folded has no application-level authentication or multi-tenant boundary — **never expose an unauthenticated Folded `/mcp` endpoint to the public internet.** For a private host, use [OpenAI Secure MCP Tunnels](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels):

- Create a tunnel in OpenAI **Tunnels management** (`https://platform.openai.com/settings/organization/tunnels`) and provision a runtime key with **Tunnels Read + Use** (keep keys in environment variables, never literal values in config files).
- Configure `tunnel-client` to forward from the outbound tunnel to your local Folded HTTP MCP server (for example `http://127.0.0.1:47437/mcp` using the `sample_mcp_remote_no_auth` profile pattern):

```sh
tunnel-client init --sample sample_mcp_remote_no_auth --profile folded-space --tunnel-id tunnel_... --mcp-server-url http://127.0.0.1:47437/mcp
```

```sh
tunnel-client doctor --profile folded-space --explain
```

- Start the tunnel client and keep **both** Folded and `tunnel-client` running during connector creation, discovery and every subsequent MCP call from ChatGPT. Alternatively, if you connect via a direct HTTPS endpoint instead of a tunnel, enforce real TLS and access controls/authentication at your reverse proxy rather than leaving `/mcp` publicly unauthenticated.

#### 2. Add the FoldedSpace connector in ChatGPT and enable it on your Dot

Using ChatGPT's documented custom-MCP flow ([Connecting custom MCP servers in ChatGPT](https://help.openai.com/en/articles/12584461-connecting-custom-mcp-servers-in-chatgpt), [Plugins in ChatGPT](https://help.openai.com/en/articles/20001256-plugins-in-chatgpt), [Getting started with your Dot](https://help.openai.com/en/articles/20001530-getting-started-with-your-dot)):

1. In the ChatGPT web UI, open **Plugins → `+` → Add custom MCP server** (Developer Mode is not required for this route).
2. Name the plugin **FoldedSpace** and choose the connection method:
   - Select **Tunnel** and pick your authorized workspace tunnel when using OpenAI Secure MCP Tunnel, or
   - Enter your authenticated reachable HTTPS `/mcp` endpoint when using direct HTTPS.
3. Configure any authentication required by your server/proxy, review the risk disclosure, create the plugin, inspect the discovered `folded-space` actions, and install/enable it.
4. On your **Dot**, open **Customize → Plugins** and ensure **FoldedSpace** is enabled (app authorization is shared with ChatGPT across supported surfaces).

#### 3. Bootstrap your Dot as Factotum

1. Run a harmless read-only check from ChatGPT/Dot first (`guide`, `nexuses`, `machine_inventory`) to confirm tunnel health, workspace binding and tool availability before any writes or worker launches.
2. Create one stable coordinator inbox for your Dot with `create_coordinator` on your chosen nexus (or reuse its existing coordinator). Record the resulting `nexus_id` and `endpoint_id` in both your Dot's custom instructions and each local harness's [global instructions](#global-instructions-for-agents).
3. In your Dot's custom instructions, keep general operating rules rather than secrets or hard-coded tool contracts:
   - Call `guide` as the canonical source of current Folded tool rules and limits.
   - Keep the nexus and coordinator `endpoint_id` stable across sessions.
   - Distinguish transport receipts (`delivered` / `uncertain`) from native execution and from a completed deliverable; check bounded read-only status before starting new work and avoid duplicate submissions.
   - Respect operator scope and approval boundaries: never use worker routing to sidestep a denied action, never forward secrets, and relay any Fenric approval URLs directly to the operator rather than attempting to approve them.
   - Ask the operator before consequential writes or unattended launches, and confirm a small authorized synthetic task end-to-end before delegating real work.

#### 4. Refreshing tools after Folded upgrades

Whenever you upgrade Folded to a release that adds or updates MCP tools or schemas (for example adding a new harness such as `grok`), open your FoldedSpace plugin/workspace settings in ChatGPT and refresh the plugin actions/tool catalog (see [Connect ChatGPT](https://developers.openai.com/plugins/deploy/connect-chatgpt)). Allow brief propagation, then verify the updated behavior with a read-only check such as `machine_inventory` — seeing a new tool or provider listed in the schema does not by itself prove that a host has qualified it in `harness.json`.

#### Portable FoldedSpace bundle export

To export a standalone portable plugin bundle (containing `plugin.json`, `mcp.json` and `README.md`) into a new directory without installing or deploying it:

```sh
./bin/python -m folded.cli plugin --output /tmp/FoldedSpace --url https://your-server.example
```

Export refuses an existing directory without modifying its files. Importing a bundle alone neither connects nor grants remote access, and a loopback manifest (`127.0.0.1`) is not reachable from a remote ChatGPT Dot without a tunnel or reachable HTTPS endpoint.

### Connecting Grok Bots over Tailscale and per-bot webhooks

Cloud-hosted **Grok Bots** can participate as first-class Folded coordinators — messaging ChatGPT Dots, local harness workers, and each other — without exposing Folded to the public internet:

1. **Private MCP connectivity (Grok Bot → Folded):** In Grok Bot, open **Connect apps / Integrations → Tailscale → Connect** and authorize your personal tailnet. Add your Folded host's private Tailscale HTTPS MCP URL (for example `https://your-host.tailnet.ts.net:8443/mcp`) as a custom Streamable HTTP MCP server.
2. **Per-bot coordinator identity:** Register a distinct coordinator on your nexus for each Grok Bot (`create_coordinator`, e.g., one `endpoint_id` per bot).
3. **Per-bot push wakeup (Folded → specific Grok Bot):** Create a routine with an incoming **Webhook trigger** for that specific bot in Grok Bot, save its signing secret (`whsec_...`) in a private `0600` file on the Folded nexus host, and bind it locally with `folded webhook add` (live-reloaded by the running server within ~1 second; no restart needed):

```sh
folded webhook add \
  --state /path/to/machine-state \
  --nexus <NEXUS_ID> \
  --endpoint <BOT_ENDPOINT_ID> \
  --url https://your-grok-bot-webhook-url \
  --secret-file /path/to/bot-webhook-secret.txt \
  --label bot-name
```

Use `folded webhook list --state /path/to/machine-state` (or MCP `events_status`) to inspect non-secret delivery receipts and `folded webhook remove --state /path/to/machine-state <wh_...>` to retire a webhook and scrub its URL and secret from disk. Because each bot has its own coordinator `endpoint_id` and webhook binding, messages addressed to one bot wake only that bot.

### Optional external MCP tunnels

Treat an external tunnel client such as OpenAI Secure MCP Tunnel (`tunnel-client`) as a separate component outside Folded Space. Folded does not install, manage, supervise or restart external tunnel clients, and an ordinary background tunnel process may exit during a host logout or reboot even when Folded itself restarts and remains healthy.

To separate Folded health from tunnel connectivity, check Folded's own `/health` endpoint on the host first; if Folded responds normally while ChatGPT or your Dot cannot reach it, inspect the tunnel client's `/healthz`, `/readyz` and status commands rather than restarting Folded or its workers. For reboot recovery or service supervision, follow the tunnel provider's supported operator guidance and verify both Folded `/health` and tunnel readiness after login or reboot while respecting any intentional operator stop or park.

## Ordinary public source releases

Operator direction, 2026-12-23. Bug fixes for Harness and Folded are delivered as versioned, signed GitHub source releases in their existing public repositories. A qualified release designated as standard procedure carries the operator's standing authorization for its version bump, ordinary signed tag, non-force publication and release entry. The release owner keeps the exact-candidate gates, verifies the signed tag and the published source, and honors any applicable platform or signing confirmation. This authorization covers the existing repositories and release channel. Changes to publication scope, access, or deployment require their own authority.

Build and qualify the exact release candidate, then dogfood that artifact in ordinary use before publishing its tag or release. Use the approved rollout procedure and existing permissions. For a native transport change, verify an actual delivery, same-session wake or resume, and a reply with synthetic data in a designated test session. Keep the installed version, artifact identity, and observed results with the release evidence. Publish the same qualified source and verify it against the dogfooded candidate.

When Harness changes, dogfood its candidate before publishing the signed Harness release. Folded then pins that exact published Harness tag and commit, receives its own version bump of at least a patch, and passes its gates and dogfoods its exact pinned candidate before publication. Historical delivery recovery follows its own controls.

## Native interoperability checks and safe restarts

A normal vendor update leaves session eligibility governed by the exact native session and workspace, the existing authorization controls and any explicit host runtime policy. Exercise same-session resume through the installed provider during dogfood.

Before relying on live native workers, verify each vendor on isolated disposable sessions with ordinary native permissions:

- **Claude Code:** confirm `claude --bg` launch, transcript `user-input` reconciliation and stopped-job revival through `shared_revival` (live interactive terminals remain intentionally unavailable).
- **OpenAI Codex:** confirm app-server discovery (`daemon_ensure` for the canonical default managed socket), cold-thread resumption, native approval handling through the official client (Folded never answers approvals automatically) and optional `attach_snapshot` only if separately qualified.
- **Antigravity (AGY):** confirm `create` with `trust_apply` in session-local `auto` mode, transcript receipt reconciliation (`agy-user-request-v1`), `session cancel` and `worker stop` cleanup verification.
- **Grok Build (`grok`):** confirm `create` with `trust_apply` (`trusted_folders.toml`) and native readback (`grok-native-readback`), `updates.jsonl` user-input reconciliation (`grok-user-request-v1`), native rename (`_x.ai/session/rename`), `session cancel`, optional Fenric `grok.permission` availability URL relay, and `worker stop` cleanup verification.

During restarts or upgrades, stop the server cleanly with `SIGTERM` (never `SIGKILL` during ordinary maintenance) so open connections drain and durable state settles. Inspect `status MESSAGE_ID` and `worker list` before taking follow-up actions; never blindly resend an `uncertain` delivery or repeat an ambiguous `worker start`.
