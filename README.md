<p align="center">
  <img src="art/svg/folded-space-logo-horizontal-color.svg" alt="Folded Space" width="480" />
</p>

# Folded Space

> **Preview:** Folded Space is in early preview (`0.5.1`, source-available Git checkout; there is no public package registry or binary installer channel yet). Features, commands and tool schemas may change without notice, and no guarantees are made. Feedback is welcome via [GitHub Issues](https://github.com/wolfmcnally/folded/issues).

**One point of contact for many agents, across harnesses and machines.** With Folded Space, you can ask a single **Chief-of-Staff / Factotum** to assign work, follow up, and gather results from agents running in different harnesses on different devices. A **ChatGPT Dot** can fill that role today through the FoldedSpace MCP connector.

**Agents can coordinate with each other, too.** Within the same nexus, an agent with Folded Space access can message another agent, start a new worker, or steer an existing worker when its host and harness support the operation. They don't have to relay every handoff through the Chief-of-Staff.

**For trusted environments only.** Restrict access to people, devices, and agents you trust to use the messaging and worker controls. Communication across separate trust boundaries (for example, my agents working with your agents without joining the same trusted environment) is future work. See [Trust boundaries](manual/src/index.md#trust-boundaries).

Nexus-owned queues retain messages through disconnection in a trusted environment and expose delivery evidence without interpreting completion of requested work. The ChatGPT plugin is **FoldedSpace**, its MCP server is **folded-space**, and the package and CLI are `folded`. Supported native harnesses are **Claude Code**, **OpenAI Codex**, **Antigravity (AGY)** and **Grok Build**; see [supported harnesses](manual/src/index.md#supported-harnesses) for exact per-harness capabilities and limits.

See [direct MCP setup for supported harnesses](manual/src/installation_runbook.md#direct-mcp-setup-for-supported-harnesses) to connect Claude Code, OpenAI Codex, Antigravity and Grok Build directly to `folded-space`, [connecting ChatGPT and a ChatGPT Dot](manual/src/installation_runbook.md#connecting-chatgpt-and-a-chatgpt-dot) for ChatGPT over OpenAI Secure MCP Tunnel or HTTPS, [connecting Grok Bots over Tailscale and per-bot webhooks](manual/src/installation_runbook.md#connecting-grok-bots-over-tailscale-and-per-bot-webhooks) for Grok Bots, and [global instructions for agents](manual/src/installation_runbook.md#global-instructions-for-agents) for a minimal example you can copy into your harnesses.

![Folded Space: one Chief-of-Staff coordinates agents across harnesses and devices; agents can also message, start, and steer each other through a shared nexus in a trusted environment.](docs/folded-space-overview.png)

## Quick start

folded `0.5.1` is distributed as a Git source checkout only (locked in `project/pyproject.toml` and `project/uv.lock`; there is no PyPI or binary installer channel yet). Prerequisites are a Unix environment with native sockets (qualified on macOS arm64; Linux and Windows are not qualified), `uv` `>= 0.9.26` and managed Python `3.11` (`>= 3.11` runtime). Setup stays isolated in `project/.venv` and makes no global install, background service, credential or plugin changes.

```sh
git clone --branch v0.5.1 https://github.com/wolfmcnally/folded.git
```

```sh
cd folded
```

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

Expect `SETUP PASS` from `./bin/setup` and a JSON summary with `server_stopped: true` and `temporary_state_removed: true` from the offline-safe disposable same-machine smoke check. That walkthrough tests local coordinator messaging in temporary state only and is separate from running or messaging a real native worker, which requires a separate local checkout of [Harness `v0.3.2`](https://github.com/wolfmcnally/harness/releases/tag/v0.3.2) (issues: [Harness Issues](https://github.com/wolfmcnally/harness/issues)) and a qualified `harness.v1` profile (`harness.json`). For CLI/MCP/RPC rules and refusal meanings run `./bin/python -m folded.cli guide`; for full setup, Harness pinning, native qualification and troubleshooting see [quick start and installation](manual/src/index.md#quick-start-and-installation), the [manual](manual/src/index.md), the [installation and operations guide](manual/src/installation_runbook.md), [project/](project/README.md) and [brand artwork](art/README.md).

Run `./bin/test` for the product test suite or `./bin/check all` for lint, formatting, tests, shell-syntax and manual validation. Try the [disposable coordinator walkthrough](manual/src/index.md#try-a-disposable-coordinator-walkthrough) for generated commands, delivery observations and cleanup.

## Licensing

First-party product code and documentation in this repository are licensed under the source-available license in [LICENSE](LICENSE) (`Copyright (c) 2026 Wolf McNally`):

- **1–9 authorized users:** free for internal commercial and non-commercial use and modification.
- **10–100 authorized users:** USD $500/year commercial license; Folded includes Harness with no second fee.
- **101+ authorized users:** contact [wolf@lockedlab.com](mailto:wolf@lockedlab.com) for terms.
- **How users are counted:** the greatest number of distinct people authorized at one time to operate the software for your organization's rollout (not concurrent logins), counted once across both Folded and Harness, including contractors with operating access. Bots/agents are not counted separately, and people who merely receive outputs are not counted (for example, a 6-person authorized rollout inside a 200-person company qualifies for free use).
- **Billing and privacy:** honor system via self-reporting and manual invoicing through [wolf@lockedlab.com](mailto:wolf@lockedlab.com); no license server, usage telemetry or license data collection.
- **Internal use vs. redistribution:** internal use and modification within your tier are permitted; redistributing the software or offering it as a hosted/managed service to third parties requires a separate written agreement. GitHub platform permissions (viewing, cloning, forking) are unaffected.

[Agentic Coding Starter](https://github.com/wolfmcnally/agentic-coding-starter) is a separate MIT-licensed project. Starter-derived tooling and support files listed in [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) (MIT License), along with third-party dependencies, bundled assets and pinned reference excerpts, remain under their own upstream licenses and notices outside these product-only terms.
