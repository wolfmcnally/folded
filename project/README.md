<p>
  <img src="../art/svg/folded-space-logo-horizontal-color.svg" alt="Folded Space" width="360" />
</p>

# Folded Space

Trusted message delivery for native coding-agent threads and FoldedSpace coordinator endpoints. The package and CLI are `folded`; the MCP server is `folded-space`.

From the repository root run `./bin/setup`, then `./bin/python -m folded.cli --help`. From this package directory `uv sync --locked` and `uv run --locked folded --help` provide the same CLI. Initialize an explicit fresh directory with `folded init --state PATH`, then run `folded serve --state PATH`. The default loopback port is 47437, with `/rpc`, `/health` and `/mcp` in one process. Runtime state is never inferred from ambient directories; always pass an explicit `--state PATH`. Agents should start with `folded guide`, which explains the CLI, MCP tools and the equivalent JSON RPC wire format, including attested Codex reviewer launches; `folded guide harness --state PATH` prints the API guide of the pinned Harness adapter that machine actually runs.

Create or join a nexus, select its returned NexusID explicitly, and register coordinator inboxes or address extant native threads directly (exact native addresses adopt on first use, or register explicitly for a custom handle). Sends retain one immutable envelope for retry. Pending mail survives restart; possible native input remains uncertain until correlated evidence resolves it. Native sessions retain their ordinary permissions. Native delivery and observational diagnostics require a hash-pinned qualified `harness.v1` profile in each machine state directory. Folded invokes each operation by launching its small isolated child (`folded/harness_call.py`) under the profile's pinned Harness interpreter (`-I`), verifying the pinned `harness_library.py` origin and calling `harness_library.execute` directly rather than executing the standalone Harness CLI. Missing or unqualified capabilities remain unavailable, with no fallback transport; passive observation never starts a daemon or revives a session, while delivery and active controls revive extant sessions through Harness's `shared_revival` path (leaving live interactive Claude terminals unavailable) and cold Codex worker launch can invoke qualified `daemon_ensure` once for the canonical default managed socket.

The [operator manual](../manual/src/index.md) covers the coordinator walkthrough, native eligibility, rooms, retries, multiple machines, HTTPS and plugin export. `folded plugin --output NEW_DIRECTORY --url HTTPS_ORIGIN` exports FoldedSpace without installation or deployment. Live rollout is separately authorized.

Do not clone a machine directory onto another running machine: it duplicates MachineID, and offline clone detection is not provided. Worker discovery includes unconfirmed and refused creation records; a refused launch is not a running native worker. The manual lists the native interoperability checks still required before live use.

Try the [disposable coordinator walkthrough](../manual/src/index.md#try-a-disposable-coordinator-walkthrough) for generated commands, delivery observations and cleanup.

The [disposable diagnostics walkthrough](../manual/src/index.md#try-disposable-diagnostics) uses owned temporary participants and a synthetic adapter to show partial and unavailable results. It makes no native model calls. Snapshot viewer attachment is an explicit separately qualified option, with a disclosed same-session reload race; default observation does not attach.
