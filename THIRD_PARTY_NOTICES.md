# Third-Party and Upstream Notices

This file inventories upstream and third-party components retained (verbatim or adapted) in this repository. Each component listed below remains governed by its own upstream license and copyright notice, outside the first-party source-available product terms in [LICENSE](LICENSE).

## Agentic Coding Starter (MIT License)

- **Upstream project:** https://github.com/wolfmcnally/agentic-coding-starter
- **Copyright:** Copyright (c) 2026 Wolf McNally
- **License:** MIT License (verbatim text preserved in [lib/agentic_starter/LICENSE](lib/agentic_starter/LICENSE))
- **Retained files in this repository (verbatim or adapted, remaining under the MIT License outside product-only terms):**
  - `.gitattributes` (verbatim)
  - `bin/_python-toolchain` (verbatim)
  - `bin/setup` (verbatim)
  - `bin/python` (verbatim)
  - `bin/docs` (verbatim)
  - `bin/check-shell-syntax` (verbatim)
  - `bin/test` (adapted for public product test execution)
  - `bin/check` (adapted for public lint, format, test, shell and manual gates)
  - `lib/agentic_starter/__init__.py` (verbatim)
  - `lib/agentic_starter/documentation.py` (adapted)
  - `lib/agentic_starter/test_runner.py` (adapted)
  - `documentation.toml` (adapted)
  - `manual/book.toml` (adapted)
  - `manual/src/documentation.md` (verbatim)

## Other Third-Party Components and Reference Notices

- **mdBook 0.4.50:** Mozilla Public License 2.0 (MPL-2.0) — [manual/MDBOOK-LICENSE](manual/MDBOOK-LICENSE) and [docs/mdbook-0.4.50/LICENSE](docs/mdbook-0.4.50/LICENSE).
- **mdbook-admonish 1.19.0** (including `manual/mdbook-admonish.css` and bundled notices): MIT License (`Copyright (c) 2022 Tom Milligan`) and bundled asset notices — [manual/ADMONISH-LICENSE](manual/ADMONISH-LICENSE) and [docs/mdbook-admonish-1.19.0/LICENSE](docs/mdbook-admonish-1.19.0/LICENSE).
- **MCP Python SDK v2 reference excerpt:** MIT License (`Copyright (c) Anthropic, PBC`) — [docs/mcp-sdk-v2/LICENSE](docs/mcp-sdk-v2/LICENSE).
- **websockets 17.4 API signature excerpt:** minimal attributed quotation — [docs/websockets-17-4-unix-signature.txt](docs/websockets-17-4-unix-signature.txt).

Locked runtime and development packages in `project/uv.lock` are fetched from public PyPI under their respective upstream licenses.
