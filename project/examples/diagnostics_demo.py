#!/usr/bin/env python3
"""Disposable observational diagnostic demo: synthetic sessions, no native CLI calls."""

from __future__ import annotations

import argparse
import hashlib
import json
import shlex
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

from coordinator_demo import OwnedServer

from folded.client import Client
from folded.machine import Machine
from folded.model import Thread

# A deliberately synthetic, stdlib-only peer, never a native-session adapter.
PEER = r"""
def execute(q):
    r = {k: q[k] for k in ('protocol', 'operation', 'target', 'correlation')}
    r.update(
        status='ok',
        dispatch='not_started',
        evidence=[],
        cleanup='not_needed',
        reason='synthetic-only',
        observed_at='2026-11-05T00:00:00Z',
        partial=False,
        truncated=False,
        data={},
    )
    if q['operation'] == 'observe':
        r['data'] = {
            'exists': True,
            'managed': True,
            'state': 'synthetic',
            'native_id': 'synthetic',
            'start_identity': 1,
        }
    elif q['operation'] == 'trace':
        r['partial'] = True
        r['data'] = {
            'records': [
                {'role': 'user', 'text': 'Synthetic request'},
                {'role': 'assistant', 'text': 'Synthetic reply'},
            ],
            'source': 'synthetic-example',
        }
    elif q['operation'] == 'snapshot':
        r['partial'] = True
        r['data'] = {
            'text': 'Synthetic terminal history\nAuthorization: Bearer SYNTHETIC_VALUE',
            'source': 'synthetic-example',
        }
    else:
        r.update(status='unavailable', reason='synthetic-operation-disabled')
    return r
"""


def run_demo(*, interactive: bool = False) -> dict:
    """Exercise actual public HTTP operations against an owned temporary process."""
    with tempfile.TemporaryDirectory(prefix="folded-diagnostics-") as directory:
        root = Path(directory)
        machine = Machine.create(root / "machine")
        artifact = root / "synthetic-adapter"
        artifact.mkdir()
        (artifact / "harness").write_text(
            "#!/usr/bin/env python3\nraise SystemExit('CLI entrypoint must not execute')\n"
        )
        (artifact / "harness_library.py").write_text(PEER)
        for name in (
            "harness_runtime.py",
            "harness_api.py",
            "harness_core.py",
            "harness_worker.py",
            "harness_storage.py",
            "harness_providers.py",
            "harness_controls.py",
            "harness_maintenance.py",
            "harness_proxy.py",
            "harness_lock.py",
            "requirements.txt",
        ):
            (artifact / name).write_text("")
        profile = {
            "protocol": "harness.v1",
            "python": sys.executable,
            "python_sha256": hashlib.sha256(Path(sys.executable).read_bytes()).hexdigest(),
            "root": str(artifact),
            "entrypoint": str(artifact / "harness"),
            "sha256": {
                p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in artifact.iterdir()
            },
            "qualified_operations": {
                "claude": ["observe", "trace", "snapshot"],
                "codex": ["observe", "trace"],
            },
        }
        (machine.root / "harness.json").write_text(json.dumps(profile, indent=2) + "\n")
        with OwnedServer(machine) as server:
            client = Client(machine)
            nexus = client.call("nexus.create", {"name": "synthetic-diagnostics"})["nexus_id"]
            for vendor in ("claude", "codex"):
                native = Thread(machine.machine_id, vendor, str(uuid4()))
                route = {"cwd": str(root)}
                if vendor == "codex":
                    route["app_server_endpoint"] = "unix:///synthetic-unused.sock"
                client.call(
                    "register",
                    {"address": native.as_dict(), "handle": vendor, "route": route},
                    nexus,
                )
            result = {
                "synthetic_only": True,
                "nexus_id": nexus,
                "sessions": client.call("session.list", {}, nexus),
                "trace": client.call("session.trace", {"value": "claude"}, nexus),
                "partial_snapshot": client.call("session.snapshot", {"value": "claude"}, nexus),
                "unavailable_snapshot": client.call("session.snapshot", {"value": "codex"}, nexus),
            }
            if interactive:
                print(
                    "Synthetic participants only; no native CLI or model is involved.", flush=True
                )
                for operation, selector in (
                    ("list", None),
                    ("trace", "claude"),
                    ("snapshot", "claude"),
                    ("snapshot", "codex"),
                ):
                    command = [
                        sys.executable,
                        "-m",
                        "folded.cli",
                        "--state",
                        str(machine.root),
                        "--nexus",
                        nexus,
                        "session",
                        operation,
                    ]
                    if selector:
                        command.append(selector)
                    print(shlex.join(command), flush=True)
                print(json.dumps(result, indent=2), flush=True)
                input("Press Enter to stop this owned service and remove its temporary state. ")
        result.update(server_stopped=server.process.poll() is not None)
    result["temporary_state_removed"] = not root.exists()
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interactive", action="store_true")
    print(json.dumps(run_demo(interactive=parser.parse_args().interactive), indent=2))
