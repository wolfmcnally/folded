"""Run a self-contained coordinator walkthrough without a native harness or installation."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from folded.client import Client
from folded.machine import Machine


class OwnedServer:
    """One foreground child, shared by this walkthrough and the process recovery proof."""

    def __init__(self, machine: Machine) -> None:
        self.machine = machine
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            self.port = reservation.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.process = None
        self.graceful_stop = False
        self.log_path = machine.root.parent / "server.log"
        self.log = self.log_path.open("ab", buffering=0)

    def diagnostics(self) -> str:
        return self.log_path.read_text(errors="replace")[-8000:]

    def start(self) -> None:
        if self.process is not None and self.process.poll() is None:
            raise RuntimeError("This owned server is already running")
        self.graceful_stop = False
        self.process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "folded.cli",
                "serve",
                "--state",
                str(self.machine.root),
                "--port",
                str(self.port),
            ],
            cwd=self.machine.root.parent,
            stdin=subprocess.DEVNULL,
            stdout=self.log,
            stderr=self.log,
            env=os.environ.copy(),
        )
        print(
            json.dumps(
                {
                    "owned_server": {
                        "pid": self.process.pid,
                        "machine_id": self.machine.machine_id,
                        "state_directory": str(self.machine.root),
                        "server_url": self.url,
                    }
                }
            ),
            file=sys.stderr,
            flush=True,
        )
        until = time.monotonic() + 8
        while time.monotonic() < until and self.process.poll() is None:
            try:
                with urlopen(self.url + "/health", timeout=0.2) as response:
                    health = json.load(response)
                if isinstance(health, dict) and health.get("machine_id") == self.machine.machine_id:
                    return
            except (OSError, URLError, ValueError):
                pass
            time.sleep(0.02)
        message = (
            f"Owned server for MachineID {self.machine.machine_id} at {self.url} "
            "did not become healthy: " + self.diagnostics()
        )
        try:
            self.stop()
        except RuntimeError as cleanup:
            raise RuntimeError(message + "\nCleanup: " + str(cleanup)) from cleanup
        raise RuntimeError(message)

    def stop(self) -> None:
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=12)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
                raise RuntimeError("Owned server required forced cleanup: " + self.diagnostics())
            self.graceful_stop = (
                self.process.returncode in {0, -signal.SIGTERM, -signal.SIGINT}
                and f"Finished server process [{self.process.pid}]" in self.diagnostics()
            )
            if not self.graceful_stop:
                raise RuntimeError("Owned server did not finish shutdown: " + self.diagnostics())

    def __enter__(self) -> OwnedServer:
        try:
            self.start()
            return self
        except BaseException as failure:
            try:
                self.stop()
            except RuntimeError as cleanup:
                if self.process is not None and self.process.poll() is None:
                    raise cleanup from failure
                failure.add_note("Owned child is terminal; cleanup diagnostic: " + str(cleanup))
            finally:
                self.log.close()
            raise

    def __exit__(self, *args) -> None:
        try:
            self.stop()
        finally:
            self.log.close()


def run_demo(*, interactive: bool = False) -> dict:
    """Exercise public HTTP and retained client APIs against a disposable owned process."""
    with tempfile.TemporaryDirectory(prefix="folded-coordinator-") as directory:
        root = Path(directory)
        machine = Machine.create(root / "machine")
        with OwnedServer(machine) as server:
            client = Client(machine)
            nexus = client.call("nexus.create", {"name": "walkthrough"})["nexus_id"]
            second = client.call("nexus.create", {"name": "other-domain"})["nexus_id"]
            first = client.call("coordinator.create", {"handle": "lead"}, nexus)["address"]
            other = client.call("coordinator.create", {"handle": "other"}, nexus)["address"]
            separate = client.call(
                "coordinator.create",
                {"handle": "lead", "endpoint_id": first["endpoint_id"]},
                second,
            )["address"]
            prepared = client.prepare(nexus, first, other, "Please report progress here.")
            accepted = client.submit(prepared)
            retried = client.retry(prepared.id)
            inbox = client.call("inbox", {"address": other}, nexus)["messages"]
            retained = client.call("status", {"message_id": prepared.id}, nexus)
            acknowledged = client.call(
                "acknowledge", {"message_id": prepared.id, "address": other}, nexus
            )
            reply = client.reply(
                nexus, prepared.id, other, "Progress report: coordinator delivery works."
            )
            client.submit(reply)
            replies = client.call("inbox", {"address": first}, nexus)["messages"]
            room = client.call("room.create", {"name": "standup"}, nexus)
            for participant in [first, other]:
                client.call(
                    "subscribe", {"room": {"room": "standup"}, "address": participant}, nexus
                )
            post = client.prepare(
                nexus, first, {"room": "standup"}, "Build update", topic="build/core"
            )
            client.submit(post)
            room_status = client.call("status", {"message_id": post.id}, nexus)
            history = client.call("history", {"to": {"room": "standup"}}, nexus)["messages"]
            other_inbox = client.call("inbox", {"address": separate}, second)["messages"]
            result = dict(
                machine_id=machine.machine_id,
                nexus_id=nexus,
                second_nexus_id=second,
                coordinator=first,
                recipient=other,
                separate_coordinator=separate,
                message_id=prepared.id,
                accepted_id=accepted["message_id"],
                retry_id=retried["message_id"],
                inbox_ids=[m["message_id"] for m in inbox],
                state_after_read=retained["deliveries"][0]["state"],
                state_after_acknowledge=acknowledged["deliveries"][0]["state"],
                reply_id=reply.id,
                reply_to=reply.reply_to,
                reply_inbox_ids=[m["message_id"] for m in replies],
                room_id=room["room_id"],
                room_message_id=post.id,
                room_recipients=[c["recipient"] for c in room_status["deliveries"]],
                room_history_ids=[m["message_id"] for m in history],
                second_nexus_inbox=other_inbox,
                server_url=server.url,
            )
            if interactive:
                print(json.dumps(result, indent=2, sort_keys=True), flush=True)
                base = [
                    sys.executable,
                    "-m",
                    "folded.cli",
                    "--state",
                    str(machine.root),
                    "--nexus",
                    nexus,
                ]
                commands = [
                    base + ["inbox", "--address", json.dumps(other)],
                    base + ["acknowledge", post.id, "--address", json.dumps(other)],
                    base + ["reply", post.id, "--from", "other", "My interactive progress report"],
                    base + ["history", "--room-id", room["room_id"]],
                    [
                        sys.executable,
                        "-m",
                        "folded.cli",
                        "--state",
                        str(machine.root),
                        "--nexus",
                        second,
                        "inbox",
                        "--address",
                        json.dumps(separate),
                    ],
                ]
                print(
                    "Service is running. In another terminal, try these exact commands:", flush=True
                )
                for command in commands:
                    print(shlex.join(command), flush=True)
                input("Press Enter here to stop this temporary service and remove its state. ")
                print()
        result.update(
            server_stopped=server.graceful_stop and server.process.poll() is not None,
            temporary_state_removed=False,
        )
    result["temporary_state_removed"] = not root.exists()
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="Keep temporary service open for the printed commands until Enter or Ctrl-C",
    )
    args = parser.parse_args()
    try:
        print(json.dumps(run_demo(interactive=args.interactive), indent=2, sort_keys=True))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
