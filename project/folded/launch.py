"""Private launch-attempt fences, separate from verified native session identities."""

from __future__ import annotations

import json
import os
import re
import stat
from pathlib import Path
from uuid import uuid4

from folded.model import canonical, identifier, utc_now


def launch_output(value: str | bytes | None) -> dict:
    """Keep fixed normalized diagnostics, never arbitrary subprocess output."""
    text = value.decode("utf-8", "replace") if isinstance(value, bytes) else value or ""
    sample = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text[:16384]).lower()
    messages = []
    for pattern, message in [
        (
            r"--bg manages the session id; ignoring --session-id",
            "Native background launcher ignored --session-id.",
        ),
        (
            r"(?:unknown|unrecognized|unexpected) (?:option|argument)",
            "Native CLI rejected an option or argument.",
        ),
        (
            r"(?:missing|required).*argument|argument.*(?:missing|required)",
            "Native CLI reported a missing required argument.",
        ),
        (
            r"raw mode is not supported|not a tty|requires? (?:an? )?(?:interactive )?terminal",
            "Native CLI reported an interactive terminal requirement.",
        ),
        (
            r"(?:workspace|directory|folder).{0,80}(?:not trusted|trust.{0,20}required)"
            r"|trust.{0,30}(?:workspace|directory|folder)",
            "Native CLI reported a workspace trust condition; no trust change was made.",
        ),
        (
            r"invalid settings|settings.{0,40}(?:parse|validation|invalid)"
            r"|failed to parse.{0,40}settings",
            "Native CLI reported a settings parse or validation problem.",
        ),
        (
            r"not logged in|authentication (?:failed|required)|invalid api key",
            "Native CLI reported an authentication condition; credentials are omitted.",
        ),
    ]:
        if re.search(pattern, sample):
            messages.append(message)
    if "Native CLI rejected an option or argument." in messages:
        for flag in ["--bg", "--background", "--session-id", "--model", "--effort"]:
            if re.search(re.escape(flag) + r"(?=[\s'\"=:]|$)", sample):
                messages.append("Native diagnostic names option " + flag + ".")
    return {
        "normalized_messages": messages,
        "original_characters": len(text),
        "examined_characters": min(len(text), 16384),
        "truncated": len(text) > 16384,
        "arbitrary_output_omitted": True,
    }


def background_id(stdout: str) -> str | None:
    """Require one exact vendor response line; never choose a listing's newest row."""
    if len(stdout) > 65536:
        return None
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", stdout)
    matches = re.findall(r"^\s*backgrounded\s*·\s*([0-9a-f]{8})(?:\s*·[^\r\n]*)?\s*$", text, re.M)
    return matches[0] if len(matches) == 1 else None


class LaunchJournal:
    """Append-only, owner-only receipts; no database migration or native adoption."""

    def __init__(self, root: Path, machine_id: str) -> None:
        self.root = root / "launch-attempts"
        self.machine_id = machine_id

    @staticmethod
    def _private(fd: int, mode: int) -> None:
        info = os.fstat(fd)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != mode:
            raise PermissionError("Unsafe launch journal ownership or mode")

    def _directory(self, attempt_id: str | None = None, *, create: bool = False) -> int:
        if create:
            self.root.mkdir(mode=0o700, exist_ok=True)
            parent = os.open(self.root.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            self._private(fd, 0o700)
            if attempt_id is None:
                return fd
            identifier(attempt_id)
            if create:
                try:
                    os.mkdir(attempt_id, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                os.fsync(fd)
            child = os.open(attempt_id, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            try:
                self._private(child, 0o700)
            except BaseException:
                os.close(child)
                raise
        except BaseException:
            os.close(fd)
            raise
        os.close(fd)
        return child

    def write(self, attempt_id: str, event: str, value: dict) -> None:
        if event not in {"started", "dispatched", "result", "bound"}:
            raise ValueError("Unknown launch journal event")
        fd = self._directory(attempt_id, create=True)
        try:
            file_fd = os.open(
                event + ".json",
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=fd,
            )
            with os.fdopen(file_fd, "w", encoding="utf-8") as stream:
                stream.write(canonical(value) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.fsync(fd)
        finally:
            os.close(fd)

    def begin_harness(
        self,
        harness: str,
        route: dict,
        requested: dict,
        name: str | None = None,
        reservation: str | None = None,
    ) -> dict:
        """Fence a native launch before any external effect; never a retry token."""
        attempt_id = str(uuid4())
        value: dict[str, object] = {
            "launch_attempt_id": attempt_id,
            "machine_id": self.machine_id,
            "harness": harness,
            "route": route,
            "requested": requested,
            "observed_at": utc_now(),
            "name": name,
            "reservation": reservation,
            # This fence's attempt writes a dispatch record before any native effect.
            "dispatch_journal": True,
            "state": "unconfirmed",
        }
        if harness == "claude":
            value["correlation_name"] = name or "folded-launch-" + attempt_id
        self.write(attempt_id, "started", value)
        return value

    def begin(
        self, cwd: str, requested: dict, name: str | None = None, reservation: str | None = None
    ) -> dict:
        """Fence a Claude launch before any native effect."""
        return self.begin_harness("claude", {"cwd": cwd}, requested, name, reservation)

    def _read(self, fd: int, event: str) -> dict | None:
        try:
            file_fd = os.open(event + ".json", os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
        except FileNotFoundError:
            return None
        with os.fdopen(file_fd, "r", encoding="utf-8") as stream:
            self._private(stream.fileno(), 0o600)
            text = stream.read(65537)
        if len(text) > 65536:
            raise ValueError("Oversized launch journal event")
        value = json.loads(text)
        if not isinstance(value, dict):
            raise ValueError("Malformed launch journal event")
        return value

    def list(self) -> list[dict]:
        try:
            fd = self._directory()
        except FileNotFoundError:
            return []
        try:
            names = sorted(os.listdir(fd))
        finally:
            os.close(fd)
        records = []
        for name in names:
            try:
                identifier(name)
            except ValueError:
                continue
            value = {"launch_attempt_id": name, "state": "unconfirmed"}
            fence: dict = {}
            try:
                child = self._directory(name)
                try:
                    started = self._read(child, "started")
                    if not started or started.get("launch_attempt_id") != name:
                        raise ValueError("Missing launch fence")
                    value.update(started)
                    fence = dict(started)
                    # Written immediately before the native effect. Its absence proves nothing
                    # ran only for a fence that keeps a dispatch record; otherwise it is unknown.
                    if self._read(child, "dispatched") is not None:
                        value["dispatched"] = True
                    elif started.get("dispatch_journal") is True:
                        value["dispatched"] = False
                    result = self._read(child, "result")
                    if result:
                        value["diagnostic"] = result
                        value["state"] = result["state"]
                    bound = self._read(child, "bound")
                    if bound:
                        value.update(bound)
                finally:
                    os.close(child)
            except (OSError, ValueError, KeyError):
                # Keep a readable fence's identity (its name and reservation) even when a later
                # receipt is unreadable; the attempt itself stays unconfirmed.
                value = {
                    **fence,
                    "launch_attempt_id": name,
                    "state": "unconfirmed",
                    "journal_error": "Unreadable launch receipt; do not repeat creation",
                }
            records.append(value)
        return records

    def claim_reservation(self, token: str) -> None:
        """Consume one handle reservation atomically before its launch fence. A second claim
        of the same token raises FileExistsError, so a token launches at most once even
        under concurrent requests; a consumed token stays consumed after any failure."""
        identifier(token)
        fd = self._directory(create=True)
        try:
            os.close(
                os.open(
                    "reservation-" + token,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o600,
                    dir_fd=fd,
                )
            )
            os.fsync(fd)
        finally:
            os.close(fd)
