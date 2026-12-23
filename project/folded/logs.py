"""Bounded rotating stdout/stderr log management for `folded serve`."""

from __future__ import annotations

import io
import os
import re
import stat
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from folded.model import (
    DEFAULT_LOG_MAX_AGE_DAYS,
    DEFAULT_LOG_MAX_BYTES,
    DeliveryError,
    retention_days_value,
)

LOG_STREAMS = ("stdout", "stderr")
MIN_LOG_MAX_BYTES = 4096
MIN_LOG_ROTATE_BYTES = 1024
DEFAULT_LOG_ROTATE_CAP = 10_000_000
ARCHIVE_RE = re.compile(r"^(stdout|stderr)\.(\d{8}T\d{6}Z)\.(\d{6,})\.log$")


def _validate_log_bounds(
    max_bytes: int, max_age_days: int, rotate_bytes: int | None
) -> tuple[int, int, int]:
    if (
        isinstance(max_bytes, bool)
        or not isinstance(max_bytes, int)
        or max_bytes < MIN_LOG_MAX_BYTES
    ):
        raise DeliveryError(
            "invalid-request", f"Log max_bytes must be an integer >= {MIN_LOG_MAX_BYTES}"
        )
    days = retention_days_value(max_age_days)
    if days is None:
        raise DeliveryError("invalid-request", "Log retention requires a finite age")
    if rotate_bytes is None:
        rotate = min(DEFAULT_LOG_ROTATE_CAP, max(MIN_LOG_ROTATE_BYTES, max_bytes // 5))
    else:
        if isinstance(rotate_bytes, bool) or not isinstance(rotate_bytes, int):
            raise DeliveryError("invalid-request", "Log rotate_bytes must be an integer")
        rotate = rotate_bytes
    max_rotate = max_bytes // 2
    if rotate < MIN_LOG_ROTATE_BYTES or rotate > max_rotate:
        raise DeliveryError(
            "invalid-request",
            f"Log rotate_bytes must be between {MIN_LOG_ROTATE_BYTES} and {max_rotate}",
        )
    return max_bytes, days, rotate


class _RotatingLogStream(io.TextIOBase):
    """Thread-safe text stream routed through BoundedLogManager."""

    def __init__(self, manager: BoundedLogManager, stream: str) -> None:
        self._manager = manager
        self._stream = stream

    @property
    def encoding(self) -> str:
        return "utf-8"

    @property
    def errors(self) -> str:
        return "replace"

    def writable(self) -> bool:
        return True

    def isatty(self) -> bool:
        return False

    def write(self, s: str) -> int:
        if not isinstance(s, str):
            raise TypeError(f"write() argument must be str, not {type(s).__name__}")
        return self._manager._write(self._stream, s)


class BoundedLogManager:
    """Rotate and bound daemon stdout/stderr logs by age and aggregate disk bytes."""

    def __init__(
        self,
        directory: Path | str,
        *,
        max_bytes: int = DEFAULT_LOG_MAX_BYTES,
        max_age_days: int = DEFAULT_LOG_MAX_AGE_DAYS,
        rotate_bytes: int | None = None,
        wall_clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.max_bytes, self.max_age_days, self.rotate_bytes = _validate_log_bounds(
            max_bytes, max_age_days, rotate_bytes
        )
        self.directory = Path(directory).expanduser()
        self.directory.mkdir(parents=True, exist_ok=True)
        self._wall_clock = wall_clock or (lambda: datetime.now(UTC))
        self._lock = threading.RLock()
        self._closed = False
        self._seq = self._max_existing_seq()
        self.stdout: io.TextIOBase = _RotatingLogStream(self, "stdout")
        self.stderr: io.TextIOBase = _RotatingLogStream(self, "stderr")

    def _max_existing_seq(self) -> int:
        highest = 0
        for entry in self.directory.iterdir():
            match = ARCHIVE_RE.match(entry.name)
            if match:
                highest = max(highest, int(match.group(3)))
        return highest

    def _active_path(self, stream: str) -> Path:
        return self.directory / f"{stream}.log"

    @staticmethod
    def _stat(path: Path) -> os.stat_result | None:
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise DeliveryError("invalid-request", f"Expected a dedicated log file at {path}")
        return info

    def _archives(self) -> list[tuple[float, int, Path, int]]:
        archives = []
        for path in self.directory.iterdir():
            match = ARCHIVE_RE.fullmatch(path.name)
            if match and (info := self._stat(path)):
                archives.append((info.st_mtime, int(match[3]), path, info.st_size))
        return sorted(archives)

    def _prune_locked(self, now: datetime, *, writing: str | None = None, reserve: int = 0) -> None:
        cutoff = (now - timedelta(days=self.max_age_days)).timestamp()
        active_bytes = 0
        for stream in LOG_STREAMS:
            path = self._active_path(stream)
            info = self._stat(path)
            if info is None:
                continue
            if info.st_mtime < cutoff:
                path.unlink()
                continue
            size = info.st_size
            incoming = reserve if stream == writing else 0
            # Roll quiet streams too, so a trickle cannot keep refreshing old content.
            if size and (
                size + incoming > self.rotate_bytes or now.timestamp() - info.st_mtime >= 86400
            ):
                self._seq += 1
                stamp = now.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
                path.rename(self.directory / f"{stream}.{stamp}.{self._seq:06d}.log")
            else:
                active_bytes += size

        archives = self._archives()
        total = active_bytes + sum(item[3] for item in archives) + reserve
        for mtime, _, path, size in archives:
            if mtime >= cutoff and total <= self.max_bytes:
                break
            path.unlink()
            total -= size

    def _write(self, stream: str, text: str) -> int:
        data = text.encode("utf-8", errors="replace")
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed log manager")
            now = self._wall_clock()
            path = self._active_path(stream)
            offset = 0
            while offset < len(data):
                end = min(len(data), offset + self.rotate_bytes)
                # Keep every segment independently decodable.
                while end < len(data) and data[end] & 0xC0 == 0x80:
                    end -= 1
                self._prune_locked(now, writing=stream, reserve=end - offset)
                info = self._stat(path)
                # Keep the first write time across appends, rotation and restart.
                started = info.st_mtime if info and info.st_size else now.timestamp()
                with path.open("ab") as handle:
                    handle.write(data[offset:end])
                os.utime(path, (started, started))
                offset = end
        return len(text)

    def prune(self, now: datetime | None = None) -> dict[str, Any]:
        with self._lock:
            self._prune_locked(now or self._wall_clock())
            return self.status()

    def status(self) -> dict[str, Any]:
        with self._lock:
            active_bytes = sum(
                info.st_size
                for stream in LOG_STREAMS
                if (info := self._stat(self._active_path(stream)))
            )
            archives = self._archives()
            archive_bytes = sum(item[3] for item in archives)
            return {
                "directory": str(self.directory),
                "total_bytes": active_bytes + archive_bytes,
                "active_bytes": active_bytes,
                "archive_bytes": archive_bytes,
                "archive_count": len(archives),
                "max_bytes": self.max_bytes,
                "max_age_days": self.max_age_days,
                "rotate_bytes": self.rotate_bytes,
            }

    def close(self) -> None:
        with self._lock:
            self._closed = True

    @contextmanager
    def redirect_stdio(self) -> Iterator[BoundedLogManager]:
        try:
            with redirect_stdout(self.stdout), redirect_stderr(self.stderr):
                yield self
        finally:
            self.close()
