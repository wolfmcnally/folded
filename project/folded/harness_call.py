"""Short-lived isolated child that imports Harness's public execute API."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

MAX_INPUT = 1024 * 1024


def main() -> int:
    if len(sys.argv) != 2 or not Path(sys.argv[1]).is_absolute():
        return 1
    root = Path(sys.argv[1]).resolve(strict=True)
    expected = (root / "harness_library.py").resolve(strict=True)
    if not expected.is_relative_to(root):
        return 1
    sys.path.insert(0, str(root))
    spec = importlib.util.find_spec("harness_library")
    if spec is None or spec.origin is None or Path(spec.origin).resolve(strict=True) != expected:
        return 1
    from harness_library import execute

    loaded = sys.modules.get("harness_library")
    origin = getattr(loaded, "__file__", None)
    if not origin or Path(origin).resolve(strict=True) != expected:
        return 1
    try:
        raw = sys.stdin.buffer.read(MAX_INPUT + 1)
        if len(raw) > MAX_INPUT:
            raise ValueError("input-limit")
        request = json.loads(raw)
        if not isinstance(request, dict):
            raise ValueError("request-mapping")
    except Exception:
        result = execute({})
    else:
        result = execute(request)
    sys.stdout.buffer.write(
        json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
    )
    sys.stdout.buffer.flush()
    return 2 if result["status"] == "invalid" else 0


if __name__ == "__main__":
    raise SystemExit(main())
