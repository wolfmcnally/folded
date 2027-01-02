"""Operator-configured constitutional files and preferences (`operator_guide`).

Read-only over RPC/MCP; configured strictly via local CLI with preview-by-default, explicit
confirmation, atomic 0600 persistence, strict project-root allowlisting, byte bounds, and
credential scrubbing.
"""

from __future__ import annotations

import datetime
import hashlib
import json
from pathlib import Path
from typing import Any

from folded.machine import Machine
from folded.model import DeliveryError, identifier
from folded.onboarding import (
    _UNSET,
    _atomic_write_text,
    _backup_path,
    _check_regular_target,
    _file_digest_or_none,
    _file_sha256,
)
from folded.vendor import scrub

SCHEMA = "folded.operator-guide.v1"
MAX_ENTRIES = 8
MAX_PROJECT_ROOTS = 16
MAX_PROJECT_FILENAMES = 16
MIN_MAX_BYTES = 1024
DEFAULT_MAX_BYTES = 65536
MAX_TOTAL_BYTES = 131072
MAX_SOURCE_BYTES = 262144
DEFAULT_PROJECT_FILENAMES = (
    "AGENTS.md",
    "AGENTS.override.md",
    "CLAUDE.md",
    "CLAUDE.local.md",
    "GEMINI.md",
)


def machine_guide_path(state: Path) -> Path:
    return state / "operator_guide.json"


def nexus_guide_path(state: Path, nexus_id: str) -> Path:
    return state / "nexuses" / f"{identifier(nexus_id)}.operator_guide.json"


def _parse_entry_spec(raw: str) -> tuple[str | None, Path]:
    if "=" in raw:
        label_part, path_part = raw.split("=", 1)
        label = label_part.strip()
        if not label or len(label) > 120 or any(ord(c) < 32 or ord(c) == 127 for c in label):
            raise DeliveryError(
                "invalid-request", "Entry label must be 1..120 printable ASCII/UTF-8 characters"
            )
        return label, Path(path_part.strip()).expanduser()
    return None, Path(raw.strip()).expanduser()


def _validate_filename(name: str) -> str:
    clean = name.strip()
    if (
        not clean
        or len(clean) > 120
        or "/" in clean
        or "\\" in clean
        or clean in {".", ".."}
        or any(ord(c) < 32 or ord(c) == 127 for c in clean)
    ):
        raise DeliveryError(
            "invalid-request",
            f"Invalid constitutional filename '{name}'; must be a plain filename without slashes",
        )
    return clean


def _truncate_utf8(text: str, limit: int) -> tuple[str, bool]:
    encoded = text.encode("utf-8")
    if len(encoded) <= limit:
        return text, False
    cut = encoded[:limit].decode("utf-8", errors="ignore")
    return cut, True


def _read_source_utf8(path: Path) -> tuple[str, str, int]:
    raw_bytes = path.read_bytes()
    if len(raw_bytes) > MAX_SOURCE_BYTES:
        raise DeliveryError(
            "invalid-request",
            f"Constitutional file exceeds {MAX_SOURCE_BYTES}-byte limit: {path}",
        )
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DeliveryError(
            "invalid-request", f"Constitutional file must be valid UTF-8: {path}"
        ) from exc
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return text, digest, len(raw_bytes)


def _assign_labels(items: list[tuple[str | None, Path, str]]) -> list[tuple[str, Path, str]]:
    base_counts: dict[str, int] = {}
    for explicit, resolved, _ in items:
        key = explicit or resolved.name
        base_counts[key] = base_counts.get(key, 0) + 1

    used: set[str] = set()
    labeled: list[tuple[str, Path, str]] = []
    for explicit, resolved, mode in items:
        if explicit is not None:
            label = explicit
        elif base_counts.get(resolved.name, 0) > 1 and resolved.parent.name:
            label = f"{resolved.parent.name}/{resolved.name}"
        else:
            label = resolved.name
        if label in used:
            raise DeliveryError(
                "invalid-request",
                f"Duplicate constitutional file label '{label}'; disambiguate with LABEL=PATH",
            )
        used.add(label)
        labeled.append((label, resolved, mode))
    return labeled


def _load_config(config_path: Path) -> dict[str, Any] | None:
    if not config_path.exists():
        return None
    err = _check_regular_target(config_path)
    if err is not None:
        raise DeliveryError("invalid-state", f"Unsafe operator guide config {config_path}: {err}")
    try:
        cfg = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise DeliveryError(
            "invalid-state", f"Invalid operator guide config at {config_path}"
        ) from exc
    if not isinstance(cfg, dict) or cfg.get("schema") != SCHEMA:
        raise DeliveryError("invalid-state", f"Unsupported operator guide schema at {config_path}")
    return cfg


def _serve_live_file(
    target: Path,
    *,
    label: str,
    mode: str,
    remaining: int,
    allow_symlink_within: Path | None = None,
) -> tuple[dict[str, Any], int, bool]:
    """Read one bounded, credential-scrubbed live file safely."""
    if allow_symlink_within is None:
        target_err = _check_regular_target(target)
        if target_err is not None:
            return (
                {
                    "label": label,
                    "mode": mode,
                    "status": "unavailable",
                    "sha256": None,
                    "bytes": 0,
                    "truncated": False,
                    "redacted": False,
                    "text": None,
                    "reason": target_err,
                },
                remaining,
                False,
            )
        if not target.exists():
            return (
                {
                    "label": label,
                    "mode": mode,
                    "status": "unavailable",
                    "sha256": None,
                    "bytes": 0,
                    "truncated": False,
                    "redacted": False,
                    "text": None,
                    "reason": "file-missing",
                },
                remaining,
                False,
            )
        read_target = target
    else:
        try:
            read_target = target.resolve(strict=True)
        except OSError:
            return (
                {
                    "label": label,
                    "mode": mode,
                    "status": "unavailable",
                    "sha256": None,
                    "bytes": 0,
                    "truncated": False,
                    "redacted": False,
                    "text": None,
                    "reason": "file-missing",
                },
                remaining,
                False,
            )
        if not read_target.is_relative_to(allow_symlink_within):
            return (
                {
                    "label": label,
                    "mode": mode,
                    "status": "unavailable",
                    "sha256": None,
                    "bytes": 0,
                    "truncated": False,
                    "redacted": False,
                    "text": None,
                    "reason": "symlink-escapes-project-root",
                },
                remaining,
                False,
            )
        if not read_target.is_file():
            return (
                {
                    "label": label,
                    "mode": mode,
                    "status": "unavailable",
                    "sha256": None,
                    "bytes": 0,
                    "truncated": False,
                    "redacted": False,
                    "text": None,
                    "reason": "not-regular-file",
                },
                remaining,
                False,
            )

    try:
        with read_target.open("rb") as handle:
            raw_bytes = handle.read(MAX_SOURCE_BYTES + 1)
        oversized = len(raw_bytes) > MAX_SOURCE_BYTES
        if oversized:
            raw_bytes = raw_bytes[:MAX_SOURCE_BYTES]
        raw_text = raw_bytes.decode("utf-8", errors="strict" if not oversized else "ignore")
    except UnicodeDecodeError:
        return (
            {
                "label": label,
                "mode": mode,
                "status": "unavailable",
                "sha256": None,
                "bytes": 0,
                "truncated": False,
                "redacted": False,
                "text": None,
                "reason": "invalid-utf8",
            },
            remaining,
            False,
        )
    except OSError:
        return (
            {
                "label": label,
                "mode": mode,
                "status": "unavailable",
                "sha256": None,
                "bytes": 0,
                "truncated": False,
                "redacted": False,
                "text": None,
                "reason": "file-unreadable",
            },
            remaining,
            False,
        )

    digest = hashlib.sha256(raw_bytes).hexdigest()
    cleaned = scrub(raw_text)
    redacted = cleaned != raw_text
    if remaining <= 0:
        return (
            {
                "label": label,
                "mode": mode,
                "status": "ok",
                "sha256": digest,
                "bytes": 0,
                "truncated": True,
                "redacted": redacted,
                "text": "",
                "reason": None,
            },
            0,
            True,
        )
    served_text, cut = _truncate_utf8(cleaned, remaining)
    served_bytes = len(served_text.encode("utf-8"))
    entry_truncated = cut or oversized
    return (
        {
            "label": label,
            "mode": mode,
            "status": "ok",
            "sha256": digest,
            "bytes": served_bytes,
            "truncated": entry_truncated,
            "redacted": redacted,
            "text": served_text,
            "reason": None,
        },
        remaining - served_bytes,
        entry_truncated,
    )


def _read_scope(config_path: Path, *, max_bytes: int = DEFAULT_MAX_BYTES) -> dict[str, Any]:
    cfg = _load_config(config_path)
    if cfg is None:
        return {
            "present": False,
            "updated_at": None,
            "entries": [],
            "truncated": False,
            "total_bytes": 0,
        }

    raw_entries = cfg.get("entries", [])
    if not raw_entries:
        return {
            "present": False,
            "updated_at": cfg.get("updated_at") if isinstance(cfg.get("updated_at"), str) else None,
            "entries": [],
            "truncated": False,
            "total_bytes": 0,
        }

    remaining = max_bytes
    total_bytes = 0
    any_truncated = False
    out_entries: list[dict[str, Any]] = []

    for row in raw_entries:
        if not isinstance(row, dict):
            continue
        label = str(row.get("label", ""))
        mode = str(row.get("mode", ""))
        if mode == "snapshot":
            raw_text = row.get("text")
            if not isinstance(raw_text, str):
                out_entries.append(
                    {
                        "label": label,
                        "mode": "snapshot",
                        "status": "unavailable",
                        "sha256": None,
                        "bytes": 0,
                        "truncated": False,
                        "redacted": False,
                        "text": None,
                        "reason": "corrupt-snapshot",
                    }
                )
                continue
            digest = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
            cleaned = scrub(raw_text)
            redacted = cleaned != raw_text
            if remaining <= 0:
                any_truncated = True
                out_entries.append(
                    {
                        "label": label,
                        "mode": "snapshot",
                        "status": "ok",
                        "sha256": digest,
                        "bytes": 0,
                        "truncated": True,
                        "redacted": redacted,
                        "text": "",
                        "reason": None,
                    }
                )
                continue
            served_text, cut = _truncate_utf8(cleaned, remaining)
            served_bytes = len(served_text.encode("utf-8"))
            remaining -= served_bytes
            total_bytes += served_bytes
            if cut:
                any_truncated = True
            out_entries.append(
                {
                    "label": label,
                    "mode": "snapshot",
                    "status": "ok",
                    "sha256": digest,
                    "bytes": served_bytes,
                    "truncated": cut,
                    "redacted": redacted,
                    "text": served_text,
                    "reason": None,
                }
            )
        elif mode == "live-file":
            raw_path = row.get("path")
            if not isinstance(raw_path, str) or not Path(raw_path).is_absolute():
                out_entries.append(
                    {
                        "label": label,
                        "mode": "live-file",
                        "status": "unavailable",
                        "sha256": None,
                        "bytes": 0,
                        "truncated": False,
                        "redacted": False,
                        "text": None,
                        "reason": "invalid-path",
                    }
                )
                continue
            entry_out, remaining, entry_trunc = _serve_live_file(
                Path(raw_path), label=label, mode="live-file", remaining=remaining
            )
            total_bytes += entry_out["bytes"]
            if entry_trunc:
                any_truncated = True
            out_entries.append(entry_out)

    return {
        "present": True,
        "updated_at": cfg.get("updated_at") if isinstance(cfg.get("updated_at"), str) else None,
        "entries": out_entries,
        "truncated": any_truncated,
        "total_bytes": total_bytes,
    }


def read_machine_guide(state: Path, *, max_bytes: int = DEFAULT_MAX_BYTES) -> dict[str, Any]:
    return _read_scope(machine_guide_path(state), max_bytes=max_bytes)


def read_nexus_guide(
    state: Path, nexus_id: str, *, max_bytes: int = DEFAULT_MAX_BYTES
) -> dict[str, Any]:
    return _read_scope(nexus_guide_path(state, nexus_id), max_bytes=max_bytes)


def read_project_guide(
    state: Path, cwd: str, *, max_bytes: int = DEFAULT_MAX_BYTES
) -> dict[str, Any]:
    """Read allowlisted constitutional files within an operator-configured project root."""
    if not isinstance(cwd, str) or not cwd.strip():
        raise DeliveryError("invalid-request", "Project cwd must be a non-empty absolute path")
    raw_cwd = Path(cwd.strip())
    if not raw_cwd.is_absolute():
        raise DeliveryError("invalid-request", "Project cwd must be an absolute path")

    cfg = _load_config(machine_guide_path(state))
    roots_raw = cfg.get("project_roots", []) if isinstance(cfg, dict) else []
    if not isinstance(roots_raw, list) or not roots_raw:
        raise DeliveryError(
            "invalid-request",
            "This machine has no configured project_roots for project constitutional files; "
            "configure with `folded operator-guide set --project-root PATH --apply`",
        )

    try:
        resolved_cwd = raw_cwd.resolve(strict=True)
    except OSError as exc:
        raise DeliveryError(
            "invalid-request", f"Project cwd does not exist on this machine: {cwd}"
        ) from exc
    if not resolved_cwd.is_dir():
        raise DeliveryError("invalid-request", f"Project cwd is not a directory: {cwd}")

    matched_root: Path | None = None
    for root_str in roots_raw:
        if not isinstance(root_str, str):
            continue
        try:
            root_path = Path(root_str).resolve(strict=True)
        except OSError:
            continue
        if resolved_cwd.is_relative_to(root_path):
            if matched_root is None or len(root_path.parts) > len(matched_root.parts):
                matched_root = root_path

    if matched_root is None:
        raise DeliveryError(
            "invalid-request",
            "Project cwd is outside this machine's explicitly configured project_roots",
        )

    raw_names = cfg.get("project_filenames") if isinstance(cfg, dict) else None
    filenames = (
        [str(n) for n in raw_names if isinstance(n, str)]
        if isinstance(raw_names, list) and raw_names
        else list(DEFAULT_PROJECT_FILENAMES)
    )

    # Walk from matched_root down to resolved_cwd (root-to-project precedence), never escaping root.
    rel_parts = resolved_cwd.relative_to(matched_root).parts
    search_dirs: list[Path] = [matched_root]
    cur = matched_root
    for part in rel_parts:
        cur = cur / part
        search_dirs.append(cur)

    remaining = max_bytes
    total_bytes = 0
    any_truncated = False
    out_entries: list[dict[str, Any]] = []
    seen_realpaths: set[Path] = set()

    for directory in search_dirs:
        rel_dir = directory.relative_to(matched_root)
        for fname in filenames:
            candidate = directory / fname
            if not candidate.exists() and not candidate.is_symlink():
                continue
            label = fname if str(rel_dir) == "." else f"{rel_dir.as_posix()}/{fname}"
            if candidate.exists() or candidate.is_symlink():
                try:
                    real_file = candidate.resolve(strict=True)
                except OSError:
                    real_file = None
                if real_file is not None and real_file.is_relative_to(matched_root):
                    if real_file in seen_realpaths:
                        continue
                    seen_realpaths.add(real_file)
            entry_out, remaining, entry_trunc = _serve_live_file(
                candidate,
                label=label,
                mode="project-file",
                remaining=remaining,
                allow_symlink_within=matched_root,
            )
            total_bytes += entry_out["bytes"]
            if entry_trunc:
                any_truncated = True
            out_entries.append(entry_out)

    return {
        "present": bool(out_entries),
        "updated_at": cfg.get("updated_at")
        if isinstance(cfg, dict) and isinstance(cfg.get("updated_at"), str)
        else None,
        "entries": out_entries,
        "truncated": any_truncated,
        "total_bytes": total_bytes,
    }


def summarize_machine_guide(state: Path) -> dict[str, Any]:
    path = machine_guide_path(state)
    if not path.exists():
        return {
            "configured": False,
            "path": str(path),
            "entry_count": 0,
            "labels": [],
            "project_roots": [],
        }
    try:
        cfg = json.loads(path.read_text(encoding="utf-8"))
        entries = cfg.get("entries", []) if isinstance(cfg, dict) else []
        roots = cfg.get("project_roots", []) if isinstance(cfg, dict) else []
        return {
            "configured": bool(entries or roots),
            "path": str(path),
            "entry_count": len(entries),
            "labels": [str(e.get("label", "")) for e in entries if isinstance(e, dict)],
            "project_roots": [str(r) for r in roots if isinstance(r, str)],
        }
    except (OSError, ValueError):
        return {
            "configured": False,
            "path": str(path),
            "entry_count": 0,
            "labels": [],
            "project_roots": [],
        }


def set_operator_guide(
    state: Path,
    *,
    nexus_id: str | None = None,
    snapshot_files: list[str] | None = None,
    live_files: list[str] | None = None,
    project_roots: list[str] | None = None,
    project_filenames: list[str] | None = None,
    apply: bool = False,
    expected_sha256: Any = _UNSET,
) -> dict[str, Any]:
    """Preview (default) or atomically save machine- or nexus-scoped constitutional file config."""
    machine = Machine.open(state)
    nid: str | None = None
    if nexus_id is not None:
        if project_roots or project_filenames:
            raise DeliveryError(
                "invalid-request",
                "--project-root and --project-filename are machine-scoped; omit --nexus",
            )
        nid = identifier(nexus_id)
        row = machine.nexus(nid)
        if not row["path"]:
            raise DeliveryError(
                "invalid-request",
                f"Nexus {nid} is not hosted on this machine; run operator-guide set on the "
                "nexus host",
            )
        target_path = nexus_guide_path(machine.root, nid)
        scope = "nexus"
    else:
        target_path = machine_guide_path(machine.root)
        scope = "machine"

    target_err = _check_regular_target(target_path)
    if target_err is not None:
        raise DeliveryError(
            "invalid-request", f"Refusing unsafe operator guide target {target_path}: {target_err}"
        )

    raw_specs: list[tuple[str | None, Path, str]] = []
    for raw in snapshot_files or []:
        explicit_label, path = _parse_entry_spec(raw)
        try:
            resolved = path.resolve(strict=True)
        except OSError as exc:
            raise DeliveryError("invalid-request", f"Source file does not exist: {path}") from exc
        if not resolved.is_file():
            raise DeliveryError("invalid-request", f"Source path is not a regular file: {resolved}")
        raw_specs.append((explicit_label, resolved, "snapshot"))
    for raw in live_files or []:
        explicit_label, path = _parse_entry_spec(raw)
        try:
            resolved = path.resolve(strict=True)
        except OSError as exc:
            raise DeliveryError("invalid-request", f"Source file does not exist: {path}") from exc
        if not resolved.is_file():
            raise DeliveryError("invalid-request", f"Source path is not a regular file: {resolved}")
        raw_specs.append((explicit_label, resolved, "live-file"))

    resolved_roots: list[str] = []
    for raw_root in project_roots or []:
        root_p = Path(raw_root.strip()).expanduser()
        try:
            resolved_r = root_p.resolve(strict=True)
        except OSError as exc:
            raise DeliveryError(
                "invalid-request", f"Project root does not exist: {raw_root}"
            ) from exc
        if not resolved_r.is_dir():
            raise DeliveryError("invalid-request", f"Project root is not a directory: {resolved_r}")
        if str(resolved_r) not in resolved_roots:
            resolved_roots.append(str(resolved_r))

    clean_filenames: list[str] | None = None
    if project_filenames:
        if not resolved_roots:
            raise DeliveryError(
                "invalid-request", "--project-filename requires at least one --project-root"
            )
        clean_filenames = []
        for fname in project_filenames:
            valid = _validate_filename(fname)
            if valid not in clean_filenames:
                clean_filenames.append(valid)
        if len(clean_filenames) > MAX_PROJECT_FILENAMES:
            raise DeliveryError(
                "invalid-request",
                f"At most {MAX_PROJECT_FILENAMES} project filenames may be configured",
            )

    if not raw_specs and not resolved_roots:
        raise DeliveryError(
            "invalid-request",
            "Pass at least one --file (snapshot), --live-file, or --project-root path",
        )
    if len(raw_specs) > MAX_ENTRIES:
        raise DeliveryError(
            "invalid-request", f"At most {MAX_ENTRIES} constitutional files may be configured"
        )
    if len(resolved_roots) > MAX_PROJECT_ROOTS:
        raise DeliveryError(
            "invalid-request", f"At most {MAX_PROJECT_ROOTS} project roots may be configured"
        )

    labeled = _assign_labels(raw_specs)
    stored_entries: list[dict[str, Any]] = []
    preview_entries: list[dict[str, Any]] = []
    warnings: list[str] = []

    for label, resolved, mode in labeled:
        text, digest, byte_len = _read_source_utf8(resolved)
        cleaned = scrub(text)
        would_redact = cleaned != text
        if would_redact:
            warnings.append(
                f"Entry '{label}' contains credential-like syntax that will be scrubbed on read."
            )
        if mode == "snapshot":
            stored_entries.append(
                {"label": label, "mode": "snapshot", "text": text, "sha256": digest}
            )
        else:
            stored_entries.append({"label": label, "mode": "live-file", "path": str(resolved)})
        preview_entries.append(
            {
                "label": label,
                "mode": mode,
                "resolved_path": str(resolved),
                "bytes": byte_len,
                "sha256": digest,
                "would_redact": would_redact,
            }
        )

    before_sha = _file_sha256(target_path) if target_path.exists() else None
    existing_body: dict[str, Any] | None = None
    existing_updated: str | None = None
    if target_path.is_file():
        try:
            existing_cfg = json.loads(target_path.read_text(encoding="utf-8"))
            if isinstance(existing_cfg, dict) and existing_cfg.get("schema") == SCHEMA:
                existing_body = {
                    k: v for k, v in existing_cfg.items() if k not in {"updated_at", "schema"}
                }
                if isinstance(existing_cfg.get("updated_at"), str):
                    existing_updated = existing_cfg["updated_at"]
        except (OSError, ValueError):
            pass

    new_body: dict[str, Any] = {"entries": stored_entries}
    if scope == "machine" and resolved_roots:
        new_body["project_roots"] = resolved_roots
        new_body["project_filenames"] = (
            clean_filenames if clean_filenames is not None else list(DEFAULT_PROJECT_FILENAMES)
        )

    changed = existing_body != new_body
    now_iso = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload: dict[str, Any] = {
        "schema": SCHEMA,
        "updated_at": existing_updated if (not changed and existing_updated) else now_iso,
        **new_body,
    }
    rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"

    result: dict[str, Any] = {
        "mode": "applied" if apply else "preview",
        "applied": False,
        "changed": changed,
        "scope": scope,
        "nexus_id": nid,
        "machine_id": machine.machine_id,
        "target_path": str(target_path),
        "before_sha256": before_sha,
        "entries": preview_entries,
        "project_roots": resolved_roots,
        "project_filenames": (
            clean_filenames
            if clean_filenames is not None
            else (list(DEFAULT_PROJECT_FILENAMES) if resolved_roots else [])
        ),
        "warnings": warnings,
        "backup_path": None,
        "rollback_command": None,
    }
    if not apply:
        return result

    check_digest = before_sha if expected_sha256 is _UNSET else expected_sha256
    if check_digest != before_sha:
        raise DeliveryError(
            "invalid-state",
            f"Operator guide config changed concurrently before write: {target_path}; "
            "re-run preview and retry",
        )
    if not changed:
        return result

    backup = _atomic_write_text(
        target_path,
        rendered,
        default_mode=0o600,
        enforce_mode=True,
        create_backup=True,
        expected_sha256=check_digest,
    )
    result["applied"] = True
    result["backup_path"] = str(backup) if backup is not None else None
    result["rollback_command"] = (
        f"mv {backup} {target_path}" if backup is not None else f"rm {target_path}"
    )
    return result


def clear_operator_guide(
    state: Path,
    *,
    nexus_id: str | None = None,
    apply: bool = False,
    expected_sha256: Any = _UNSET,
) -> dict[str, Any]:
    """Preview (default) or reversibly clear machine- or nexus-scoped operator guide config."""
    machine = Machine.open(state)
    nid: str | None = None
    if nexus_id is not None:
        nid = identifier(nexus_id)
        row = machine.nexus(nid)
        if not row["path"]:
            raise DeliveryError(
                "invalid-request",
                f"Nexus {nid} is not hosted on this machine; run operator-guide clear on the "
                "nexus host",
            )
        target_path = nexus_guide_path(machine.root, nid)
        scope = "nexus"
    else:
        target_path = machine_guide_path(machine.root)
        scope = "machine"

    target_err = _check_regular_target(target_path)
    if target_err is not None:
        raise DeliveryError(
            "invalid-request", f"Refusing unsafe operator guide target {target_path}: {target_err}"
        )

    before_sha = _file_digest_or_none(target_path)
    changed = before_sha is not None
    result: dict[str, Any] = {
        "mode": "applied" if apply else "preview",
        "applied": False,
        "changed": changed,
        "scope": scope,
        "nexus_id": nid,
        "machine_id": machine.machine_id,
        "target_path": str(target_path),
        "before_sha256": before_sha,
        "backup_path": None,
        "rollback_command": None,
    }
    if not apply or not changed:
        return result

    check_digest = before_sha if expected_sha256 is _UNSET else expected_sha256
    if _file_digest_or_none(target_path) != check_digest:
        raise DeliveryError(
            "invalid-state",
            f"Operator guide config changed concurrently before clear: {target_path}; "
            "re-run preview and retry",
        )
    backup = _backup_path(target_path)
    backup.write_bytes(target_path.read_bytes())
    backup.chmod(0o600)
    target_path.unlink()
    result["applied"] = True
    result["backup_path"] = str(backup)
    result["rollback_command"] = f"mv {backup} {target_path}"
    return result
