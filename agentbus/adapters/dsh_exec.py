"""Optional dsh-exec (`dshx`) bridge adapter.

`dsh-exec` is a DeepSeek Harness desktop plugin that runs a task inside the
live desktop Host, so the session appears in the sidebar immediately.  Its
`dshx` CLI talks to a loopback bridge whose bearer token lives in
`$DSH_HOME/storages/dsh-exec.json` (never printed or logged).

This module only discovers that bridge and renders argv for `dshx`; when the
plugin or the desktop app is unavailable, dispatch falls back to the headless
spawn adapter.  stdlib only.
"""
from __future__ import annotations

import json
import os
import shutil
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from ..config import DEFAULT_DSH_REASONING_EFFORT
from ..runtime import is_executable_file

# dshx CLI's parse-time effort whitelist (see dsh-exec README/CLI).
DSHX_SUPPORTED_EFFORTS = ("off", "low", "medium", "high", "xhigh")


def dsh_home() -> Path:
    raw = os.environ.get("DSH_HOME")
    return Path(raw).expanduser() if raw else Path.home() / ".dsh"


def bridge_file_path(dsh_home_path: Path | None = None) -> Path:
    return (dsh_home_path or dsh_home()) / "storages" / "dsh-exec.json"


def workspace_file_path(dsh_home_path: Path | None = None) -> Path:
    return (dsh_home_path or dsh_home()) / "storages" / "workspace.json"


def _explicit_candidate(raw: str) -> str:
    raw = raw.strip()
    if os.sep not in raw and not raw.startswith("~"):
        found = shutil.which(raw)
        if found:
            return found
    return str(Path(raw).expanduser())


def resolve_dshx_bin(configured: str | None = None) -> tuple[str | None, list[str]]:
    """Find the dshx CLI: env > project config > PATH > desktop profile node_modules.

    A stale or bogus explicit override (AGENTBUS_DSHX_BIN / project dshx_bin) no
    longer short-circuits discovery: when it does not resolve to an executable
    file we warn and keep looking through PATH and the desktop profile, so a bad
    override cannot silently force the headless transport. A valid override still
    takes priority.
    """
    notes: list[str] = []
    override: str | None = None
    override_label: str | None = None
    env_override = os.environ.get("AGENTBUS_DSHX_BIN")
    if env_override:
        override, override_label = _explicit_candidate(env_override), "AGENTBUS_DSHX_BIN"
    elif configured:
        override, override_label = _explicit_candidate(str(configured)), "project dshx_bin"

    candidates: list[str] = []
    if override is not None:
        candidates.append(override)
    which = shutil.which("dshx")
    if which and which not in candidates:
        candidates.append(which)
    home = dsh_home()
    for path in (
        home / "profiles" / "desktop" / "node_modules" / ".bin" / "dshx",
        home / "profiles" / "desktop" / "node_modules" / "dsh-exec" / "bin" / "dshx",
    ):
        if str(path) not in candidates:
            candidates.append(str(path))

    for cand in candidates:
        if is_executable_file(cand):
            if override is not None and cand != override:
                note = f"{override_label}={override!r} is not executable; using discovered {cand!r}"
                notes.append(note)
                sys.stderr.write(f"agentbus: warning: {note}\n")
            return str(Path(cand).expanduser()), notes
    if override is not None:
        note = f"{override_label}={override!r} is not executable and discovery found no dshx"
        notes.append(note)
        sys.stderr.write(f"agentbus: warning: {note}\n")
    else:
        for cand in candidates:
            notes.append(f"{cand}: not executable")
    return None, notes


def _read_bridge(dsh_home_path: Path | None = None) -> tuple[dict[str, Any] | None, str, str]:
    path = bridge_file_path(dsh_home_path)
    if not path.is_file():
        return None, "bridge_file_missing", f"no dsh-exec bridge file at {path}"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None, "bridge_file_invalid", f"cannot parse {path}"
    if not isinstance(data, dict):
        return None, "bridge_file_invalid", f"{path} is not a JSON object"
    token = data.get("token")
    base = data.get("base")
    port = data.get("port")
    if not isinstance(token, str) or len(token) < 16 or not isinstance(base, str) or not base:
        return None, "bridge_file_incomplete", f"{path} lacks base/token"
    parsed = urlparse(base)
    if parsed.scheme not in ("http", "https") or parsed.hostname not in ("127.0.0.1", "::1", "localhost"):
        return None, "bridge_not_loopback", f"{path} bridge base is not loopback"
    pid = data.get("pid")
    if isinstance(pid, int) and pid > 0:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return None, "bridge_pid_dead", f"dsh-exec bridge pid {pid} is gone"
        except PermissionError:
            pass
    return {
        "base": base.rstrip("/"),
        "port": port if isinstance(port, int) else parsed.port,
        "pid": pid if isinstance(pid, int) else None,
        "token": token,
        "path": str(path),
    }, "ok", ""


def _probe_bridge(bridge: dict[str, Any], timeout: float = 1.5) -> tuple[bool, str]:
    req = urllib.request.Request(
        f"{bridge['base']}/dsh-exec/status.json",
        headers={"Authorization": f"Bearer {bridge['token']}"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                return False, f"dsh-exec status returned http={resp.status}"
            # The status payload carries the run list and lifecycle detail and
            # grows with history; a fixed byte cap truncates it and the JSON
            # parse fails, which would wrongly mark a healthy bridge offline.
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return False, f"dsh-exec status returned http={exc.code}"
    except Exception as exc:
        return False, f"dsh-exec bridge unreachable ({type(exc).__name__})"
    try:
        data = json.loads(raw)
    except Exception:
        return False, "dsh-exec status returned non-JSON"
    if not isinstance(data, dict) or data.get("ok") is not True or data.get("plugin") != "dsh-exec":
        return False, "dsh-exec status did not identify the plugin"
    return True, ""


def dshx_availability(configured: str | None = None) -> dict[str, Any]:
    """Return safe availability info (never includes the bridge token)."""
    bin_path, notes = resolve_dshx_bin(configured)
    base: dict[str, Any] = {
        "available": False,
        "bin": bin_path,
        "bridge_file": str(bridge_file_path()),
        "supported_efforts": list(DSHX_SUPPORTED_EFFORTS),
        "reason": "dshx_not_found",
        "detail": "; ".join(notes) if notes else "dshx CLI was not found",
    }
    if bin_path is None:
        return base
    bridge, code, detail = _read_bridge()
    if bridge is None:
        base.update({"reason": code, "detail": detail})
        return base
    ok, probe_detail = _probe_bridge(bridge)
    if not ok:
        base.update(
            {
                "reason": "bridge_unavailable",
                "detail": f"{probe_detail} ({bridge['path']})",
                "bridge_port": bridge.get("port"),
                "bridge_pid": bridge.get("pid"),
            }
        )
        return base
    detail = f"dsh-exec bridge online (pid={bridge.get('pid')}, port={bridge.get('port')})"
    if notes:
        detail = f"{detail}; {'; '.join(notes)}"
    base.update(
        {
            "available": True,
            "reason": "ok",
            "detail": detail,
            "bridge_port": bridge.get("port"),
            "bridge_pid": bridge.get("pid"),
        }
    )
    return base


def choose_spawn_transport(effort: str, configured_bin: str | None = None) -> dict[str, Any]:
    """Prefer dshx when the bridge is online. An effort outside the dshx whitelist
    falls back to the default effort and still runs on dshx; headless is only used
    when the bridge is unavailable. Returns ``effective_effort`` for the caller."""
    av = dshx_availability(configured_bin)
    want = str(effort or "").strip().lower()
    if av["available"] and want in DSHX_SUPPORTED_EFFORTS:
        return {
            "transport": "dshx",
            "reason": "preferred",
            "detail": "dsh-exec bridge online",
            "effective_effort": want,
            "dshx": av,
        }
    if av["available"]:
        return {
            "transport": "dshx",
            "reason": "effort_fallback_default",
            "detail": (
                f"dshx CLI accepts efforts {', '.join(DSHX_SUPPORTED_EFFORTS)}; "
                f"requested {want!r} — using default effort {DEFAULT_DSH_REASONING_EFFORT!r}"
            ),
            "effective_effort": DEFAULT_DSH_REASONING_EFFORT,
            "dshx": av,
        }
    return {
        "transport": "dsh-headless",
        "reason": av["reason"],
        "detail": av["detail"],
        "effective_effort": want,
        "dshx": av,
    }


def build_dshx_argv(
    *,
    dshx_bin: str,
    work_dir: str,
    provider: str,
    model_id: str,
    reasoning_effort: str,
    permission_mode: str,
    approval_policy: str,
    dsh_session_id: str | None = None,
) -> list[str]:
    """Render argv for `dshx --json --task-file -` (prompt arrives on stdin)."""
    argv = [
        dshx_bin,
        "--cwd", str(work_dir),
        "--json",
        "--task-file", "-",
        "--provider", str(provider),
        "--model", str(model_id),
        "--effort", str(reasoning_effort),
        "--permission", str(permission_mode),
        "--approval", str(approval_policy),
    ]
    if dsh_session_id:
        argv.extend(["--session", str(dsh_session_id)])
    return argv


def list_dsh_workspaces(dsh_home_path: Path | None = None) -> tuple[list[dict[str, Any]], str | None]:
    """Read persisted DSH desktop workspaces (sidebar groups); no Host API needed."""
    path = workspace_file_path(dsh_home_path)
    if not path.is_file():
        return [], f"workspace file not found: {path}"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return [], f"cannot parse workspace file: {path}"
    tables = data.get("tables") if isinstance(data, dict) else None
    workspaces = tables.get("workspaces") if isinstance(tables, dict) else None
    if not isinstance(workspaces, dict):
        return [], f"workspace file has no tables.workspaces: {path}"
    order_raw = (data.get("global") or {}).get("workspaceIds") if isinstance(data.get("global"), dict) else None
    order = [str(x) for x in order_raw] if isinstance(order_raw, list) else []
    ids = [wid for wid in order if wid in workspaces]
    ids.extend(sorted(wid for wid in workspaces if wid not in ids))
    out: list[dict[str, Any]] = []
    for wid in ids:
        rec = workspaces.get(wid)
        if not isinstance(rec, dict):
            continue
        raw_path = rec.get("path")
        if not isinstance(raw_path, str) or not raw_path.strip():
            continue
        path_text = raw_path.strip()
        session_ids = rec.get("sessionIds") if isinstance(rec.get("sessionIds"), list) else []
        out.append(
            {
                "workspace_id": wid,
                "path": path_text,
                "title": rec.get("title") if isinstance(rec.get("title"), str) else None,
                "exists": os.path.isdir(os.path.expanduser(path_text)),
                "session_count": len(session_ids),
                "updated_at": rec.get("updatedAt"),
            }
        )
    return out, None
