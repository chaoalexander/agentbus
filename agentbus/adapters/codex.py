from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..agents import SendAdapter, render_argv
from ..runtime import is_executable_file, iter_binary_candidates

RESUME_WARNING_MARKER = "Warning: message was queued, but could not resume thread"

_DEFAULT_PROBE_ARGS = ("queue", "--help")
_DEFAULT_PROBE_REQUIRE = ("--thread", "--resume")


@dataclass(frozen=True)
class SendResult:
    ok: bool
    exit_code: int
    stdout: str
    stderr: str
    resume_warning: str | None = None
    error: str | None = None


def _probe_codex_queue(binary: str, probe_args: tuple[str, ...], probe_require: tuple[str, ...]) -> tuple[bool, str]:
    try:
        res = subprocess.run(
            [binary, *probe_args],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except Exception as exc:
        return False, str(exc)
    if res.returncode != 0:
        return False, (res.stderr or res.stdout).strip() or f"exit {res.returncode}"
    help_text = res.stdout + "\n" + res.stderr
    for token in probe_require:
        if token not in help_text:
            return False, f"missing {token!r} in `{' '.join(probe_args)}` output"
    return True, "ok"


def resolve_codex_bin(
    configured: str | None = None,
    adapter: SendAdapter | None = None,
    *,
    base_dir: Path | None = None,
) -> tuple[str | None, list[str]]:
    """
    Find a codex binary that implements the declared `send` adapter probe
    (by default `codex queue --thread ... --resume`). Runtime path discovery only:
    no user-specific absolute paths.
    """
    bin_spec = adapter.bin if adapter is not None else "codex"
    candidates, _explicit = iter_binary_candidates(
        bin_spec,
        env_var="AGENTBUS_CODEX_BIN",
        project_override=configured,
        base_dir=base_dir,
    )
    probe_args = (adapter.probe_args if adapter is not None and adapter.probe_args else _DEFAULT_PROBE_ARGS)
    probe_require = (
        adapter.probe_require if adapter is not None and adapter.probe_require else _DEFAULT_PROBE_REQUIRE
    )
    notes: list[str] = []
    for cand in candidates:
        if not is_executable_file(cand):
            notes.append(f"{cand}: not executable")
            continue
        ok, reason = _probe_codex_queue(cand, probe_args, probe_require)
        if ok:
            return cand, notes
        notes.append(f"{cand}: unsupported ({reason})")
    return None, notes


def codex_home() -> Path:
    raw = os.environ.get("CODEX_HOME")
    return Path(raw).expanduser() if raw else Path.home() / ".codex"


def _rollout_info(path: Path) -> dict[str, Any] | None:
    try:
        st = path.stat()
    except OSError:
        return None
    return {"path": str(path), "mtime_ns": st.st_mtime_ns, "size": st.st_size}


def _newest_rollout_info(sessions_dir: Path, thread_id: str) -> dict[str, Any] | None:
    if not thread_id or not sessions_dir.is_dir():
        return None
    best: dict[str, Any] | None = None
    best_mtime = -1
    try:
        candidates = sessions_dir.rglob("*.jsonl")
        for p in candidates:
            if thread_id not in p.name:
                continue
            info = _rollout_info(p)
            if info is not None and int(info["mtime_ns"]) > best_mtime:
                best, best_mtime = info, int(info["mtime_ns"])
    except OSError:
        return None
    return best


def capture_dispatch_baseline(thread_id: str) -> dict[str, Any]:
    """Capture local, zero-quota consumption evidence baseline BEFORE `codex queue`."""
    home = codex_home()
    sessions_dir = home / "sessions"
    rollout = _newest_rollout_info(sessions_dir, thread_id)
    return {
        "queue_db": str(home / "queue_1.sqlite"),
        "sessions_dir": str(sessions_dir),
        "rollout": rollout,
        "captured_at": int(time.time()),
    }


def _queue_row_present(queue_db: str | None, thread_id: str, wake_id: str) -> bool | None:
    if not queue_db:
        return None
    path = Path(str(queue_db))
    if not path.is_file():
        return None
    try:
        con = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1.0)
        try:
            row = con.execute(
                "SELECT COUNT(*) FROM queued_items WHERE thread_id = ? AND payload_json LIKE ?",
                (thread_id, f"%{wake_id}%"),
            ).fetchone()
            return bool(row and int(row[0]) > 0)
        finally:
            con.close()
    except Exception:
        return None


def finalize_dispatch_meta(meta: dict[str, Any], *, thread_id: str, wake_id: str) -> dict[str, Any]:
    present = _queue_row_present(meta.get("queue_db"), thread_id, wake_id)
    out = dict(meta)
    out["queued_row_present_at_dispatch"] = present
    return out


def check_wake_consumption(
    *,
    thread_id: str,
    wake_id: str,
    dispatch_meta: dict[str, Any] | None,
) -> dict[str, Any]:
    """
    Local zero-quota consumption evidence for a dispatched codex wake.

    Strength hierarchy (never claim more than the data proves):
      - strong: rollout mtime/size advanced compared with the pre-dispatch
        baseline snapshot (primary evidence: the thread actually wrote new
        turns after the wake was queued).
      - weak: the queued_items row for this wake_id disappeared, but the
        rollout did not advance. Recorded as `consumed_weak` only.
      - negative: queued row still present, or no evidence at all.
    """
    meta = dispatch_meta if isinstance(dispatch_meta, dict) else {}
    qdb = meta.get("queue_db")
    present_now = _queue_row_present(qdb, thread_id, wake_id) if qdb else None
    baseline_rollout = meta.get("rollout") if isinstance(meta.get("rollout"), dict) else None
    sessions_dir_raw = meta.get("sessions_dir")
    current_rollout: dict[str, Any] | None = None
    if baseline_rollout and baseline_rollout.get("path"):
        current_rollout = _rollout_info(Path(str(baseline_rollout["path"])))
    elif sessions_dir_raw:
        current_rollout = _newest_rollout_info(Path(str(sessions_dir_raw)), thread_id)
    rollout_advanced = False
    if baseline_rollout and baseline_rollout.get("path"):
        if current_rollout is not None:
            rollout_advanced = (
                current_rollout["path"] != baseline_rollout.get("path")
                or int(current_rollout["mtime_ns"]) != int(baseline_rollout.get("mtime_ns", -1))
                or int(current_rollout["size"]) != int(baseline_rollout.get("size", -1))
            )
    else:
        # No rollout existed before dispatch; a rollout for this thread appearing now counts as advance.
        rollout_advanced = current_rollout is not None
    queue_row_gone = bool(meta.get("queued_row_present_at_dispatch") is True and present_now is False)
    base = {
        "queue_row_present_now": present_now,
        "queued_row_present_at_dispatch": meta.get("queued_row_present_at_dispatch"),
        "queue_row_gone": queue_row_gone,
        "rollout_advanced": rollout_advanced,
        "rollout_baseline": baseline_rollout,
        "rollout_now": current_rollout,
        "strong": False,
        "weak": False,
        "strength": None,
    }
    if present_now is True:
        return {**base, "evidence": "queue_row_present"}
    if rollout_advanced:
        return {**base, "strong": True, "evidence": "rollout_advanced", "strength": "strong"}
    if queue_row_gone:
        return {**base, "weak": True, "evidence": "queue_row_gone", "strength": "weak"}
    return {**base, "evidence": "no_evidence"}


def codex_desktop_window_count() -> int | None:
    """Best-effort count of open Codex Desktop (ChatGPT.app) windows on macOS.

    Returns None when not detectable (non-macOS or System Events error); returns
    0 when the app is not running or has no open windows.
    """
    if sys.platform != "darwin":
        return None
    script = 'tell application "System Events" to count windows of process "ChatGPT"'
    try:
        res = subprocess.run(
            ["osascript", "-e", script],
            capture_output=True,
            text=True,
            timeout=3,
            check=False,
        )
    except Exception:
        return None
    if res.returncode == 0:
        try:
            return int(res.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            return None
    err = ((res.stderr or "") + "\n" + (res.stdout or "")).lower()
    if "process" in err and ("can’t get process" in err or "can't get process" in err or "not found" in err or "invalid" in err):
        return 0
    return None


def send_with_adapter(
    adapter: SendAdapter,
    *,
    codex_bin: str,
    session_id: str,
    message: str,
    cwd: str | None = None,
    context: dict[str, Any] | None = None,
    timeout_s: int = 30,
) -> SendResult:
    """Deliver one message using a declared codex-queue `send` adapter."""
    ctx = context or {}
    values: dict[str, Any] = {
        "session_id": session_id,
        "message": message,
        "cwd": cwd or "",
        "project_id": ctx.get("project_id", ""),
        "run_id": ctx.get("run_id", ""),
        "attempt_id": ctx.get("attempt_id", ""),
        "dedupe_key": ctx.get("dedupe_key", ""),
        "status": ctx.get("status", ""),
    }
    cmd = [codex_bin, *render_argv(adapter.args, values)]
    if cwd and Path(cwd).is_dir() and adapter.cwd_args:
        cmd.extend(render_argv(adapter.cwd_args, values))
    try:
        res = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return SendResult(
            ok=False,
            exit_code=-1,
            stdout="",
            stderr="",
            error=f"codex queue timed out after {timeout_s}s",
        )
    except Exception as exc:
        return SendResult(ok=False, exit_code=-1, stdout="", stderr="", error=str(exc))

    stdout = res.stdout.strip()
    stderr = res.stderr.strip()
    if res.returncode != 0:
        return SendResult(
            ok=False,
            exit_code=res.returncode,
            stdout=stdout,
            stderr=stderr,
            error=stderr or stdout or f"codex queue exited {res.returncode}",
        )

    warning = None
    if RESUME_WARNING_MARKER in stderr:
        for line in stderr.splitlines():
            if RESUME_WARNING_MARKER in line:
                warning = line.strip()
                break
        if warning is None:
            warning = stderr
    return SendResult(
        ok=True,
        exit_code=0,
        stdout=stdout,
        stderr=stderr,
        resume_warning=warning,
    )
