from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

from ..config import DEFAULT_CODEX_CANDIDATES

RESUME_WARNING_MARKER = "Warning: message was queued, but could not resume thread"


@dataclass(frozen=True)
class SendResult:
    ok: bool
    exit_code: int
    stdout: str
    stderr: str
    resume_warning: str | None = None
    error: str | None = None


def _supports_queue_resume(binary: str) -> tuple[bool, str]:
    try:
        res = subprocess.run(
            [binary, "queue", "--help"],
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
    if "--thread" not in help_text or "--resume" not in help_text:
        return False, "missing --thread/--resume flags in `codex queue --help`"
    return True, "ok"


def resolve_codex_bin(configured: str | None = None) -> tuple[str | None, list[str]]:
    """
    Find a codex binary that actually implements `codex queue --thread ... --resume`.
    Returns (binary_path_or_None, diagnostic_notes).
    """
    explicit = os.environ.get("AGENTBUS_CODEX_BIN") or configured
    candidates: list[str] = []
    if explicit:
        # When explicitly configured, fail closed on that binary rather than silently switching.
        candidates.append(explicit)
    else:
        for raw in (*DEFAULT_CODEX_CANDIDATES, shutil.which("codex")):
            if raw and raw not in candidates:
                candidates.append(raw)

    notes: list[str] = []
    for cand in candidates:
        path = Path(cand)
        if not (path.is_file() and os.access(path, os.X_OK)):
            notes.append(f"{cand}: not executable")
            continue
        ok, reason = _supports_queue_resume(cand)
        if ok:
            return cand, notes
        notes.append(f"{cand}: unsupported ({reason})")
    return None, notes


def send_queue_message(
    *,
    codex_bin: str,
    thread_id: str,
    message: str,
    cwd: str | None = None,
    timeout_s: int = 30,
) -> SendResult:
    """
    Send a message to an existing Codex session via `codex queue --thread ... --resume`.
    Detects the stderr warning emitted when queueing succeeds but resume fails (CLI exits 0).
    """
    cmd = [codex_bin, "queue", "--thread", thread_id, "--message", message, "--resume"]
    if cwd and Path(cwd).is_dir():
        cmd.extend(["-C", cwd])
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
