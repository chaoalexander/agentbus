from __future__ import annotations

import os
import subprocess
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


def codex_wake_consumer() -> str | None:
    """
    Detect a running Codex consumer that drains `queue_1.sqlite` itself:
      - "desktop": Codex Desktop / ChatGPT.app bundled app-server
      - "daemon":  any other codex app-server / daemon process

    When one is running, `codex queue --resume` still exits 0 with a resume
    warning, but the queued message is picked up automatically -> RESUME_INFO
    instead of RESUME_WARN. Env override `AGENTBUS_CODEX_WAKE_CONSUMER` is for
    deterministic tests ("none"/"desktop"/"daemon").
    """
    override = os.environ.get("AGENTBUS_CODEX_WAKE_CONSUMER")
    if override is not None:
        val = override.strip().lower()
        return None if val in ("", "none", "0", "false", "off", "no") else val
    try:
        res = subprocess.run(
            ["ps", "-axo", "command="],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except Exception:
        return None
    for line in res.stdout.splitlines():
        low = line.lower()
        if "codex" not in low:
            continue
        if "app-server" in low:
            if any(marker in low for marker in ("codexcli.app/", "/chatgpt.app/", "codex framework", "codex.app/")):
                return "desktop"
            return "daemon"
        if "daemon" in low:
            return "daemon"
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
