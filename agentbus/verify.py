from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from .config import ensure_private_dir, project_logs_dir, run_work_dir
from .events import log_event
from .gitinfo import snapshot_git
from .registry import get_project
from .store import connect_bus, enqueue_wake_in_tx


def kill_process_group(pgid: int, grace_s: float = 2.0) -> None:
    """Best-effort SIGTERM -> SIGKILL for a detached process group."""
    if pgid <= 1:
        return
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except PermissionError:
        return
    deadline = time.time() + grace_s
    while time.time() < deadline:
        try:
            os.kill(pgid, 0)
        except ProcessLookupError:
            return
        except PermissionError:
            break
        time.sleep(0.1)
    try:
        os.killpg(pgid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def is_pid_alive(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _tail_text(path: Path, max_chars: int = 800) -> str:
    if not path.is_file():
        return ""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    text = text.strip()
    if len(text) <= max_chars:
        return text
    return "...\n" + text[-max_chars:]


def _agentbus_pythonpath() -> str:
    pkg_parent = str(Path(__file__).resolve().parents[1])
    existing = os.environ.get("PYTHONPATH", "")
    return f"{pkg_parent}{os.pathsep}{existing}" if existing else pkg_parent


def spawn_verify_detached(project_id: str, attempt_id: str) -> int:
    """Spawn internal `_verify` detached from reaper and any terminal session."""
    env = os.environ.copy()
    env["PYTHONPATH"] = _agentbus_pythonpath()
    proc = subprocess.Popen(
        [sys.executable, "-m", "agentbus", "_verify", "--project", project_id, "--attempt", attempt_id],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
        close_fds=True,
    )
    return proc.pid


def run_verify_worker(project_id: str, attempt_id: str) -> int:
    """Internal entry point executed detached by reaper for async verification."""
    from .reaper import kickstart_reaper
    from .wake import drain_outbox_for_project

    proj = get_project(project_id)
    if proj is None:
        return 1

    conn = connect_bus(project_id)
    try:
        attempt = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if attempt is None or attempt["status"] != "verifying" or attempt["wake_enqueued"]:
            return 0
        run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (attempt["run_id"],)).fetchone()
        if run_row is None or not run_row["verify_cmd"]:
            return 0

        verify_cmd = str(run_row["verify_cmd"])
        verify_cwd = run_work_dir(proj.root_path, run_row)
        logs_dir = ensure_private_dir(project_logs_dir(project_id))
        log_path = logs_dir / f"{attempt_id}.verify.log"
        now = int(time.time())
        due_at = int(attempt["verify_due_at"] or (now + int(run_row["verify_timeout_s"])))
        remaining = max(1, due_at - now)

        conn.execute(
            "UPDATE attempts SET verify_log_path = ? WHERE attempt_id = ? AND wake_enqueued = 0",
            (str(log_path), attempt_id),
        )

        timed_out = False
        exit_code: int | None = None
        launch_err: str | None = None
        fd = os.open(str(log_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "wb") as lf:
                header = f"# agentbus verify\n# run={run_row['run_id']} attempt={attempt_id}\n# cwd={verify_cwd}\n# cmd={verify_cmd}\n\n"
                lf.write(header.encode("utf-8"))
                lf.flush()
                proc = subprocess.Popen(
                    verify_cmd,
                    shell=True,
                    cwd=str(verify_cwd),
                    stdin=subprocess.DEVNULL,
                    stdout=lf,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                )
                # Store the verify command's own process group leader PID so reaper can kill it cleanly.
                conn.execute(
                    "UPDATE attempts SET verify_pid = ? WHERE attempt_id = ? AND wake_enqueued = 0",
                    (proc.pid, attempt_id),
                )
                log_event(
                    conn,
                    kind="verification_command_started",
                    run_id=run_row["run_id"],
                    attempt_id=attempt_id,
                    actor="verify",
                    data={"verify_pid": proc.pid, "verify_cmd": verify_cmd},
                    ts=now,
                )
                try:
                    exit_code = proc.wait(timeout=remaining)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    kill_process_group(proc.pid)
                    exit_code = -1
                    lf.write(f"\n# TIMEOUT after {remaining}s\n".encode("utf-8"))
                else:
                    lf.write(f"\n# EXIT_CODE={exit_code}\n".encode("utf-8"))
        except Exception as exc:
            launch_err = str(exc)

        end_snap = snapshot_git(verify_cwd)
        conn.execute(
            "UPDATE attempts SET verify_exit_code = ?, end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ? AND wake_enqueued = 0",
            (exit_code, end_snap.head_sha, end_snap.dirty_count, attempt_id),
        )

        worker_summary = attempt["summary"] or ""
        tail = _tail_text(log_path, max_chars=500)
        if timed_out:
            status = "gate_failed"
            fclass = "verify_timeout"
            cause = "verify_timeout"
            summary = f"{worker_summary} | verify timed out ({verify_cmd})".strip(" |")
            extra = tail or None
        elif launch_err is not None:
            status = "gate_failed"
            fclass = "verify_failed"
            cause = "verify_launch_failed"
            summary = f"{worker_summary} | verify failed to start: {launch_err}".strip(" |")
            extra = None
        elif exit_code == 0:
            status = "succeeded"
            fclass = None
            cause = "verify_passed"
            summary = f"{worker_summary} | verify passed (exit 0)".strip(" |")
            extra = f"verify_cmd: {verify_cmd}"
        else:
            status = "gate_failed"
            fclass = "gate_failed"
            cause = "verify_gate_failed"
            summary = f"{worker_summary} | verify failed exit={exit_code} ({verify_cmd})".strip(" |")
            extra = tail or None

        conn.execute("BEGIN IMMEDIATE")
        try:
            fresh = conn.execute(
                "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)
            ).fetchone()
            if fresh is not None and fresh["status"] == "verifying" and not fresh["wake_enqueued"]:
                log_event(
                    conn,
                    kind="verification_finished",
                    run_id=run_row["run_id"],
                    attempt_id=attempt_id,
                    actor="verify",
                    data={
                        "exit_code": exit_code,
                        "timed_out": timed_out,
                        "launch_error": launch_err,
                        "status": status,
                        "failure_class": fclass,
                        "verify_cmd": verify_cmd,
                    },
                )
                enqueue_wake_in_tx(
                    conn,
                    project_id=project_id,
                    run_id=run_row["run_id"],
                    attempt_id=attempt_id,
                    status=status,
                    failure_class=fclass,
                    retryable=False,
                    summary=summary,
                    evidence_path=str(log_path),
                    extra_notes=extra,
                    actor="verify",
                    cause=cause,
                )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

        kickstart_reaper()
        drain_outbox_for_project(project_id, proj.config.get("codex_bin"))
        return 0
    finally:
        conn.close()
