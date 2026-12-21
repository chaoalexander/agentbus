from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from ..config import DEFAULT_DSH_CANDIDATES, ensure_private_dir, project_logs_dir, write_private_file
from ..events import TERMINAL_ATTEMPT_STATES, log_event
from ..gitinfo import snapshot_git
from ..store import connect_bus, enqueue_wake_in_tx

# Only exact, structured JSON reason.error.code matches are classified specifically.
# Everything else (including free-form error messages or stderr noise) stays "unknown"
# and is never guessed as retryable.
_KNOWN_DSH_ERROR_CODES = {
    "MISSING_CREDENTIAL": "credential_error",
}


def resolve_dsh_bin(configured: str | None = None) -> tuple[str | None, list[str]]:
    explicit = os.environ.get("AGENTBUS_DSH_BIN") or configured
    candidates: list[str] = []
    if explicit:
        candidates.append(explicit)
    else:
        for raw in (*DEFAULT_DSH_CANDIDATES, shutil.which("dsh")):
            if raw and raw not in candidates:
                candidates.append(raw)

    notes: list[str] = []
    for cand in candidates:
        p = Path(cand)
        if p.is_file() and os.access(p, os.X_OK):
            return cand, notes
        notes.append(f"{cand}: not executable")
    return None, notes


def verify_dsh_profile(dsh_bin: str, profile: str) -> tuple[bool, str]:
    if profile == "desktop":
        return False, "profile 'desktop' is managed exclusively by the Electron application"
    try:
        res = subprocess.run(
            [dsh_bin, "--profile", profile, "--help"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except Exception as exc:
        return False, f"failed to check dsh profile '{profile}': {exc}"
    if res.returncode != 0:
        msg = (res.stdout or res.stderr).strip().splitlines()
        detail = msg[-1] if msg else f"exit {res.returncode}"
        return False, f"dsh profile '{profile}' check failed: {detail}"
    return True, "ok"


def build_dsh_prompt(
    *,
    original_prompt: str,
    project_id: str,
    run_id: str,
    attempt_id: str,
    attempt_token: str,
    work_dir: Path,
) -> str:
    return (
        f"{original_prompt.rstrip()}\n\n"
        "---\n"
        "[agentbus receipt contract]\n"
        f"project: {project_id}\n"
        f"run_id: {run_id}\n"
        f"attempt_id: {attempt_id}\n"
        f"working_directory: {work_dir}\n"
        "When you finish (whether succeeded, failed, or blocked), run EXACTLY ONE of:\n"
        f'  agentbus done --project {project_id} --token {attempt_token} --status succeeded --summary "<one-line result>" [--commit <sha>]\n'
        f'  agentbus done --project {project_id} --token {attempt_token} --status failed --summary "<why it failed>"\n'
        f'  agentbus done --project {project_id} --token {attempt_token} --status blocked --summary "<what decision/input is needed>"\n'
        "Do not mark succeeded if tests or required steps failed. "
        "Exiting without calling `agentbus done` will be reported as ORPHANED (not succeeded).\n"
    )


def parse_dsh_stdout_json(stdout_text: str) -> dict[str, Any]:
    """
    Parse structured JSONL events emitted by `dsh --profile <p> --json` on stdout ONLY.
    Never inspects stderr (which contains Electron codesign noise on macOS).
    """
    session_id: str | None = None
    final_event: dict[str, Any] | None = None
    error_event: dict[str, Any] | None = None
    for line in stdout_text.splitlines():
        s = line.strip()
        if not s.startswith("{"):
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        etype = obj.get("type")
        if etype == "session" and isinstance(obj.get("sessionId"), str):
            session_id = obj["sessionId"]
        elif etype == "final":
            final_event = obj
        elif etype == "error":
            error_event = obj
    return {
        "session_id": session_id,
        "final": final_event,
        "error": error_event,
    }


def classify_dsh_exit(returncode: int, parsed: dict[str, Any]) -> tuple[str, str, bool, str]:
    """
    Classify a DSH process exit when no `agentbus done` receipt was recorded.
    Returns (status, failure_class, retryable, summary).
    Conservative rule: unknown stays `unknown` with retryable=False.
    """
    final_ev = parsed.get("final")
    err_ev = parsed.get("error")

    if isinstance(final_ev, dict):
        reason = final_ev.get("reason")
        if isinstance(reason, dict) and reason.get("kind") == "error":
            err = reason.get("error") if isinstance(reason.get("error"), dict) else {}
            code = err.get("code") if isinstance(err.get("code"), str) else None
            msg = err.get("message") if isinstance(err.get("message"), str) else "dsh final error"
            fclass = _KNOWN_DSH_ERROR_CODES.get(code, "unknown") if code else "unknown"
            prefix = f"[{code}] " if code else ""
            return "failed", fclass, False, f"{prefix}{msg[:300]}"

    if isinstance(err_ev, dict) and returncode != 0:
        msg = err_ev.get("message") if isinstance(err_ev.get("message"), str) else "dsh error event"
        return "failed", "unknown", False, msg[:300]

    if returncode == 0:
        snippet = ""
        if isinstance(final_ev, dict) and isinstance(final_ev.get("text"), str) and final_ev["text"].strip():
            snippet = f" (final text: {final_ev['text'].strip()[:200]})"
        return (
            "orphaned",
            "no_done_receipt",
            False,
            f"dsh exited 0 without calling `agentbus done`{snippet}",
        )

    return (
        "orphaned",
        "unknown",
        False,
        f"dsh exited {returncode} without calling `agentbus done` or structured error code",
    )


def _agentbus_pythonpath() -> str:
    pkg_parent = str(Path(__file__).resolve().parents[2])
    existing = os.environ.get("PYTHONPATH", "")
    return f"{pkg_parent}{os.pathsep}{existing}" if existing else pkg_parent


def spawn_dsh_wrapper_detached(project_id: str, attempt_id: str) -> int:
    """Launch internal `_spawn_dsh` detached from the caller's terminal session."""
    env = os.environ.copy()
    env["PYTHONPATH"] = _agentbus_pythonpath()
    proc = subprocess.Popen(
        [sys.executable, "-m", "agentbus", "_spawn_dsh", "--project", project_id, "--attempt", attempt_id],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
        close_fds=True,
    )
    return proc.pid


def run_dsh_wrapper(project_id: str, attempt_id: str) -> int:
    """Internal entry point executed by `_spawn_dsh` (already detached)."""
    from ..registry import get_project
    from ..reaper import kickstart_reaper
    from ..wake import drain_outbox_for_project

    proj = get_project(project_id)
    if proj is None:
        return 1

    conn = connect_bus(project_id)
    try:
        attempt = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if attempt is None:
            return 1
        run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (attempt["run_id"],)).fetchone()
        if run_row is None:
            return 1
        if attempt["status"] in TERMINAL_ATTEMPT_STATES or attempt["status"] == "verifying" or attempt["wake_enqueued"]:
            return 0

        dsh_bin, notes = resolve_dsh_bin(proj.config.get("dsh_bin"))
        now = int(time.time())
        if dsh_bin is None:
            conn.execute("BEGIN IMMEDIATE")
            enqueue_wake_in_tx(
                conn,
                project_id=project_id,
                run_id=run_row["run_id"],
                attempt_id=attempt_id,
                status="failed",
                failure_class="unknown",
                retryable=False,
                summary=f"dsh binary not found at spawn time ({'; '.join(notes)})",
                actor="dsh",
                cause="dsh_bin_missing",
                now=now,
            )
            conn.execute("COMMIT")
            kickstart_reaper()
            drain_outbox_for_project(project_id, proj.config.get("codex_bin"))
            return 1

        work_dir = proj.root_path
        logs_dir = ensure_private_dir(project_logs_dir(project_id))
        cmd_path = logs_dir / f"{attempt_id}.cmd.json"
        stdout_path = logs_dir / f"{attempt_id}.stdout.jsonl"
        stderr_path = logs_dir / f"{attempt_id}.stderr.log"

        add_dirs = [str(work_dir)]
        common_str = str(proj.git_common_dir)
        try:
            proj.git_common_dir.relative_to(work_dir)
        except ValueError:
            if common_str not in add_dirs:
                add_dirs.append(common_str)

        profile = run_row["target_profile"] or proj.config.get("dsh_profile") or "headless"
        perm_mode = run_row["permission_mode"] or proj.config.get("dsh_permission_mode") or "workspace-write"
        approval_policy = run_row["approval_policy"] or proj.config.get("dsh_approval_policy") or "ask"

        cmd = [
            dsh_bin,
            "--profile",
            profile,
            "--json",
            "--permission-mode",
            perm_mode,
            "--approval-policy",
            approval_policy,
        ]
        for ad in add_dirs:
            cmd.extend(["--add-dir", ad])
        if run_row["dsh_session_id"]:
            cmd.extend(["--session-id", run_row["dsh_session_id"]])
        cmd.append("-")

        start_snap = snapshot_git(work_dir)
        original_prompt = Path(run_row["prompt_path"]).read_text(encoding="utf-8")
        full_prompt = build_dsh_prompt(
            original_prompt=original_prompt,
            project_id=project_id,
            run_id=run_row["run_id"],
            attempt_id=attempt_id,
            attempt_token=attempt["attempt_token"],
            work_dir=work_dir,
        )

        meta = {
            "attempt_id": attempt_id,
            "run_id": run_row["run_id"],
            "project_id": project_id,
            "cwd": str(work_dir),
            "cmd": cmd,
            "profile": profile,
            "permission_mode": perm_mode,
            "approval_policy": approval_policy,
            "add_dirs": add_dirs,
            "started_at": now,
            "start_head_sha": start_snap.head_sha,
            "start_dirty_count": start_snap.dirty_count,
        }
        write_private_file(cmd_path, json.dumps(meta, indent=2, ensure_ascii=False) + "\n")

        lease_until = now + int(run_row["lease_s"])
        claimed_ns = time.time_ns()
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            UPDATE attempts
            SET status = 'running',
                start_head_sha = ?,
                start_dirty_count = ?,
                cmd_path = ?,
                stdout_path = ?,
                stderr_path = ?,
                started_at = ?,
                lease_until = ?,
                claimed_at_ns = ?
            WHERE attempt_id = ? AND status = 'queued' AND wake_enqueued = 0
            """,
            (
                start_snap.head_sha,
                start_snap.dirty_count,
                str(cmd_path),
                str(stdout_path),
                str(stderr_path),
                now,
                lease_until,
                claimed_ns,
                attempt_id,
            ),
        )
        if cur.rowcount != 1:
            conn.execute("ROLLBACK")
            return 0
        conn.execute("UPDATE runs SET state = 'running', updated_at = ? WHERE run_id = ?", (now, run_row["run_id"]))
        log_event(
            conn,
            kind="attempt_started",
            run_id=run_row["run_id"],
            attempt_id=attempt_id,
            actor=attempt["worker_agent"] or "dsh",
            data={
                "attempt_no": attempt["attempt_no"],
                "worker_agent": attempt["worker_agent"],
                "via": "spawn",
                "lease_until": lease_until,
                "start_head_sha": start_snap.head_sha,
                "start_dirty_count": start_snap.dirty_count,
            },
            ts=now,
        )
        conn.execute("COMMIT")

        # A cancel or forced claim can land between the CAS above and Popen.
        pre_spawn = conn.execute(
            "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()
        if pre_spawn is None or pre_spawn["status"] != "running" or pre_spawn["wake_enqueued"]:
            return 0

        out_fd = os.open(str(stdout_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        err_fd = os.open(str(stderr_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        returncode = -1
        spawn_exc: str | None = None
        aborted_after_spawn = False
        try:
            with os.fdopen(out_fd, "wb") as out_f, os.fdopen(err_fd, "wb") as err_f:
                env = os.environ.copy()
                env["PYTHONPATH"] = _agentbus_pythonpath()
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(work_dir),
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=out_f,
                    stderr=err_f,
                    start_new_session=True,
                )
                curp = conn.execute(
                    "UPDATE attempts SET worker_pid = ? WHERE attempt_id = ? AND status = 'running' AND wake_enqueued = 0",
                    (proc.pid, attempt_id),
                )
                if curp.rowcount != 1:
                    # Cancelled / superseded / timed out while the process was starting:
                    # do not feed the prompt; kill the just-spawned process group.
                    aborted_after_spawn = True
                    aborted_state = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)
                    ).fetchone()
                    log_event(
                        conn,
                        kind="spawn_process_aborted",
                        run_id=run_row["run_id"],
                        attempt_id=attempt_id,
                        actor="dsh",
                        data={
                            "worker_pid": proc.pid,
                            "status": aborted_state["status"] if aborted_state else None,
                            "wake_enqueued": bool(aborted_state["wake_enqueued"]) if aborted_state else None,
                        },
                        ts=now,
                    )
                    kill_process_group(proc.pid)
                    try:
                        proc.wait(timeout=3)
                    except Exception:
                        pass
                else:
                    log_event(
                        conn,
                        kind="spawn_process_started",
                        run_id=run_row["run_id"],
                        attempt_id=attempt_id,
                        actor="dsh",
                        data={"worker_pid": proc.pid, "profile": profile, "permission_mode": perm_mode, "approval_policy": approval_policy},
                        ts=now,
                    )
                    assert proc.stdin is not None
                    try:
                        proc.stdin.write(full_prompt.encode("utf-8"))
                        proc.stdin.close()
                    except BrokenPipeError:
                        pass
                    returncode = proc.wait()
        except Exception as exc:
            spawn_exc = str(exc)
        if aborted_after_spawn:
            return 0

        end_snap = snapshot_git(work_dir)
        stdout_text = stdout_path.read_text(encoding="utf-8", errors="replace") if stdout_path.exists() else ""
        parsed = parse_dsh_stdout_json(stdout_text)
        conn.execute(
            """
            UPDATE attempts
            SET end_head_sha = ?,
                end_dirty_count = ?,
                worker_session_id = COALESCE(?, worker_session_id)
            WHERE attempt_id = ? AND wake_enqueued = 0
            """,
            (end_snap.head_sha, end_snap.dirty_count, parsed.get("session_id"), attempt_id),
        )

        # Re-check whether DSH already called `agentbus done` or reaper timed it out / cancelled it.
        fresh = conn.execute("SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if fresh is not None and not fresh["wake_enqueued"] and fresh["status"] == "running":
            if spawn_exc is not None:
                status, fclass, retryable, summary = (
                    "failed",
                    "unknown",
                    False,
                    f"failed to launch dsh: {spawn_exc}",
                )
            else:
                status, fclass, retryable, summary = classify_dsh_exit(returncode, parsed)
            extra_notes = None
            if end_snap.head_sha != start_snap.head_sha or end_snap.dirty_count != start_snap.dirty_count:
                extra_notes = (
                    f"git delta: HEAD {start_snap.head_sha}->{end_snap.head_sha}, "
                    f"dirty {start_snap.dirty_count}->{end_snap.dirty_count}"
                )
            conn.execute("BEGIN IMMEDIATE")
            enqueue_wake_in_tx(
                conn,
                project_id=project_id,
                run_id=run_row["run_id"],
                attempt_id=attempt_id,
                status=status,
                failure_class=fclass,
                retryable=retryable,
                summary=summary,
                evidence_path=str(stdout_path),
                extra_notes=extra_notes,
                actor="dsh",
                cause="spawn_launch_failed" if spawn_exc is not None else "spawn_wrapper_exit",
            )
            conn.execute("COMMIT")

        kickstart_reaper()
        drain_outbox_for_project(project_id, proj.config.get("codex_bin"))
        return 0
    finally:
        conn.close()
