from __future__ import annotations

import fcntl
import os
import plistlib
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from .adapters.dsh import spawn_dsh_wrapper_detached
from .config import (
    REAPER_INTERVAL_S,
    REAPER_LABEL,
    REAPER_PLIST_PATH,
    agentbus_home,
    ensure_private_dir,
    project_reap_lock_path,
)
from .gitinfo import snapshot_git
from .notify import notify
from .registry import ProjectRecord, list_projects
from .store import connect_bus, enqueue_wake_in_tx, make_attempt_token
from .verify import is_pid_alive, kill_process_group, spawn_verify_detached
from .wake import drain_outbox_for_project

_QUEUED_SPAWN_GRACE_S = 10
_DEAD_PID_GRACE_S = 3


def _agentbus_pythonpath() -> str:
    pkg_parent = str(Path(__file__).resolve().parents[1])
    existing = os.environ.get("PYTHONPATH", "")
    return f"{pkg_parent}{os.pathsep}{existing}" if existing else pkg_parent


def reaper_plist_bytes(interval_s: int = REAPER_INTERVAL_S) -> bytes:
    """Render the single static global LaunchAgent plist for `com.agentbus.reap`."""
    logs_dir = ensure_private_dir(agentbus_home() / "logs")
    env_vars: dict[str, str] = {
        "PYTHONPATH": _agentbus_pythonpath(),
        "PATH": "/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    }
    if os.environ.get("AGENTBUS_HOME"):
        env_vars["AGENTBUS_HOME"] = str(agentbus_home())
    data = {
        "Label": REAPER_LABEL,
        "ProgramArguments": [sys.executable, "-m", "agentbus", "_reap"],
        "StartInterval": int(interval_s),
        "RunAtLoad": True,
        "KeepAlive": False,
        "EnvironmentVariables": env_vars,
        "StandardOutPath": str(logs_dir / "reap.out.log"),
        "StandardErrorPath": str(logs_dir / "reap.err.log"),
    }
    return plistlib.dumps(data)


def install_reaper_plist(interval_s: int = REAPER_INTERVAL_S) -> dict[str, Any]:
    """Install/reload the single global `com.agentbus.reap` LaunchAgent."""
    if sys.platform != "darwin":
        return {"installed": False, "reason": "launchd is only available on macOS"}
    REAPER_PLIST_PATH.parent.mkdir(parents=True, exist_ok=True)
    REAPER_PLIST_PATH.write_bytes(reaper_plist_bytes(interval_s))
    uid = os.getuid()
    domain = f"gui/{uid}"
    subprocess.run(
        ["launchctl", "bootout", f"{domain}/{REAPER_LABEL}"],
        capture_output=True,
        text=True,
        check=False,
    )
    boot = subprocess.run(
        ["launchctl", "bootstrap", domain, str(REAPER_PLIST_PATH)],
        capture_output=True,
        text=True,
        check=False,
    )
    return {
        "installed": boot.returncode == 0,
        "plist_path": str(REAPER_PLIST_PATH),
        "label": REAPER_LABEL,
        "interval_s": interval_s,
        "error": (boot.stderr or boot.stdout).strip() if boot.returncode != 0 else None,
    }


def is_reaper_loaded() -> bool:
    if sys.platform != "darwin" or os.environ.get("AGENTBUS_DISABLE_KICKSTART") == "1":
        return False
    res = subprocess.run(
        ["launchctl", "print", f"gui/{os.getuid()}/{REAPER_LABEL}"],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode == 0


def kickstart_reaper() -> bool:
    """Best-effort immediate trigger of the single global reaper LaunchAgent."""
    if sys.platform != "darwin" or os.environ.get("AGENTBUS_DISABLE_KICKSTART") == "1":
        return False
    try:
        res = subprocess.run(
            ["launchctl", "kickstart", f"gui/{os.getuid()}/{REAPER_LABEL}"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        return res.returncode == 0
    except Exception:
        return False


def reap_project(proj: ProjectRecord, *, now: int | None = None, spawn_workers: bool = True) -> dict[str, int]:
    """Run one fast, deterministic sweep for a single project (never blocks on tests)."""
    ts = int(time.time()) if now is None else now
    stats = {
        "verify_started": 0,
        "verify_failed": 0,
        "timeouts": 0,
        "auto_retries": 0,
        "orphaned": 0,
        "respawned_queued": 0,
        "outbox_sent": 0,
        "outbox_dead": 0,
        "stalled_alerts": 0,
    }
    lock_path = project_reap_lock_path(proj.project_id)
    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return stats

        conn = connect_bus(proj.project_id)
        try:
            # 1. Start unstarted async verify jobs detached (zero per-attempt plists).
            if spawn_workers:
                unstarted = conn.execute(
                    "SELECT attempt_id FROM attempts WHERE status = 'verifying' AND verify_started = 0 AND wake_enqueued = 0"
                ).fetchall()
                for row in unstarted:
                    aid = row["attempt_id"]
                    conn.execute("BEGIN IMMEDIATE")
                    cur = conn.execute(
                        "UPDATE attempts SET verify_started = 1 WHERE attempt_id = ? AND status = 'verifying' AND verify_started = 0 AND wake_enqueued = 0",
                        (aid,),
                    )
                    if cur.rowcount != 1:
                        conn.execute("ROLLBACK")
                        continue
                    conn.execute("COMMIT")
                    try:
                        pid = spawn_verify_detached(proj.project_id, aid)
                        conn.execute("UPDATE attempts SET verify_pid = ? WHERE attempt_id = ? AND verify_pid IS NULL", (pid, aid))
                        stats["verify_started"] += 1
                    except Exception as exc:
                        conn.execute("BEGIN IMMEDIATE")
                        enqueue_wake_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_id=conn.execute("SELECT run_id FROM attempts WHERE attempt_id = ?", (aid,)).fetchone()["run_id"],
                            attempt_id=aid,
                            status="gate_failed",
                            failure_class="verify_failed",
                            retryable=False,
                            summary=f"failed to start detached verify worker: {exc}",
                            now=ts,
                        )
                        conn.execute("COMMIT")
                        stats["verify_failed"] += 1

            # 2. Enforce verify timeout / detect crashed verify worker.
            verifying = conn.execute(
                "SELECT * FROM attempts WHERE status = 'verifying' AND verify_started = 1 AND wake_enqueued = 0"
            ).fetchall()
            for att in verifying:
                aid = att["attempt_id"]
                due = att["verify_due_at"]
                vpid = att["verify_pid"]
                if due is not None and due <= ts:
                    # Claim timing_out BEFORE killing verify_pid so _verify cannot race to overwrite it.
                    conn.execute("BEGIN IMMEDIATE")
                    claim_cur = conn.execute(
                        "UPDATE attempts SET status = 'timing_out' WHERE attempt_id = ? AND status = 'verifying' AND wake_enqueued = 0",
                        (aid,),
                    )
                    if claim_cur.rowcount != 1:
                        conn.execute("ROLLBACK")
                        continue
                    conn.execute("COMMIT")
                    if vpid and is_pid_alive(vpid):
                        kill_process_group(vpid)
                    conn.execute("BEGIN IMMEDIATE")
                    enq, _ = enqueue_wake_in_tx(
                        conn,
                        project_id=proj.project_id,
                        run_id=att["run_id"],
                        attempt_id=aid,
                        status="gate_failed",
                        failure_class="verify_timeout",
                        retryable=False,
                        summary=f"{att['summary'] or ''} | verify timed out (detected by reaper)".strip(" |"),
                        evidence_path=att["verify_log_path"],
                        now=ts,
                    )
                    conn.execute("COMMIT")
                    if enq:
                        stats["verify_failed"] += 1
                elif vpid and not is_pid_alive(vpid):
                    # Re-check inside tx to avoid racing a worker that committed right before exiting.
                    conn.execute("BEGIN IMMEDIATE")
                    fresh = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (aid,)
                    ).fetchone()
                    if fresh is not None and fresh["status"] == "verifying" and not fresh["wake_enqueued"]:
                        enq, _ = enqueue_wake_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_id=att["run_id"],
                            attempt_id=aid,
                            status="gate_failed",
                            failure_class="verify_crashed",
                            retryable=False,
                            summary=f"{att['summary'] or ''} | verify process exited without writing result".strip(" |"),
                            evidence_path=att["verify_log_path"],
                            now=ts,
                        )
                        if enq:
                            stats["verify_failed"] += 1
                    conn.execute("COMMIT")

            # 3. Expired leases on running attempts.
            expired = conn.execute(
                "SELECT * FROM attempts WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= ? AND wake_enqueued = 0",
                (ts,),
            ).fetchall()
            for att in expired:
                aid = att["attempt_id"]
                run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (att["run_id"],)).fetchone()
                if run_row is None:
                    continue
                # Atomically claim 'timing_out' BEFORE killing worker_pid so _spawn_dsh cannot race to mark ORPHANED.
                conn.execute("BEGIN IMMEDIATE")
                claim_cur = conn.execute(
                    "UPDATE attempts SET status = 'timing_out' WHERE attempt_id = ? AND status = 'running' AND wake_enqueued = 0",
                    (aid,),
                )
                if claim_cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    continue
                conn.execute("COMMIT")

                if att["dispatch_mode"] == "spawn" and att["worker_pid"] and is_pid_alive(att["worker_pid"]):
                    kill_process_group(att["worker_pid"])
                end_snap = snapshot_git(proj.root_path)
                conn.execute(
                    "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
                    (end_snap.head_sha, end_snap.dirty_count, aid),
                )

                clean_for_retry = (
                    att["dispatch_mode"] == "spawn"
                    and int(run_row["auto_retries_used"]) < int(run_row["max_auto_retries"])
                    and att["start_head_sha"] == end_snap.head_sha
                    and att["start_dirty_count"] == end_snap.dirty_count
                )

                if clean_for_retry and spawn_workers:
                    new_no = int(att["attempt_no"]) + 1
                    new_aid = f"{att['run_id']}-a{new_no}"
                    new_token = make_attempt_token(new_aid)
                    conn.execute("BEGIN IMMEDIATE")
                    fresh = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (aid,)
                    ).fetchone()
                    if fresh is None or fresh["status"] != "timing_out" or fresh["wake_enqueued"]:
                        conn.execute("ROLLBACK")
                        continue
                    conn.execute(
                        """
                        UPDATE attempts
                        SET status = 'timeout', failure_class = 'spawn_timeout', retryable = 1,
                            summary = 'lease expired on clean workspace; auto-retrying',
                            wake_enqueued = 1, finished_at = ?
                        WHERE attempt_id = ? AND wake_enqueued = 0
                        """,
                        (ts, aid),
                    )
                    conn.execute(
                        """
                        INSERT INTO attempts (
                          attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                          worker_agent, status, lease_until
                        ) VALUES (?, ?, ?, ?, 'spawn', ?, 'queued', ?)
                        """,
                        (new_aid, new_token, att["run_id"], new_no, att["worker_agent"], ts + int(run_row["lease_s"])),
                    )
                    conn.execute(
                        """
                        UPDATE runs
                        SET auto_retries_used = auto_retries_used + 1,
                            active_attempt_id = ?,
                            state = 'queued',
                            updated_at = ?
                        WHERE run_id = ?
                        """,
                        (new_aid, ts, att["run_id"]),
                    )
                    conn.execute("COMMIT")
                    spawn_dsh_wrapper_detached(proj.project_id, new_aid)
                    stats["auto_retries"] += 1
                    stats["timeouts"] += 1
                else:
                    fclass = "spawn_timeout" if att["dispatch_mode"] == "spawn" else "pull_timeout"
                    extra = (
                        f"git delta: HEAD {att['start_head_sha']}->{end_snap.head_sha}, "
                        f"dirty {att['start_dirty_count']}->{end_snap.dirty_count}"
                    )
                    if att["dispatch_mode"] == "spawn" and int(run_row["auto_retries_used"]) < int(run_row["max_auto_retries"]):
                        extra += " (skipped auto-retry because workspace changed)"
                    conn.execute("BEGIN IMMEDIATE")
                    fresh = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (aid,)
                    ).fetchone()
                    if fresh is not None and fresh["status"] == "timing_out" and not fresh["wake_enqueued"]:
                        enq, _ = enqueue_wake_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_id=att["run_id"],
                            attempt_id=aid,
                            status="timeout",
                            failure_class=fclass,
                            retryable=False,
                            summary=f"{att['dispatch_mode']} attempt timed out before calling `agentbus done`",
                            evidence_path=att["stdout_path"],
                            extra_notes=extra,
                            now=ts,
                        )
                        if enq:
                            stats["timeouts"] += 1
                            if att["dispatch_mode"] == "pull":
                                notify(
                                    f"agentbus [{proj.project_id}] TIMEOUT",
                                    f"{att['run_id']}: pull lease expired; wake queued for planner",
                                )
                    conn.execute("COMMIT")

            # 4. Dead spawn worker PIDs (wrapper killed violently before writing result).
            dead_candidates = conn.execute(
                """
                SELECT * FROM attempts
                WHERE status = 'running' AND dispatch_mode = 'spawn'
                  AND worker_pid IS NOT NULL AND started_at IS NOT NULL
                  AND started_at <= ? AND wake_enqueued = 0
                """,
                (ts - _DEAD_PID_GRACE_S,),
            ).fetchall()
            for att in dead_candidates:
                if is_pid_alive(att["worker_pid"]):
                    continue
                aid = att["attempt_id"]
                end_snap = snapshot_git(proj.root_path)
                conn.execute("BEGIN IMMEDIATE")
                fresh = conn.execute(
                    "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (aid,)
                ).fetchone()
                if fresh is not None and fresh["status"] == "running" and not fresh["wake_enqueued"]:
                    conn.execute(
                        "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
                        (end_snap.head_sha, end_snap.dirty_count, aid),
                    )
                    enq, _ = enqueue_wake_in_tx(
                        conn,
                        project_id=proj.project_id,
                        run_id=att["run_id"],
                        attempt_id=aid,
                        status="orphaned",
                        failure_class="unknown",
                        retryable=False,
                        summary=f"spawn worker pid {att['worker_pid']} disappeared without calling `agentbus done`",
                        evidence_path=att["stdout_path"],
                        now=ts,
                    )
                    if enq:
                        stats["orphaned"] += 1
                conn.execute("COMMIT")

            # 5. Stuck queued spawn attempts (dispatch died right after COMMIT before launching wrapper).
            if spawn_workers:
                stuck_queued = conn.execute(
                    """
                    SELECT a.attempt_id, a.run_id FROM attempts a
                    JOIN runs r ON r.run_id = a.run_id
                    WHERE a.status = 'queued' AND a.dispatch_mode = 'spawn'
                      AND a.worker_pid IS NULL AND a.started_at IS NULL
                      AND a.wake_enqueued = 0 AND r.updated_at <= ?
                    """,
                    (ts - _QUEUED_SPAWN_GRACE_S,),
                ).fetchall()
                for row in stuck_queued:
                    spawn_dsh_wrapper_detached(proj.project_id, row["attempt_id"])
                    conn.execute("UPDATE runs SET updated_at = ? WHERE run_id = ?", (ts, row["run_id"]))
                    stats["respawned_queued"] += 1

            # 6. WAITING_PLANNER stalled alerts (idempotent).
            stalled = conn.execute(
                """
                SELECT run_id, state, caller_agent, caller_session_id
                FROM runs
                WHERE waiting_planner = 1 AND planner_due_at IS NOT NULL
                  AND planner_due_at <= ? AND planner_notified = 0
                """,
                (ts,),
            ).fetchall()
            for srow in stalled:
                conn.execute("BEGIN IMMEDIATE")
                cur = conn.execute(
                    "UPDATE runs SET planner_notified = 1 WHERE run_id = ? AND waiting_planner = 1 AND planner_notified = 0",
                    (srow["run_id"],),
                )
                conn.execute("COMMIT")
                if cur.rowcount == 1:
                    stats["stalled_alerts"] += 1
                    notify(
                        f"agentbus [{proj.project_id}] STALLED",
                        f"{srow['run_id']} ({srow['state']}) waiting on {srow['caller_agent']}:{srow['caller_session_id']}",
                    )
        finally:
            conn.close()

        # 7. Drain outbox outside DB locks.
        out_stats = drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"), now=ts)
        stats["outbox_sent"] += out_stats["sent"]
        stats["outbox_dead"] += out_stats["dead"]
        return stats
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(lock_fd)


def reap_all_projects(*, now: int | None = None, spawn_workers: bool = True) -> dict[str, dict[str, int]]:
    results: dict[str, dict[str, int]] = {}
    for proj in list_projects():
        results[proj.project_id] = reap_project(proj, now=now, spawn_workers=spawn_workers)
    return results
