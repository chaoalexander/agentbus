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
    run_work_dir,
)
from .events import derive_run_status, log_event
from .gitinfo import snapshot_git
from .i18n import t
from .notify import notify
from .receipts import settle_receipts
from .registry import ProjectRecord, list_projects
from .store import (
    connect_bus,
    enqueue_wake_in_tx,
    expire_queued_attempt_in_tx,
    make_attempt_token,
)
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


def _complete_timing_out_attempt(
    proj: ProjectRecord,
    conn,
    attempt_id: str,
    ts: int,
    spawn_workers: bool,
    stats: dict[str, int],
) -> None:
    """
    Finish an attempt previously claimed as `timing_out` by lease expiry.
    Crash-safe: if the reaper died after claiming timing_out, the next sweep
    picks the row up here instead of leaving it stuck forever.
    """
    att = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
    if att is None or att["status"] != "timing_out" or att["wake_enqueued"]:
        return
    run_id = att["run_id"]
    if att["dispatch_mode"] == "spawn" and att["worker_pid"] and is_pid_alive(att["worker_pid"]):
        kill_process_group(att["worker_pid"])
    run_for_dir = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    end_snap = snapshot_git(run_work_dir(proj.root_path, run_for_dir) if run_for_dir is not None else proj.root_path)
    start_porcelain = att["start_porcelain"]
    if start_porcelain is not None:
        workspace_unchanged = (
            att["start_head_sha"] == end_snap.head_sha and start_porcelain == end_snap.porcelain
        )
    else:
        # Legacy rows migrated from schema versions without the porcelain snapshot.
        workspace_unchanged = (
            att["start_head_sha"] == end_snap.head_sha
            and att["start_dirty_count"] == end_snap.dirty_count
        )
    snapshot_unchanged_for_retry = (
        att["dispatch_mode"] == "spawn" and spawn_workers and workspace_unchanged
    )

    conn.execute("BEGIN IMMEDIATE")
    try:
        fresh_att = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        fresh_run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if (
            fresh_att is None
            or fresh_run is None
            or fresh_att["status"] != "timing_out"
            or fresh_att["wake_enqueued"]
            or fresh_run["active_attempt_id"] != attempt_id
        ):
            conn.execute("ROLLBACK")
            return

        retries_left = int(fresh_run["auto_retries_used"]) < int(fresh_run["max_auto_retries"])
        if snapshot_unchanged_for_retry and retries_left:
            max_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) AS m FROM attempts WHERE run_id = ?", (run_id,)
            ).fetchone()["m"]
            new_no = int(max_no) + 1
            new_aid = f"{run_id}-a{new_no}"
            new_token = make_attempt_token(new_aid)
            queued_until = ts + int(fresh_run["queue_timeout_s"])
            retry_summary = (
                "lease expired with unchanged workspace snapshot (HEAD + status --porcelain); auto-retrying"
            )
            cur = conn.execute(
                """
                UPDATE attempts
                SET status = 'timeout', failure_class = 'spawn_timeout', retryable = 1,
                    summary = ?, wake_enqueued = 1, finished_at = ?,
                    end_head_sha = ?, end_dirty_count = ?
                WHERE attempt_id = ? AND status = 'timing_out' AND wake_enqueued = 0
                """,
                (retry_summary, ts, end_snap.head_sha, end_snap.dirty_count, attempt_id),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                return
            conn.execute(
                """
                INSERT INTO attempts (
                  attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                  worker_agent, status, queued_until
                ) VALUES (?, ?, ?, ?, 'spawn', ?, 'queued', ?)
                """,
                (new_aid, new_token, run_id, new_no, fresh_att["worker_agent"], queued_until),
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
                (new_aid, ts, run_id),
            )
            log_event(
                conn,
                kind="attempt_finished",
                run_id=run_id,
                attempt_id=attempt_id,
                actor="reaper",
                data={
                    "status": "timeout",
                    "failure_class": "spawn_timeout",
                    "retryable": True,
                    "summary": retry_summary,
                    "cause": "lease_expired_auto_retry",
                    "retry_attempt_id": new_aid,
                    "auto_retries_used": int(fresh_run["auto_retries_used"]),
                    "max_auto_retries": int(fresh_run["max_auto_retries"]),
                    "start_head_sha": fresh_att["start_head_sha"],
                    "end_head_sha": end_snap.head_sha,
                    "start_dirty_count": fresh_att["start_dirty_count"],
                    "end_dirty_count": end_snap.dirty_count,
                },
                ts=ts,
            )
            log_event(
                conn,
                kind="attempt_queued",
                run_id=run_id,
                attempt_id=new_aid,
                actor="agentbus",
                data={
                    "attempt_no": new_no,
                    "dispatch_mode": "spawn",
                    "worker_agent": fresh_att["worker_agent"],
                    "queued_until": queued_until,
                    "queue_timeout_s": int(fresh_run["queue_timeout_s"]),
                    "reason": "auto_retry_after_lease_timeout",
                },
                ts=ts,
            )
            conn.execute("COMMIT")
            try:
                spawn_dsh_wrapper_detached(proj.project_id, new_aid)
            except Exception as exc:
                log_event(
                    conn,
                    kind="spawn_launch_failed",
                    run_id=run_id,
                    attempt_id=new_aid,
                    actor="reaper",
                    data={"error": str(exc)[:300]},
                    ts=ts,
                )
            stats["auto_retries"] += 1
            stats["timeouts"] += 1
            return

        extra = (
            f"git delta: HEAD {fresh_att['start_head_sha']}->{end_snap.head_sha}, "
            f"dirty {fresh_att['start_dirty_count']}->{end_snap.dirty_count}"
        )
        if fresh_att["dispatch_mode"] == "spawn" and retries_left:
            if not workspace_unchanged:
                extra += " (skipped auto-retry because workspace changed)"
            elif not spawn_workers:
                extra += " (auto-retry disabled by --no-spawn)"
        conn.execute(
            "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
            (end_snap.head_sha, end_snap.dirty_count, attempt_id),
        )
        if fresh_att["dispatch_mode"] == "spawn":
            fclass = "spawn_timeout"
        elif fresh_att["dispatch_mode"] == "host":
            fclass = "host_timeout"
        else:
            fclass = "pull_timeout"
        enq, _ = enqueue_wake_in_tx(
            conn,
            project_id=proj.project_id,
            run_id=run_id,
            attempt_id=attempt_id,
            status="timeout",
            failure_class=fclass,
            retryable=False,
            summary=f"{fresh_att['dispatch_mode']} attempt timed out before calling `agentbus done`",
            evidence_path=fresh_att["stdout_path"],
            extra_notes=extra,
            actor="reaper",
            cause="lease_expired",
            now=ts,
        )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise

    if enq:
        stats["timeouts"] += 1
        if fresh_att["dispatch_mode"] in ("pull", "host"):
            notify(
                t("notify.timeout.title", project=proj.project_id),
                t("notify.timeout.body", run_id=run_id, mode=fresh_att["dispatch_mode"]),
            )


def reap_project(proj: ProjectRecord, *, now: int | None = None, spawn_workers: bool = True) -> dict[str, int]:
    """Run one fast, deterministic sweep for a single project (never blocks on tests)."""
    ts = int(time.time()) if now is None else now
    stats = {
        "verify_started": 0,
        "verify_failed": 0,
        "timeouts": 0,
        "queue_timeouts": 0,
        "auto_retries": 0,
        "orphaned": 0,
        "respawned_queued": 0,
        "wake_dispatched": 0,
        "wake_consumed": 0,
        "wake_consumed_weak": 0,
        "wake_unconsumed": 0,
        "outbox_dead": 0,
        "stalled_alerts": 0,
        "receipts_settled": 0,
    }
    lock_path = project_reap_lock_path(proj.project_id)
    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return stats

        # 0. Settle worker-written receipt files (sandbox fallback) before anything else.
        receipt_stats = settle_receipts(proj, now=ts)
        stats["receipts_settled"] += receipt_stats["settled"]

        conn = connect_bus(proj.project_id)
        try:
            # 1. Start unstarted async verify jobs detached (zero per-attempt plists).
            if spawn_workers:
                unstarted = conn.execute(
                    "SELECT * FROM attempts WHERE status = 'verifying' AND verify_started = 0 AND wake_enqueued = 0"
                ).fetchall()
                for row in unstarted:
                    aid = row["attempt_id"]
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        cur = conn.execute(
                            "UPDATE attempts SET verify_started = 1 WHERE attempt_id = ? AND status = 'verifying' AND verify_started = 0 AND wake_enqueued = 0",
                            (aid,),
                        )
                        if cur.rowcount != 1:
                            conn.execute("ROLLBACK")
                            continue
                        conn.execute("COMMIT")
                    except Exception:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                    try:
                        pid = spawn_verify_detached(proj.project_id, aid)
                        # A very fast verify worker may finish and enqueue its wake before this
                        # update runs; still record that the reaper dispatched it (and its pid).
                        conn.execute(
                            "UPDATE attempts SET verify_pid = COALESCE(verify_pid, ?) WHERE attempt_id = ?",
                            (pid, aid),
                        )
                        log_event(
                            conn,
                            kind="verification_dispatched",
                            run_id=row["run_id"],
                            attempt_id=aid,
                            actor="reaper",
                            data={"wrapper_pid": pid},
                            ts=ts,
                        )
                        stats["verify_started"] += 1
                    except Exception as exc:
                        conn.execute("BEGIN IMMEDIATE")
                        try:
                            enq, _ = enqueue_wake_in_tx(
                                conn,
                                project_id=proj.project_id,
                                run_id=row["run_id"],
                                attempt_id=aid,
                                status="gate_failed",
                                failure_class="verify_failed",
                                retryable=False,
                                summary=f"failed to start detached verify worker: {exc}",
                                actor="reaper",
                                cause="verify_launch_failed",
                                now=ts,
                            )
                            conn.execute("COMMIT")
                        except Exception:
                            if conn.in_transaction:
                                conn.execute("ROLLBACK")
                            raise
                        if enq:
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
                    enq = False
                    victim = vpid
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        fresh = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (aid,)).fetchone()
                        if fresh is not None and fresh["status"] == "verifying" and not fresh["wake_enqueued"]:
                            log_event(
                                conn,
                                kind="verification_finished",
                                run_id=fresh["run_id"],
                                attempt_id=aid,
                                actor="reaper",
                                data={
                                    "timed_out": True,
                                    "detected_by": "reaper",
                                    "verify_pid": victim,
                                    "verify_due_at": due,
                                    "status": "gate_failed",
                                    "failure_class": "verify_timeout",
                                },
                                ts=ts,
                            )
                            enq, _ = enqueue_wake_in_tx(
                                conn,
                                project_id=proj.project_id,
                                run_id=fresh["run_id"],
                                attempt_id=aid,
                                status="gate_failed",
                                failure_class="verify_timeout",
                                retryable=False,
                                summary=f"{fresh['summary'] or ''} | verify timed out (detected by reaper)".strip(" |"),
                                evidence_path=fresh["verify_log_path"],
                                actor="reaper",
                                cause="verify_timeout",
                                now=ts,
                            )
                            conn.execute("COMMIT")
                        else:
                            conn.execute("ROLLBACK")
                    except Exception:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                    if enq:
                        if victim and is_pid_alive(victim):
                            kill_process_group(victim)
                        stats["verify_failed"] += 1
                elif vpid and not is_pid_alive(vpid):
                    enq = False
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        fresh = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (aid,)).fetchone()
                        if (
                            fresh is not None
                            and fresh["status"] == "verifying"
                            and not fresh["wake_enqueued"]
                            and fresh["verify_pid"]
                            and not is_pid_alive(fresh["verify_pid"])
                        ):
                            log_event(
                                conn,
                                kind="verification_finished",
                                run_id=fresh["run_id"],
                                attempt_id=aid,
                                actor="reaper",
                                data={
                                    "timed_out": False,
                                    "detected_by": "reaper",
                                    "verify_pid": fresh["verify_pid"],
                                    "status": "gate_failed",
                                    "failure_class": "verify_crashed",
                                    "note": "verify process exited without writing result",
                                },
                                ts=ts,
                            )
                            enq, _ = enqueue_wake_in_tx(
                                conn,
                                project_id=proj.project_id,
                                run_id=fresh["run_id"],
                                attempt_id=aid,
                                status="gate_failed",
                                failure_class="verify_crashed",
                                retryable=False,
                                summary=f"{fresh['summary'] or ''} | verify process exited without writing result".strip(" |"),
                                evidence_path=fresh["verify_log_path"],
                                actor="reaper",
                                cause="verify_crashed",
                                now=ts,
                            )
                            conn.execute("COMMIT")
                        else:
                            conn.execute("ROLLBACK")
                    except Exception:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                    if enq:
                        stats["verify_failed"] += 1

            # 3. Recover stale timing_out rows, then expire running leases.
            stale_timing = conn.execute(
                "SELECT attempt_id FROM attempts WHERE status = 'timing_out' AND wake_enqueued = 0"
            ).fetchall()
            for row in stale_timing:
                _complete_timing_out_attempt(proj, conn, row["attempt_id"], ts, spawn_workers, stats)

            expired = conn.execute(
                "SELECT * FROM attempts WHERE status = 'running' AND lease_until IS NOT NULL AND lease_until <= ? AND wake_enqueued = 0",
                (ts,),
            ).fetchall()
            for att in expired:
                aid = att["attempt_id"]
                claimed = False
                conn.execute("BEGIN IMMEDIATE")
                try:
                    fresh = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (aid,)).fetchone()
                    if (
                        fresh is None
                        or fresh["status"] != "running"
                        or fresh["wake_enqueued"]
                        or fresh["lease_until"] is None
                        or int(fresh["lease_until"]) > ts
                    ):
                        conn.execute("ROLLBACK")
                        continue
                    cur = conn.execute(
                        "UPDATE attempts SET status = 'timing_out' WHERE attempt_id = ? AND status = 'running' AND wake_enqueued = 0",
                        (aid,),
                    )
                    if cur.rowcount != 1:
                        conn.execute("ROLLBACK")
                        continue
                    log_event(
                        conn,
                        kind="lease_expired",
                        run_id=fresh["run_id"],
                        attempt_id=aid,
                        actor="reaper",
                        data={
                            "attempt_no": fresh["attempt_no"],
                            "dispatch_mode": fresh["dispatch_mode"],
                            "lease_until": fresh["lease_until"],
                            "worker_pid": fresh["worker_pid"],
                        },
                        ts=ts,
                    )
                    conn.execute("COMMIT")
                    claimed = True
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if claimed:
                    _complete_timing_out_attempt(proj, conn, aid, ts, spawn_workers, stats)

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
                run_for_dir = conn.execute("SELECT * FROM runs WHERE run_id = ?", (att["run_id"],)).fetchone()
                end_snap = snapshot_git(run_work_dir(proj.root_path, run_for_dir) if run_for_dir is not None else proj.root_path)
                conn.execute("BEGIN IMMEDIATE")
                try:
                    fresh = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (aid,)
                    ).fetchone()
                    enq = False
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
                            actor="reaper",
                            cause="spawn_pid_disappeared",
                            now=ts,
                        )
                        conn.execute("COMMIT")
                    else:
                        conn.execute("ROLLBACK")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if enq:
                    stats["orphaned"] += 1

            # 5. QUEUED timeout: nobody claimed/started the attempt before queued_until.
            queued_due = conn.execute(
                "SELECT * FROM attempts WHERE status = 'queued' AND wake_enqueued = 0 AND queued_until IS NOT NULL AND queued_until <= ?",
                (ts,),
            ).fetchall()
            for att in queued_due:
                aid = att["attempt_id"]
                enq = False
                mode = att["dispatch_mode"]
                conn.execute("BEGIN IMMEDIATE")
                try:
                    run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (att["run_id"],)).fetchone()
                    fresh_att = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (aid,)).fetchone()
                    if run_row is not None and fresh_att is not None:
                        enq, _ = expire_queued_attempt_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_row=run_row,
                            attempt_row=fresh_att,
                            now=ts,
                            actor="reaper",
                        )
                    if enq:
                        conn.execute("COMMIT")
                    else:
                        conn.execute("ROLLBACK")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if enq:
                    stats["queue_timeouts"] += 1
                    if mode == "pull":
                        notify(
                            t("notify.queue_timeout.title", project=proj.project_id),
                            t("notify.queue_timeout.body", run_id=att["run_id"]),
                        )

            # 6. Stuck queued spawn attempts (dispatch died right after COMMIT before launching wrapper).
            if spawn_workers:
                stuck_queued = conn.execute(
                    """
                    SELECT a.attempt_id, a.run_id FROM attempts a
                    JOIN runs r ON r.run_id = a.run_id
                    WHERE a.status = 'queued' AND a.dispatch_mode = 'spawn'
                      AND a.worker_pid IS NULL AND a.started_at IS NULL
                      AND a.wake_enqueued = 0
                      AND (a.queued_until IS NULL OR a.queued_until > ?)
                      AND r.updated_at <= ?
                    """,
                    (ts, ts - _QUEUED_SPAWN_GRACE_S),
                ).fetchall()
                for row in stuck_queued:
                    launched = False
                    conn.execute("BEGIN IMMEDIATE")
                    try:
                        cur = conn.execute(
                            "UPDATE runs SET updated_at = ? WHERE run_id = ?",
                            (ts, row["run_id"]),
                        )
                        if cur.rowcount == 1:
                            log_event(
                                conn,
                                kind="spawn_respawned",
                                run_id=row["run_id"],
                                attempt_id=row["attempt_id"],
                                actor="reaper",
                                data={"grace_s": _QUEUED_SPAWN_GRACE_S},
                                ts=ts,
                            )
                            conn.execute("COMMIT")
                            launched = True
                        else:
                            conn.execute("ROLLBACK")
                    except Exception:
                        if conn.in_transaction:
                            conn.execute("ROLLBACK")
                        raise
                    if launched:
                        try:
                            spawn_dsh_wrapper_detached(proj.project_id, row["attempt_id"])
                            stats["respawned_queued"] += 1
                        except Exception as exc:
                            log_event(
                                conn,
                                kind="spawn_launch_failed",
                                run_id=row["run_id"],
                                attempt_id=row["attempt_id"],
                                actor="reaper",
                                data={"error": str(exc)[:300]},
                                ts=ts,
                            )

            # 7. WAITING_PLANNER stalled alerts (derived from events, idempotent).
            candidates = conn.execute(
                """
                SELECT * FROM runs
                WHERE state NOT IN ('queued', 'running', 'verifying', 'cancelled')
                  AND active_attempt_id IS NOT NULL
                """
            ).fetchall()
            for r in candidates:
                derived = derive_run_status(conn, r, now=ts)
                if not derived["stalled"] or derived["stalled_alerted"]:
                    continue
                alerted = False
                conn.execute("BEGIN IMMEDIATE")
                try:
                    fresh = conn.execute("SELECT * FROM runs WHERE run_id = ?", (r["run_id"],)).fetchone()
                    fresh_derived = derive_run_status(conn, fresh, now=ts) if fresh is not None else None
                    if (
                        fresh is not None
                        and fresh_derived is not None
                        and fresh_derived["stalled"]
                        and not fresh_derived["stalled_alerted"]
                    ):
                        log_event(
                            conn,
                            kind="stalled_alert",
                            run_id=fresh["run_id"],
                            attempt_id=fresh["active_attempt_id"],
                            actor="reaper",
                            data={
                                "state": fresh["state"],
                                "caller": f"{fresh['caller_agent']}:{fresh['caller_session_id']}",
                                "wake_id": fresh_derived["wake_id"],
                                "wake_delivered_at": fresh_derived["wake_delivered_at"],
                                "planner_due_at": fresh_derived["planner_due_at"],
                                "planner_grace_s": int(fresh["planner_grace_s"]),
                            },
                            ts=ts,
                        )
                        conn.execute("COMMIT")
                        alerted = True
                    else:
                        conn.execute("ROLLBACK")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if alerted:
                    stats["stalled_alerts"] += 1
                    notify(
                        t("notify.stalled.title", project=proj.project_id),
                        t(
                            "notify.stalled.body",
                            run_id=fresh["run_id"],
                            state=fresh["state"],
                            caller=f"{fresh['caller_agent']}:{fresh['caller_session_id']}",
                        ),
                    )
        finally:
            conn.close()

        # 8. Drain outbox outside DB locks.
        out_stats = drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"), now=ts)
        stats["wake_dispatched"] += out_stats["dispatched"]
        stats["wake_consumed"] += out_stats["consumed"]
        stats["wake_consumed_weak"] += out_stats.get("consumed_weak", 0)
        stats["wake_unconsumed"] += out_stats["unconsumed"]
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
