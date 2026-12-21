from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

from . import __version__
from .adapters.dsh import run_dsh_wrapper, spawn_dsh_wrapper_detached
from .config import parse_duration, project_prompts_dir, write_private_file
from .events import (
    ACTIVE_RUN_STATES,
    TERMINAL_ATTEMPT_STATES,
    TERMINAL_RUN_STATES,
    derive_run_status,
    log_event,
)
from .gitinfo import snapshot_git
from .notify import notify
from .preflight import PreflightError, run_dispatch_preflight
from .reaper import install_reaper_plist, is_reaper_loaded, kickstart_reaper, reap_all_projects
from .registry import ProjectError, list_projects, register_project, resolve_project
from .store import (
    ACTIVE_ATTEMPT_STATES,
    connect_bus,
    enqueue_wake_in_tx,
    expire_queued_attempt_in_tx,
    make_attempt_token,
    next_run_id,
)
from .verify import is_pid_alive, kill_process_group, run_verify_worker
from .wake import drain_outbox_for_project


class _ClaimAbort(Exception):
    def __init__(self, payload: dict[str, Any], exit_code: int = 1, *, commit: bool = False):
        super().__init__(payload.get("message", "claim aborted"))
        self.payload = payload
        self.exit_code = exit_code
        self.commit = commit


class _CancelExit(Exception):
    def __init__(self, payload: dict[str, Any], exit_code: int = 1):
        super().__init__(payload.get("message", "cancel refused"))
        self.payload = payload
        self.exit_code = exit_code


def _print_json(data: dict[str, Any], *, err: bool = False) -> None:
    stream = sys.stderr if err else sys.stdout
    stream.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def _fmt_ts(ts: int | None) -> str:
    if not ts:
        return "-"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def _worker_actor(worker_agent: str | None, worker_session_id: str | None = None) -> str:
    agent = (worker_agent or "worker").strip() or "worker"
    session = (worker_session_id or "").strip()
    return f"{agent}:{session}" if session else agent


def _cmd_init(args: argparse.Namespace) -> int:
    overrides: dict[str, Any] = {}
    if args.dsh_profile:
        if args.dsh_profile == "desktop":
            _print_json(
                {
                    "ok": False,
                    "error_code": "profile_forbidden",
                    "message": "dsh profile 'desktop' cannot be pinned for headless dispatch",
                },
                err=True,
            )
            return 1
        overrides["dsh_profile"] = args.dsh_profile
        overrides["dsh_allowed_profiles"] = [args.dsh_profile]
    if args.dsh_approval_policy:
        overrides["dsh_approval_policy"] = args.dsh_approval_policy
    if args.lease:
        overrides["lease_s"] = parse_duration(args.lease)
    if args.queue_timeout:
        overrides["queue_timeout_s"] = parse_duration(args.queue_timeout)
    if args.verify_timeout:
        overrides["verify_timeout_s"] = parse_duration(args.verify_timeout)
    if args.planner_grace:
        overrides["planner_grace_s"] = parse_duration(args.planner_grace)
    if args.max_retries is not None:
        if args.max_retries < 0:
            _print_json({"ok": False, "error_code": "invalid_retries", "message": "--max-retries must be >= 0"}, err=True)
            return 1
        overrides["max_auto_retries"] = args.max_retries
    if args.codex_bin:
        overrides["codex_bin"] = args.codex_bin
    if args.dsh_bin:
        overrides["dsh_bin"] = args.dsh_bin

    proj, created = register_project(Path.cwd(), project_id=args.alias, config_overrides=overrides or None)
    # Initialize per-project SQLite database immediately so directory permissions are set.
    conn = connect_bus(proj.project_id)
    conn.close()

    result: dict[str, Any] = {
        "ok": True,
        "created": created,
        "project_id": proj.project_id,
        "git_common_dir": str(proj.git_common_dir),
        "root_path": str(proj.root_path),
        "dsh_profile": proj.config["dsh_profile"],
        "dsh_permission_mode": proj.config["dsh_permission_mode"],
        "dsh_approval_policy": proj.config["dsh_approval_policy"],
        "lease_s": proj.config["lease_s"],
        "queue_timeout_s": proj.config["queue_timeout_s"],
        "verify_timeout_s": proj.config["verify_timeout_s"],
        "planner_grace_s": proj.config["planner_grace_s"],
        "max_auto_retries": proj.config["max_auto_retries"],
    }
    if args.install_reaper:
        result["reaper"] = install_reaper_plist()
    _print_json(result)
    return 0


def _cmd_dispatch(args: argparse.Namespace) -> int:
    cwd = Path.cwd()
    proj = resolve_project(cwd, args.project)
    prompt_file = Path(args.prompt_file).expanduser().resolve()

    plan = run_dispatch_preflight(
        project=proj,
        cwd=cwd,
        target_agent=args.to,
        prompt_file=prompt_file,
        caller_raw=args.caller,
        model=args.model,
        profile=args.profile,
        dsh_session_id=args.session_id,
        approval_policy=args.approval_policy,
        permission_mode=args.permission_mode,
        lease_raw=args.lease,
        queue_timeout_raw=args.queue_timeout,
        verify_cmd=args.verify,
        verify_timeout_raw=args.verify_timeout,
        max_retries_override=args.max_retries,
        check_live_codex=True,
    )

    now = int(time.time())
    caller_ident = f"{plan.caller_agent}:{plan.caller_session_id}"
    conn = connect_bus(proj.project_id)
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            if args.retry_of:
                parent = conn.execute("SELECT run_id FROM runs WHERE run_id = ?", (args.retry_of,)).fetchone()
                if parent is None:
                    raise PreflightError(
                        "parent_run_not_found",
                        f"--retry-of run '{args.retry_of}' does not exist in project '{proj.project_id}'",
                    )

            # Runs whose WAITING_PLANNER view is cleared by this planner activity.
            cleared_waiting: list[tuple[str, str | None]] = []
            prior_open = conn.execute(
                """
                SELECT * FROM runs
                WHERE caller_agent = ? AND caller_session_id = ? AND state != 'cancelled'
                  AND active_attempt_id IS NOT NULL
                """,
                (plan.caller_agent, plan.caller_session_id),
            ).fetchall()
            for prior in prior_open:
                if derive_run_status(conn, prior, now=now)["waiting_planner"]:
                    cleared_waiting.append((prior["run_id"], prior["active_attempt_id"]))

            run_id = next_run_id(conn, proj.project_id)
            attempt_id = f"{run_id}-a1"
            attempt_token = make_attempt_token(attempt_id)
            queued_until = now + int(plan.queue_timeout_s)
            stored_prompt = project_prompts_dir(proj.project_id) / f"{run_id}.md"
            write_private_file(stored_prompt, plan.prompt_text)

            mode = "spawn" if plan.target_agent == "dsh" else "pull"
            conn.execute(
                """
                INSERT INTO runs (
                  run_id, project_id, caller_agent, caller_session_id, caller_cwd,
                  target_agent, target_profile, target_model, dsh_session_id,
                  permission_mode, approval_policy, prompt_path,
                  verify_cmd, verify_timeout_s, lease_s, queue_timeout_s, planner_grace_s,
                  max_auto_retries, auto_retries_used, state, active_attempt_id,
                  parent_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'queued', ?, ?, ?, ?)
                """,
                (
                    run_id,
                    proj.project_id,
                    plan.caller_agent,
                    plan.caller_session_id,
                    plan.caller_cwd,
                    plan.target_agent,
                    plan.target_profile,
                    plan.target_model,
                    plan.dsh_session_id,
                    plan.permission_mode,
                    plan.approval_policy,
                    str(stored_prompt),
                    plan.verify_cmd,
                    plan.verify_timeout_s,
                    plan.lease_s,
                    plan.queue_timeout_s,
                    plan.planner_grace_s,
                    plan.max_auto_retries,
                    attempt_id,
                    args.retry_of,
                    now,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO attempts (
                  attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                  worker_agent, status, queued_until
                ) VALUES (?, ?, ?, 1, ?, ?, 'queued', ?)
                """,
                (attempt_id, attempt_token, run_id, mode, plan.target_agent, queued_until),
            )
            log_event(
                conn,
                kind="run_dispatched",
                run_id=run_id,
                actor=caller_ident,
                data={
                    "target_agent": plan.target_agent,
                    "dispatch_mode": mode,
                    "caller": caller_ident,
                    "prompt_path": str(stored_prompt),
                    "lease_s": plan.lease_s,
                    "queue_timeout_s": plan.queue_timeout_s,
                    "verify_cmd": plan.verify_cmd,
                    "verify_timeout_s": plan.verify_timeout_s,
                    "planner_grace_s": plan.planner_grace_s,
                    "max_auto_retries": plan.max_auto_retries,
                    "parent_run_id": args.retry_of,
                    "queued_until": queued_until,
                    "target_profile": plan.target_profile,
                    "approval_policy": plan.approval_policy,
                    "permission_mode": plan.permission_mode,
                },
                ts=now,
            )
            log_event(
                conn,
                kind="attempt_queued",
                run_id=run_id,
                attempt_id=attempt_id,
                actor="agentbus",
                data={
                    "attempt_no": 1,
                    "dispatch_mode": mode,
                    "worker_agent": plan.target_agent,
                    "queued_until": queued_until,
                    "queue_timeout_s": plan.queue_timeout_s,
                    "reason": "dispatch",
                },
                ts=now,
            )
            log_event(
                conn,
                kind="planner_activity",
                run_id=run_id,
                actor=caller_ident,
                data={"new_run_id": run_id, "target_agent": plan.target_agent, "dispatch_mode": mode},
                ts=now,
            )
            for old_run_id, old_attempt_id in cleared_waiting:
                log_event(
                    conn,
                    kind="planner_wait_cleared",
                    run_id=old_run_id,
                    attempt_id=old_attempt_id,
                    actor=caller_ident,
                    data={"by_run_id": run_id},
                    ts=now,
                )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()

    spawn_wrapper_pid: int | None = None
    if mode == "spawn":
        spawn_wrapper_pid = spawn_dsh_wrapper_detached(proj.project_id, attempt_id)
    else:
        notify(
            f"agentbus [{proj.project_id}] new pull task",
            f"{run_id} queued (run `agentbus claim --project {proj.project_id} --run {run_id}`)",
        )

    kickstart_reaper()
    drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))

    out: dict[str, Any] = {
        "ok": True,
        "project_id": proj.project_id,
        "run_id": run_id,
        "attempt_id": attempt_id,
        "dispatch_mode": mode,
        "target_agent": plan.target_agent,
        "target_profile": plan.target_profile,
        "caller": f"{plan.caller_agent}:{plan.caller_session_id}",
        "lease_s": plan.lease_s,
        "queue_timeout_s": plan.queue_timeout_s,
        "queued_until": queued_until,
        "verify_cmd": plan.verify_cmd,
        "state": "queued",
    }
    if mode == "spawn":
        out["spawn_wrapper_pid"] = spawn_wrapper_pid
        out["permission_mode"] = plan.permission_mode
        out["approval_policy"] = plan.approval_policy
    else:
        out["claim_command"] = f"agentbus claim --project {proj.project_id} --run {run_id} --agent <your-agent>"
        out["note"] = "pull mode requires manual trigger in the target window"
    _print_json(out)
    return 0


def _claim_in_place(
    conn,
    *,
    proj,
    run_row,
    active_att,
    worker_agent: str,
    worker_session: str | None,
    actor: str,
    lease_override: int | None,
    now: int,
) -> dict[str, Any] | None:
    """Atomically move a queued pull attempt to running. Returns claim payload or None if CAS lost."""
    aid = active_att["attempt_id"]
    lease_s = lease_override if lease_override is not None else int(run_row["lease_s"])
    lease_until = now + lease_s
    snap = snapshot_git(proj.root_path)
    claimed_ns = time.time_ns()
    cur = conn.execute(
        """
        UPDATE attempts
        SET status = 'running',
            worker_agent = ?,
            worker_session_id = ?,
            start_head_sha = ?,
            start_dirty_count = ?,
            started_at = ?,
            lease_until = ?,
            claimed_at_ns = ?
        WHERE attempt_id = ? AND status = 'queued' AND dispatch_mode = 'pull' AND wake_enqueued = 0
        """,
        (
            worker_agent,
            worker_session,
            snap.head_sha,
            snap.dirty_count,
            now,
            lease_until,
            claimed_ns,
            aid,
        ),
    )
    if cur.rowcount != 1:
        return None
    conn.execute(
        """
        UPDATE runs
        SET active_attempt_id = ?,
            state = 'running',
            waiting_planner = 0,
            planner_due_at = NULL,
            planner_notified = 0,
            updated_at = ?
        WHERE run_id = ?
        """,
        (aid, now, run_row["run_id"]),
    )
    log_event(
        conn,
        kind="attempt_started",
        run_id=run_row["run_id"],
        attempt_id=aid,
        actor=actor,
        data={
            "attempt_no": active_att["attempt_no"],
            "worker_agent": worker_agent,
            "worker_session_id": worker_session,
            "via": "claim",
            "lease_until": lease_until,
            "start_head_sha": snap.head_sha,
            "start_dirty_count": snap.dirty_count,
        },
        ts=now,
    )
    return {
        "run_id": run_row["run_id"],
        "attempt_id": aid,
        "attempt_token": active_att["attempt_token"],
        "attempt_no": active_att["attempt_no"],
        "lease_until": lease_until,
        "new_created": False,
    }


def _cmd_claim(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    request_ns = time.time_ns()
    worker_agent = (args.agent or "pull").strip().lower() or "pull"
    worker_session = args.session.strip() if args.session else None
    actor = _worker_actor(worker_agent, worker_session)
    lease_override = parse_duration(args.lease) if args.lease else None

    conn = connect_bus(proj.project_id)
    expired_any = False
    expired_run_ids: list[str] = []
    post_kills: list[int] = []
    error_out: dict[str, Any] | None = None
    error_code = 0
    selected: dict[str, Any] | None = None
    run_meta: dict[str, Any] = {}
    try:
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = int(time.time())

            if args.run:
                run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run,)).fetchone()
                if run_row is None:
                    raise _ClaimAbort(
                        {
                            "ok": False,
                            "error_code": "run_not_found",
                            "message": f"run '{args.run}' not found in project '{proj.project_id}'",
                        }
                    )
                run_id = run_row["run_id"]
                active_att = (
                    conn.execute(
                        "SELECT * FROM attempts WHERE attempt_id = ?", (run_row["active_attempt_id"],)
                    ).fetchone()
                    if run_row["active_attempt_id"]
                    else None
                )

                # 1) Active queued attempt in a queued run: expiry always wins at/after queued_until.
                if (
                    active_att is not None
                    and active_att["status"] == "queued"
                    and run_row["state"] == "queued"
                ):
                    if active_att["queued_until"] is not None and int(active_att["queued_until"]) <= now:
                        enq, wake_id = expire_queued_attempt_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_row=run_row,
                            attempt_row=active_att,
                            now=now,
                            actor="claim",
                        )
                        if not enq:
                            raise _ClaimAbort(
                                {
                                    "ok": False,
                                    "error_code": "claim_lost",
                                    "message": f"run '{run_id}' changed concurrently; retry claim",
                                }
                            )
                        expired_any = True
                        expired_run_ids.append(run_id)
                        raise _ClaimAbort(
                            {
                                "ok": False,
                                "error_code": "queue_expired",
                                "message": (
                                    f"attempt '{active_att['attempt_id']}' was not claimed before queued_until "
                                    f"({active_att['queued_until']}); marked TIMEOUT (queue_timeout)"
                                ),
                                "run_id": run_id,
                                "attempt_id": active_att["attempt_id"],
                                "wake_id": wake_id,
                                "queued_until": active_att["queued_until"],
                                "queue_timeout_s": int(run_row["queue_timeout_s"]),
                                "fix_command": (
                                    f"agentbus claim --project {proj.project_id} --run {run_id} --agent {worker_agent}"
                                ),
                            },
                            commit=True,
                        )
                    if active_att["dispatch_mode"] == "pull":
                        selected = _claim_in_place(
                            conn,
                            proj=proj,
                            run_row=run_row,
                            active_att=active_att,
                            worker_agent=worker_agent,
                            worker_session=worker_session,
                            actor=actor,
                            lease_override=lease_override,
                            now=now,
                        )
                        if selected is None:
                            raise _ClaimAbort(
                                {
                                    "ok": False,
                                    "error_code": "claim_lost",
                                    "message": f"run '{run_id}' was already claimed by another worker",
                                }
                            )
                    elif not args.force:
                        raise _ClaimAbort(
                            {
                                "ok": False,
                                "error_code": "attempt_not_claimable",
                                "message": (
                                    f"attempt '{active_att['attempt_id']}' is a queued spawn attempt owned by its wrapper; "
                                    "pass --force to supersede it"
                                ),
                                "run_id": run_id,
                                "active_attempt_id": active_att["attempt_id"],
                            }
                        )

                if selected is None:
                    if run_row["state"] == "cancelled" and not args.force:
                        raise _ClaimAbort(
                            {
                                "ok": False,
                                "error_code": "run_cancelled",
                                "message": f"run '{run_id}' is cancelled; pass --force to reopen",
                            }
                        )

                    # 2) Active running/verifying/timing_out (or queued spawn with --force): atomic preemption.
                    if active_att is not None and active_att["status"] in ACTIVE_ATTEMPT_STATES:
                        if not args.force:
                            raise _ClaimAbort(
                                {
                                    "ok": False,
                                    "error_code": "attempt_still_active",
                                    "message": (
                                        f"attempt '{active_att['attempt_id']}' is still {active_att['status']}; "
                                        "pass --force to supersede it"
                                    ),
                                    "run_id": run_id,
                                    "active_attempt_id": active_att["attempt_id"],
                                    "active_status": active_att["status"],
                                }
                            )
                        claimed_ns = active_att["claimed_at_ns"]
                        if claimed_ns is not None and int(claimed_ns) >= request_ns:
                            raise _ClaimAbort(
                                {
                                    "ok": False,
                                    "error_code": "concurrent_claim",
                                    "message": (
                                        f"attempt '{active_att['attempt_id']}' was claimed concurrently after this command began; "
                                        "inspect the run before retrying"
                                    ),
                                    "run_id": run_id,
                                    "active_attempt_id": active_att["attempt_id"],
                                }
                            )
                        target_pids: list[int] = []
                        if active_att["status"] in ("running", "verifying", "timing_out"):
                            if (
                                active_att["dispatch_mode"] == "spawn"
                                and active_att["worker_pid"]
                                and is_pid_alive(active_att["worker_pid"])
                            ):
                                target_pids.append(int(active_att["worker_pid"]))
                            if (
                                active_att["status"] == "verifying"
                                and active_att["verify_pid"]
                                and is_pid_alive(active_att["verify_pid"])
                                and int(active_att["verify_pid"]) not in target_pids
                            ):
                                target_pids.append(int(active_att["verify_pid"]))
                        cur = conn.execute(
                            """
                            UPDATE attempts
                            SET status = 'superseded', wake_enqueued = 1, finished_at = ?,
                                summary = COALESCE(summary, 'superseded by manual claim --run --force')
                            WHERE attempt_id = ? AND wake_enqueued = 0 AND status = ?
                            """,
                            (now, active_att["attempt_id"], active_att["status"]),
                        )
                        if cur.rowcount != 1:
                            raise _ClaimAbort(
                                {
                                    "ok": False,
                                    "error_code": "claim_lost",
                                    "message": f"attempt '{active_att['attempt_id']}' changed concurrently; retry claim",
                                }
                            )
                        max_no_q = conn.execute(
                            "SELECT COALESCE(MAX(attempt_no), 0) AS m FROM attempts WHERE run_id = ?", (run_id,)
                        ).fetchone()["m"]
                        next_attempt_hint = f"{run_id}-a{int(max_no_q) + 1}"
                        log_event(
                            conn,
                            kind="attempt_superseded",
                            run_id=run_id,
                            attempt_id=active_att["attempt_id"],
                            actor=actor,
                            data={
                                "previous_status": active_att["status"],
                                "previous_worker_agent": active_att["worker_agent"],
                                "previous_worker_session_id": active_att["worker_session_id"],
                                "superseded_by_attempt_id": next_attempt_hint,
                                "target_pids": target_pids,
                                "forced": True,
                            },
                            ts=now,
                        )
                        post_kills.extend(pid for pid in target_pids if pid not in post_kills)
                    elif (
                        active_att is None
                        and run_row["state"] in ACTIVE_RUN_STATES
                        and not args.force
                    ):
                        raise _ClaimAbort(
                            {
                                "ok": False,
                                "error_code": "run_not_claimable",
                                "message": (
                                    f"run '{run_id}' is {run_row['state']} but has no active attempt; "
                                    "pass --force to open a new attempt"
                                ),
                            }
                        )

                    # 3) Open a new attempt (manual resume, forced preemption, or cancelled reopen).
                    max_no = conn.execute(
                        "SELECT COALESCE(MAX(attempt_no), 0) AS m FROM attempts WHERE run_id = ?", (run_id,)
                    ).fetchone()["m"]
                    attempt_no = int(max_no) + 1
                    attempt_id = f"{run_id}-a{attempt_no}"
                    attempt_token = make_attempt_token(attempt_id)
                    lease_s = lease_override if lease_override is not None else int(run_row["lease_s"])
                    lease_until = now + lease_s
                    snap = snapshot_git(proj.root_path)
                    claimed_ns = time.time_ns()
                    conn.execute(
                        """
                        INSERT INTO attempts (
                          attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                          worker_agent, worker_session_id, start_head_sha, start_dirty_count,
                          status, started_at, lease_until, claimed_at_ns
                        ) VALUES (?, ?, ?, ?, 'pull', ?, ?, ?, ?, 'running', ?, ?, ?)
                        """,
                        (
                            attempt_id,
                            attempt_token,
                            run_id,
                            attempt_no,
                            worker_agent,
                            worker_session,
                            snap.head_sha,
                            snap.dirty_count,
                            now,
                            lease_until,
                            claimed_ns,
                        ),
                    )
                    conn.execute(
                        """
                        UPDATE runs
                        SET active_attempt_id = ?,
                            state = 'running',
                            waiting_planner = 0,
                            planner_due_at = NULL,
                            planner_notified = 0,
                            updated_at = ?
                        WHERE run_id = ?
                        """,
                        (attempt_id, now, run_id),
                    )
                    via = "claim_force" if args.force else "claim_resume"
                    if run_row["state"] == "cancelled":
                        via = "claim_force_reopen"
                        log_event(
                            conn,
                            kind="run_reopened",
                            run_id=run_id,
                            attempt_id=attempt_id,
                            actor=actor,
                            data={
                                "previous_state": "cancelled",
                                "previous_attempt_id": run_row["active_attempt_id"],
                                "new_attempt_id": attempt_id,
                            },
                            ts=now,
                        )
                    log_event(
                        conn,
                        kind="attempt_started",
                        run_id=run_id,
                        attempt_id=attempt_id,
                        actor=actor,
                        data={
                            "attempt_no": attempt_no,
                            "worker_agent": worker_agent,
                            "worker_session_id": worker_session,
                            "via": via,
                            "lease_until": lease_until,
                            "start_head_sha": snap.head_sha,
                            "start_dirty_count": snap.dirty_count,
                        },
                        ts=now,
                    )
                    selected = {
                        "run_id": run_id,
                        "attempt_id": attempt_id,
                        "attempt_token": attempt_token,
                        "attempt_no": attempt_no,
                        "lease_until": lease_until,
                        "new_created": True,
                    }

                fresh_run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
                run_meta = {
                    "caller_agent": fresh_run["caller_agent"],
                    "caller_session_id": fresh_run["caller_session_id"],
                    "prompt_path": fresh_run["prompt_path"],
                    "verify_cmd": fresh_run["verify_cmd"],
                }
            else:
                # No --run: atomically pick the oldest claimable queued pull task.
                while True:
                    cand = conn.execute(
                        """
                        SELECT r.run_id, r.active_attempt_id
                        FROM runs r
                        JOIN attempts a ON a.attempt_id = r.active_attempt_id
                        WHERE r.state = 'queued' AND a.status = 'queued'
                          AND a.dispatch_mode = 'pull' AND a.wake_enqueued = 0
                        ORDER BY r.created_at ASC, r.run_id ASC
                        LIMIT 1
                        """
                    ).fetchone()
                    if cand is None:
                        break
                    run_row = conn.execute(
                        "SELECT * FROM runs WHERE run_id = ?", (cand["run_id"],)
                    ).fetchone()
                    active_att = conn.execute(
                        "SELECT * FROM attempts WHERE attempt_id = ?", (cand["active_attempt_id"],)
                    ).fetchone()
                    if run_row is None or active_att is None:
                        break
                    if active_att["queued_until"] is not None and int(active_att["queued_until"]) <= now:
                        enq, _ = expire_queued_attempt_in_tx(
                            conn,
                            project_id=proj.project_id,
                            run_row=run_row,
                            attempt_row=active_att,
                            now=now,
                            actor="claim",
                        )
                        if not enq:
                            break
                        expired_any = True
                        expired_run_ids.append(run_row["run_id"])
                        continue
                    selected = _claim_in_place(
                        conn,
                        proj=proj,
                        run_row=run_row,
                        active_att=active_att,
                        worker_agent=worker_agent,
                        worker_session=worker_session,
                        actor=actor,
                        lease_override=lease_override,
                        now=now,
                    )
                    if selected is None:
                        raise _ClaimAbort(
                            {
                                "ok": False,
                                "error_code": "claim_lost",
                                "message": f"run '{run_row['run_id']}' was already claimed by another worker",
                            },
                            commit=expired_any,
                        )
                    run_meta = {
                        "caller_agent": run_row["caller_agent"],
                        "caller_session_id": run_row["caller_session_id"],
                        "prompt_path": run_row["prompt_path"],
                        "verify_cmd": run_row["verify_cmd"],
                    }
                    break
                if selected is None:
                    payload: dict[str, Any] = {
                        "ok": False,
                        "error_code": "no_pull_task",
                        "message": f"no queued pull tasks in project '{proj.project_id}'",
                    }
                    if expired_run_ids:
                        payload["expired_runs"] = expired_run_ids
                    raise _ClaimAbort(payload, commit=expired_any)

            conn.execute("COMMIT")
        except _ClaimAbort as exc:
            if exc.commit:
                conn.execute("COMMIT")
            elif conn.in_transaction:
                conn.execute("ROLLBACK")
            error_out = exc.payload
            error_code = exc.exit_code
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()

    if selected is not None or expired_any:
        drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))
    if expired_any:
        kickstart_reaper()

    if error_out is not None:
        _print_json(error_out, err=True)
        return error_code

    assert selected is not None
    killed_pids: list[int] = []
    for pid in post_kills:
        kill_process_group(pid)
        killed_pids.append(pid)

    run_id = selected["run_id"]
    attempt_id = selected["attempt_id"]
    attempt_token = selected["attempt_token"]
    attempt_no = int(selected["attempt_no"])
    lease_until = int(selected["lease_until"])
    prompt_path = run_meta["prompt_path"]
    verify_cmd = run_meta["verify_cmd"]
    will_wake = f"{run_meta['caller_agent']}:{run_meta['caller_session_id']}"
    done_prefix = f"agentbus done --project {proj.project_id} --token {attempt_token}"
    prompt_text = Path(prompt_path).read_text(encoding="utf-8") if Path(prompt_path).is_file() else ""

    if args.json:
        out: dict[str, Any] = {
            "ok": True,
            "project_id": proj.project_id,
            "run_id": run_id,
            "attempt_id": attempt_id,
            "attempt_no": attempt_no,
            "attempt_token": attempt_token,
            "will_wake": will_wake,
            "lease_until": lease_until,
            "lease_until_local": _fmt_ts(lease_until),
            "verify_cmd": verify_cmd,
            "prompt_path": prompt_path,
            "done_succeeded": f'{done_prefix} --status succeeded --summary "<one-line result>"',
            "done_failed": f'{done_prefix} --status failed --summary "<why it failed>"',
            "done_blocked": f'{done_prefix} --status blocked --summary "<what is needed>"',
        }
        if killed_pids:
            out["killed_pids"] = killed_pids
        _print_json(out)
    else:
        print(f"project:    {proj.project_id}")
        print(f"run_id:     {run_id}")
        print(f"attempt_id: {attempt_id} (#{attempt_no})")
        print(f"token:      {attempt_token}")
        print(f"will_wake:  {will_wake}")
        print(f"lease_until:{_fmt_ts(lease_until)}")
        if killed_pids:
            print(f"killed:     {', '.join(str(p) for p in killed_pids)}")
        if verify_cmd:
            print(f"verify_cmd: {verify_cmd}")
        print(f"prompt_file:{prompt_path}")
        print("\n--- TASK PROMPT ---")
        print(prompt_text.rstrip())
        print("\n--- COPYABLE DONE COMMANDS ---")
        print(f'{done_prefix} --status succeeded --summary "<one-line result>"')
        print(f'{done_prefix} --status failed --summary "<why it failed>"')
        print(f'{done_prefix} --status blocked --summary "<what is needed>"')
    return 0


def _cmd_done(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    token = args.token.strip()
    now = int(time.time())
    conn = connect_bus(proj.project_id)
    needs_verify = False
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            att = conn.execute(
                "SELECT * FROM attempts WHERE attempt_token = ?", (token,)
            ).fetchone()
            if att is None:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "token_not_found",
                        "message": f"attempt token not found in project '{proj.project_id}' (fail-closed)",
                    },
                    err=True,
                )
                return 1
            if args.run and args.run != att["run_id"]:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "token_run_mismatch",
                        "message": f"token belongs to run '{att['run_id']}', not '{args.run}'",
                    },
                    err=True,
                )
                return 1

            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (att["run_id"],)).fetchone()
            attempt_id = att["attempt_id"]
            run_id = att["run_id"]
            actor = _worker_actor(att["worker_agent"], att["worker_session_id"])

            # Duplicate / late receipt handling. timing_out is owned by the reaper and cannot be overwritten.
            if (
                att["status"] in TERMINAL_ATTEMPT_STATES
                or att["status"] in ("verifying", "timing_out")
                or att["wake_enqueued"]
            ):
                same_success = args.status == "succeeded" and att["status"] in ("verifying", "succeeded", "gate_failed")
                same_exact = att["status"] == args.status
                conn.execute("ROLLBACK")
                if same_exact or same_success:
                    _print_json(
                        {
                            "ok": True,
                            "duplicate": True,
                            "project_id": proj.project_id,
                            "run_id": run_id,
                            "attempt_id": attempt_id,
                            "status": att["status"],
                            "message": "attempt already recorded; no duplicate wake enqueued",
                        }
                    )
                    return 0
                _print_json(
                    {
                        "ok": False,
                        "error_code": "attempt_already_closed",
                        "message": (
                            f"attempt '{attempt_id}' is already '{att['status']}' and cannot be overwritten with '{args.status}'"
                        ),
                        "fix_command": f"agentbus claim --project {proj.project_id} --run {run_id} --agent {att['worker_agent']}",
                    },
                    err=True,
                )
                return 1
            if att["status"] != "running":
                # A queued attempt has not been claimed/started yet and must never accept a receipt.
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "attempt_not_running",
                        "message": (
                            f"attempt '{attempt_id}' is '{att['status']}', not 'running'; claim it before calling done"
                        ),
                        "fix_command": f"agentbus claim --project {proj.project_id} --run {run_id} --agent <your-agent>",
                    },
                    err=True,
                )
                return 1

            end_snap = snapshot_git(proj.root_path)
            conn.execute(
                "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
                (end_snap.head_sha, end_snap.dirty_count, attempt_id),
            )

            if args.status == "succeeded" and run_row["verify_cmd"]:
                due_at = now + int(run_row["verify_timeout_s"])
                cur = conn.execute(
                    """
                    UPDATE attempts
                    SET status = 'verifying',
                        verify_started = 0,
                        verify_due_at = ?,
                        summary = COALESCE(?, summary),
                        commit_sha = COALESCE(?, commit_sha),
                        evidence_path = COALESCE(?, evidence_path)
                    WHERE attempt_id = ? AND wake_enqueued = 0 AND status = 'running'
                    """,
                    (due_at, args.summary, args.commit, args.evidence, attempt_id),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    _print_json(
                        {
                            "ok": False,
                            "error_code": "attempt_already_closed",
                            "message": f"attempt '{attempt_id}' changed concurrently; retry is not allowed",
                        },
                        err=True,
                    )
                    return 1
                conn.execute(
                    "UPDATE runs SET state = 'verifying', updated_at = ? WHERE run_id = ?",
                    (now, run_id),
                )
                log_event(
                    conn,
                    kind="verification_requested",
                    run_id=run_id,
                    attempt_id=attempt_id,
                    actor=actor,
                    data={
                        "worker_status": "succeeded",
                        "summary": args.summary,
                        "commit_sha": args.commit,
                        "evidence_path": args.evidence,
                        "verify_cmd": run_row["verify_cmd"],
                        "verify_timeout_s": int(run_row["verify_timeout_s"]),
                        "verify_due_at": due_at,
                        "end_head_sha": end_snap.head_sha,
                        "end_dirty_count": end_snap.dirty_count,
                    },
                    ts=now,
                )
                conn.execute("COMMIT")
                needs_verify = True
                final_status = "verifying"
                wake_id = None
            else:
                fclass = {"succeeded": None, "failed": "task_failed", "blocked": "blocked"}[args.status]
                _, wake_id = enqueue_wake_in_tx(
                    conn,
                    project_id=proj.project_id,
                    run_id=run_id,
                    attempt_id=attempt_id,
                    status=args.status,
                    failure_class=fclass,
                    retryable=False,
                    summary=args.summary or f"worker reported {args.status}",
                    commit_sha=args.commit,
                    evidence_path=args.evidence,
                    actor=actor,
                    cause="worker_done",
                    now=now,
                )
                conn.execute("COMMIT")
                final_status = args.status
                if args.status == "blocked":
                    notify(
                        f"agentbus [{proj.project_id}] BLOCKED",
                        f"{run_id}: {(args.summary or 'needs planner input')[:120]}",
                    )
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()

    reaper_kicked = kickstart_reaper()
    drain_stats = drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))

    resp: dict[str, Any] = {
        "ok": True,
        "project_id": proj.project_id,
        "run_id": run_id,
        "attempt_id": attempt_id,
        "status": final_status,
        "wake_id": wake_id,
        "reaper_kickstarted": reaper_kicked,
        "outbox_flushed": drain_stats,
    }
    if needs_verify and not reaper_kicked:
        resp["warning"] = (
            "async verify queued, but com.agentbus.reap is not loaded; "
            "run `agentbus init --install-reaper` (or run `agentbus _reap`)"
        )
    _print_json(resp)
    return 0


def _cmd_cancel(args: argparse.Namespace) -> int:
    """
    Cancel has exactly three semantics:
      1. queued attempt -> cancelled immediately, never claimable, no planner wake;
      2. running/verifying attempt -> token invalidated first, local worker/verify
         process groups terminated, late `done` rejected, no planner wake;
      3. terminal run -> already cancelled is idempotent; any other terminal
         state is refused (history is never rewritten).
    """
    proj = resolve_project(Path.cwd(), args.project)
    now = int(time.time())
    conn = connect_bus(proj.project_id)
    result_out: dict[str, Any] | None = None
    error_out: dict[str, Any] | None = None
    error_code = 0
    kill_pids: list[int] = []
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run,)).fetchone()
            if run_row is None:
                raise _CancelExit(
                    {
                        "ok": False,
                        "error_code": "run_not_found",
                        "message": f"run '{args.run}' not found in project '{proj.project_id}'",
                    }
                )
            run_id = run_row["run_id"]
            att = (
                conn.execute(
                    "SELECT * FROM attempts WHERE attempt_id = ?", (run_row["active_attempt_id"],)
                ).fetchone()
                if run_row["active_attempt_id"]
                else None
            )

            if run_row["state"] in TERMINAL_RUN_STATES and run_row["state"] != "cancelled":
                raise _CancelExit(
                    {
                        "ok": False,
                        "error_code": "run_not_cancellable",
                        "message": (
                            f"run '{run_id}' is already terminal ({run_row['state']}); refusing to rewrite history"
                        ),
                        "run_id": run_id,
                        "state": run_row["state"],
                        "attempt_id": att["attempt_id"] if att else None,
                        "attempt_status": att["status"] if att else None,
                        "fix_command": f"agentbus claim --project {proj.project_id} --run {run_id} --agent <your-agent>",
                    }
                )

            def _planned_pids(attempt_row) -> list[int]:
                pids: list[int] = []
                if attempt_row is None or attempt_row["status"] == "queued":
                    return pids
                if attempt_row["worker_pid"] and is_pid_alive(attempt_row["worker_pid"]):
                    pids.append(int(attempt_row["worker_pid"]))
                if (
                    attempt_row["status"] == "verifying"
                    and attempt_row["verify_pid"]
                    and is_pid_alive(attempt_row["verify_pid"])
                    and int(attempt_row["verify_pid"]) not in pids
                ):
                    pids.append(int(attempt_row["verify_pid"]))
                return pids

            def _mark_attempt_cancelled(attempt_row, outcome: str) -> list[int]:
                pids = _planned_pids(attempt_row)
                old_status = attempt_row["status"]
                default_summary = "cancelled by user while queued" if outcome == "cancelled_queued" else "cancelled by user"
                cur = conn.execute(
                    """
                    UPDATE attempts
                    SET status = 'cancelled', wake_enqueued = 1, finished_at = ?,
                        summary = COALESCE(?, summary, ?)
                    WHERE attempt_id = ? AND wake_enqueued = 0 AND status = ?
                    """,
                    (now, args.reason, default_summary, attempt_row["attempt_id"], old_status),
                )
                if cur.rowcount != 1:
                    raise _CancelExit(
                        {
                            "ok": False,
                            "error_code": "cancel_lost",
                            "message": f"attempt '{attempt_row['attempt_id']}' changed concurrently; retry cancel",
                        }
                    )
                log_event(
                    conn,
                    kind="run_cancelled",
                    run_id=run_id,
                    attempt_id=attempt_row["attempt_id"],
                    actor="user",
                    data={
                        "outcome": outcome,
                        "previous_state": run_row["state"],
                        "previous_attempt_status": old_status,
                        "attempt_no": attempt_row["attempt_no"],
                        "reason": args.reason,
                        "target_pids": pids,
                    },
                    ts=now,
                )
                return pids

            if run_row["state"] == "cancelled":
                if att is not None and att["status"] in ACTIVE_ATTEMPT_STATES:
                    # Defensive cleanup: cancelled run should never keep an active attempt.
                    kill_pids = _mark_attempt_cancelled(att, "cancelled_active")
                    conn.execute(
                        """
                        UPDATE runs
                        SET state = 'cancelled', waiting_planner = 0, planner_due_at = NULL,
                            planner_notified = 0, updated_at = ?
                        WHERE run_id = ?
                        """,
                        (now, run_id),
                    )
                    conn.execute("COMMIT")
                    result_out = {
                        "ok": True,
                        "project_id": proj.project_id,
                        "run_id": run_id,
                        "state": "cancelled",
                        "outcome": "cancelled_active",
                        "already_cancelled": False,
                        "killed_pids": kill_pids,
                    }
                else:
                    conn.execute("ROLLBACK")
                    result_out = {
                        "ok": True,
                        "project_id": proj.project_id,
                        "run_id": run_id,
                        "state": "cancelled",
                        "outcome": "already_cancelled",
                        "already_cancelled": True,
                        "killed_pids": [],
                    }
            elif att is None:
                conn.execute(
                    """
                    UPDATE runs
                    SET state = 'cancelled', waiting_planner = 0, planner_due_at = NULL,
                        planner_notified = 0, updated_at = ?
                    WHERE run_id = ?
                    """,
                    (now, run_id),
                )
                log_event(
                    conn,
                    kind="run_cancelled",
                    run_id=run_id,
                    attempt_id=None,
                    actor="user",
                    data={
                        "outcome": "cancelled_active",
                        "previous_state": run_row["state"],
                        "previous_attempt_status": None,
                        "reason": args.reason,
                        "target_pids": [],
                        "note": "run had no active attempt",
                    },
                    ts=now,
                )
                conn.execute("COMMIT")
                result_out = {
                    "ok": True,
                    "project_id": proj.project_id,
                    "run_id": run_id,
                    "state": "cancelled",
                    "outcome": "cancelled_active",
                    "already_cancelled": False,
                    "killed_pids": [],
                }
            elif att["status"] == "cancelled":
                conn.execute(
                    """
                    UPDATE runs
                    SET state = 'cancelled', waiting_planner = 0, planner_due_at = NULL,
                        planner_notified = 0, updated_at = ?
                    WHERE run_id = ?
                    """,
                    (now, run_id),
                )
                conn.execute("COMMIT")
                result_out = {
                    "ok": True,
                    "project_id": proj.project_id,
                    "run_id": run_id,
                    "state": "cancelled",
                    "outcome": "already_cancelled",
                    "already_cancelled": True,
                    "killed_pids": [],
                }
            elif att["status"] in ACTIVE_ATTEMPT_STATES:
                outcome = "cancelled_queued" if att["status"] == "queued" else "cancelled_active"
                kill_pids = _mark_attempt_cancelled(att, outcome)
                conn.execute(
                    """
                    UPDATE runs
                    SET state = 'cancelled', waiting_planner = 0, planner_due_at = NULL,
                        planner_notified = 0, updated_at = ?
                    WHERE run_id = ?
                    """,
                    (now, run_id),
                )
                conn.execute("COMMIT")
                result_out = {
                    "ok": True,
                    "project_id": proj.project_id,
                    "run_id": run_id,
                    "state": "cancelled",
                    "outcome": outcome,
                    "already_cancelled": False,
                    "killed_pids": kill_pids,
                }
            else:
                raise _CancelExit(
                    {
                        "ok": False,
                        "error_code": "run_not_cancellable",
                        "message": (
                            f"run '{run_id}' has terminal attempt status '{att['status']}' "
                            f"(run state '{run_row['state']}'); refusing to rewrite history"
                        ),
                        "run_id": run_id,
                        "state": run_row["state"],
                        "attempt_id": att["attempt_id"],
                        "attempt_status": att["status"],
                    }
                )
        except _CancelExit as exc:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            error_out = exc.payload
            error_code = exc.exit_code
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()

    if error_out is not None:
        _print_json(error_out, err=True)
        return error_code

    assert result_out is not None
    for pid in kill_pids:
        kill_process_group(pid)
    result_out["killed_pids"] = kill_pids
    _print_json(result_out)
    return 0


def _collect_project_rows(project_id: str, codex_bin_cfg: str | None, now: int) -> list[dict[str, Any]]:
    drain_outbox_for_project(project_id, codex_bin_cfg, now=now)
    conn = connect_bus(project_id)
    try:
        runs = conn.execute("SELECT * FROM runs ORDER BY created_at DESC, run_id DESC LIMIT 50").fetchall()
        items: list[dict[str, Any]] = []
        for r in runs:
            att = (
                conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (r["active_attempt_id"],)).fetchone()
                if r["active_attempt_id"]
                else None
            )
            derived = derive_run_status(conn, r, now=now)
            items.append(
                {
                    "project_id": project_id,
                    "run_id": r["run_id"],
                    "attempt_id": att["attempt_id"] if att else "-",
                    "target": r["target_agent"],
                    "profile": r["target_profile"] or "-",
                    "state": r["state"],
                    "retries": f"{r['auto_retries_used']}/{r['max_auto_retries']}",
                    "flags": derived["flags"],
                    "lease_until": att["lease_until"] if att else None,
                    "summary": (att["summary"] if att and att["summary"] else ""),
                    "queue_expired": derived["queue_expired"],
                    "waiting_planner": derived["waiting_planner"],
                    "stalled": derived["stalled"],
                }
            )
        return items
    finally:
        conn.close()


def _cmd_ls(args: argparse.Namespace) -> int:
    now = int(time.time())
    if args.all:
        projects = list_projects()
    else:
        projects = [resolve_project(Path.cwd(), args.project)]

    rows: list[dict[str, Any]] = []
    for p in projects:
        rows.extend(_collect_project_rows(p.project_id, p.config.get("codex_bin"), now))

    reaper_loaded = is_reaper_loaded()
    if args.json:
        _print_json({"ok": True, "reaper_loaded": reaper_loaded, "runs": rows})
        return 0

    if not rows:
        print("(no runs)")
    else:
        print(f"{'PROJECT':<14} {'RUN':<18} {'ATTEMPT':<21} {'TO':<6} {'STATE':<12} {'FLAGS':<30} SUMMARY")
        for item in rows:
            flags = ",".join(item["flags"]) if item["flags"] else "-"
            summary = item["summary"].replace("\n", " ")[:60]
            print(
                f"{item['project_id']:<14} {item['run_id']:<18} {item['attempt_id']:<21} "
                f"{item['target']:<6} {item['state']:<12} {flags:<30} {summary}"
            )
    if not reaper_loaded and sys.platform == "darwin":
        print(
            "\nwarning: com.agentbus.reap is not loaded (timeouts/async verify need `agentbus init --install-reaper`)",
            file=sys.stderr,
        )
    return 0


def _json_data(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        obj = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {"raw": raw}
    return obj if isinstance(obj, dict) else {"value": obj}


def _build_why_diagnosis(
    *,
    project_id: str,
    run: dict[str, Any],
    derived: dict[str, Any],
    active_attempt: dict[str, Any] | None,
    outbox: list[dict[str, Any]],
    events: list[dict[str, Any]],
) -> dict[str, Any]:
    """Turn durable state + events into an explicit reason and copyable next steps."""
    reasons: list[str] = []
    actions: list[str] = []
    run_id = run["run_id"]
    state = run["state"]
    caller = f"{run['caller_agent']}:{run['caller_session_id']}"

    if derived["queue_expired"] and active_attempt is not None:
        reasons.append(
            f"queued attempt {active_attempt['attempt_id']} passed queued_until={_fmt_ts(active_attempt['queued_until'])} "
            f"(queue_timeout_s={run['queue_timeout_s']}); nobody claimed it, and reaper/claim will mark TIMEOUT (queue_timeout)"
        )
        actions.append(
            f"claim now to record the timeout and wake {caller}: "
            f"agentbus claim --project {project_id} --run {run_id} --agent <worker>"
        )
        actions.append(f"or abandon: agentbus cancel --project {project_id} --run {run_id}")

    if derived["waiting_planner"] and active_attempt is not None:
        if derived["stalled"]:
            alerts = [
                ev
                for ev in events
                if ev["kind"] == "stalled_alert" and ev["attempt_id"] == active_attempt["attempt_id"]
            ]
            alert_note = (
                f"; STALLED alert recorded at {alerts[-1]['time']}"
                if alerts
                else "; STALLED alert not yet recorded (reaper will record it)"
            )
            reasons.append(
                f"terminal wake {derived['wake_id']} for {active_attempt['attempt_id']} was delivered at "
                f"{_fmt_ts(derived['wake_delivered_at'])} but planner {caller} has not dispatched since; "
                f"planner_grace_s={run['planner_grace_s']} elapsed (due {_fmt_ts(derived['planner_due_at'])}){alert_note}"
            )
        else:
            reasons.append(
                f"terminal wake {derived['wake_id']} for {active_attempt['attempt_id']} was delivered at "
                f"{_fmt_ts(derived['wake_delivered_at'])}; waiting for planner {caller} to act within "
                f"{run['planner_grace_s']}s (due {_fmt_ts(derived['planner_due_at'])})"
            )
        actions.append(
            f"act as planner {caller}: agentbus dispatch --project {project_id} --retry-of {run_id} --prompt-file <fix.md>"
        )
        actions.append(f"or resume this run: agentbus claim --project {project_id} --run {run_id} --agent <worker>")
        actions.append(f"or abandon: agentbus cancel --project {project_id} --run {run_id}")

    if derived["dead_outbox"] > 0:
        dead = [ob for ob in outbox if ob["status"] == "dead"]
        last = dead[-1] if dead else None
        if last is not None:
            reasons.append(
                f"wake delivery is DEAD after {last['attempts']}/{last['max_attempts']} attempts to "
                f"{last['target_agent']}:{last['target_session_id']}: {last['last_error'] or 'unknown error'}"
            )
        actions.append(
            f"fix the wake channel (codex queue --resume), then act on {run_id} manually: "
            f"agentbus claim --project {project_id} --run {run_id} --agent <worker>"
        )
    elif derived["pending_outbox"] > 0:
        pending = [ob for ob in outbox if ob["status"] in ("pending", "sending")]
        last = pending[-1] if pending else None
        if last is not None:
            reasons.append(
                f"wake {last['wake_id']} is {last['status']} ({last['attempts']}/{last['max_attempts']} attempts, "
                f"next_retry_at={_fmt_ts(last['next_retry_at'])}, last_error={last['last_error'] or 'none'})"
            )

    if run.get("last_wake_warning"):
        reasons.append(
            f"last wake was accepted by codex but resume warned: {str(run['last_wake_warning'])[:180]}"
        )

    if active_attempt is not None:
        st = active_attempt["status"]
        aid = active_attempt["attempt_id"]
        worker = _worker_actor(active_attempt["worker_agent"], active_attempt["worker_session_id"])
        if st == "running":
            reasons.append(
                f"attempt {aid} is running (worker={worker}, lease_until={_fmt_ts(active_attempt['lease_until'])}); "
                "if the worker never calls done the reaper marks TIMEOUT after the lease"
            )
            actions.append(
                f"wait for completion/lease expiry, or supersede: "
                f"agentbus claim --project {project_id} --run {run_id} --agent <worker> --force"
            )
            actions.append(f"or cancel: agentbus cancel --project {project_id} --run {run_id}")
        elif st == "verifying":
            reasons.append(
                f"attempt {aid} reported success and async verify is in progress "
                f"(verify due {_fmt_ts(active_attempt['verify_due_at'])})"
            )
            actions.append("wait for verify to finish; reaper will wake the planner on pass, fail, or timeout")
        elif st == "timing_out":
            reasons.append(f"attempt {aid} lease expired and the reaper is finalizing it (timeout/auto-retry path)")
            actions.append("wait for the next reaper sweep (or run `agentbus _reap`)")
        elif st == "queued" and not derived["queue_expired"]:
            reasons.append(
                f"attempt {aid} is queued ({active_attempt['dispatch_mode']}) and must be claimed/started "
                f"before {_fmt_ts(active_attempt['queued_until'])}"
            )
            actions.append(f"claim now: agentbus claim --project {project_id} --run {run_id} --agent <worker>")
            actions.append(f"or cancel: agentbus cancel --project {project_id} --run {run_id}")
        if st in TERMINAL_ATTEMPT_STATES and (active_attempt["failure_class"] or active_attempt["summary"]):
            reasons.append(
                f"attempt {aid} finished status={st} failure_class={active_attempt['failure_class'] or 'none'} "
                f"retryable={str(bool(active_attempt['retryable'])).lower()}: {active_attempt['summary'] or '-'}"
            )

    if state == "cancelled":
        cancels = [ev for ev in events if ev["kind"] == "run_cancelled"]
        if cancels:
            cdata = cancels[-1]["data"]
            reasons.append(
                f"run was cancelled (outcome={cdata.get('outcome')}, reason={cdata.get('reason') or 'none'}); "
                "tokens are invalidated, late done is rejected, and terminal history is immutable"
            )
        actions.append(
            f"reopen manually if needed: agentbus claim --project {project_id} --run {run_id} --agent <worker> --force"
        )
    elif state in TERMINAL_RUN_STATES and not derived["waiting_planner"]:
        if state == "succeeded":
            actions.append("review commit/evidence and close out; no action is pending")
        else:
            actions.append(
                f"retry with a fix: agentbus dispatch --project {project_id} --retry-of {run_id} --prompt-file <fix.md>"
            )
            actions.append(f"or resume this run manually: agentbus claim --project {project_id} --run {run_id} --agent <worker>")
            actions.append(f"or abandon: agentbus cancel --project {project_id} --run {run_id}")

    deduped_actions: list[str] = []
    for act in actions:
        if act not in deduped_actions:
            deduped_actions.append(act)
    if not reasons:
        reasons.append(f"no failure or stall detected (state={state}, attempt_status={active_attempt['status'] if active_attempt else 'none'})")
    if not deduped_actions:
        deduped_actions.append("none")
    return {"reasons": reasons, "next_actions": deduped_actions}


def _cmd_why(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    now = int(time.time())
    conn = connect_bus(proj.project_id)
    try:
        run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run_id,)).fetchone()
        if run_row is None:
            _print_json(
                {
                    "ok": False,
                    "error_code": "run_not_found",
                    "message": f"run '{args.run_id}' not found in project '{proj.project_id}' (fail-closed)",
                },
                err=True,
            )
            return 1
        run = dict(run_row)
        attempts = [
            dict(a)
            for a in conn.execute(
                "SELECT * FROM attempts WHERE run_id = ? ORDER BY attempt_no ASC", (args.run_id,)
            ).fetchall()
        ]
        active_attempt = next((a for a in attempts if a["attempt_id"] == run["active_attempt_id"]), None)
        derived = derive_run_status(conn, run_row, now=now)
        events = [
            {
                "id": ev["id"],
                "ts": ev["ts"],
                "time": _fmt_ts(ev["ts"]),
                "actor": ev["actor"],
                "kind": ev["kind"],
                "attempt_id": ev["attempt_id"],
                "data": _json_data(ev["data_json"]),
            }
            for ev in conn.execute(
                "SELECT * FROM events WHERE run_id = ? ORDER BY id ASC", (args.run_id,)
            ).fetchall()
        ]
        outbox = [
            {
                "wake_id": ob["wake_id"],
                "event_type": ob["event_type"],
                "attempt_id": ob["attempt_id"],
                "status": ob["status"],
                "attempts": ob["attempts"],
                "max_attempts": ob["max_attempts"],
                "next_retry_at": ob["next_retry_at"],
                "sending_started_at": ob["sending_started_at"],
                "sent_at": ob["sent_at"],
                "last_error": ob["last_error"],
                "target_agent": ob["target_agent"],
                "target_session_id": ob["target_session_id"],
                "created_at": ob["created_at"],
            }
            for ob in conn.execute(
                "SELECT * FROM outbox WHERE run_id = ? ORDER BY id ASC", (args.run_id,)
            ).fetchall()
        ]
        diagnosis = _build_why_diagnosis(
            project_id=proj.project_id,
            run=run,
            derived=derived,
            active_attempt=active_attempt,
            outbox=outbox,
            events=events,
        )
        if args.json:
            _print_json(
                {
                    "ok": True,
                    "project_id": proj.project_id,
                    "generated_at": now,
                    "run": run,
                    "active_attempt": active_attempt,
                    "attempts": attempts,
                    "derived": derived,
                    "diagnosis": diagnosis,
                    "outbox": outbox,
                    "timeline": events,
                }
            )
            return 0

        caller = f"{run['caller_agent']}:{run['caller_session_id']}"
        print(f"RUN {run['run_id']}  state={run['state']}  target={run['target_agent']}  caller={caller}")
        if active_attempt is not None:
            print(
                f"attempt {active_attempt['attempt_id']} (#{active_attempt['attempt_no']}) "
                f"status={active_attempt['status']}  mode={active_attempt['dispatch_mode']}  "
                f"worker={_worker_actor(active_attempt['worker_agent'], active_attempt['worker_session_id'])}"
            )
            print(
                f"queued_until={_fmt_ts(active_attempt['queued_until'])}  "
                f"lease_until={_fmt_ts(active_attempt['lease_until'])}  "
                f"finished_at={_fmt_ts(active_attempt['finished_at'])}"
            )
            if active_attempt["failure_class"] or active_attempt["summary"]:
                print(
                    f"failure_class={active_attempt['failure_class'] or '-'}  "
                    f"retryable={str(bool(active_attempt['retryable'])).lower()}"
                )
                print(f"summary: {active_attempt['summary'] or '-'}")
        else:
            print(f"attempt: none  mode=-  worker=-")
        print(f"flags: {', '.join(derived['flags']) if derived['flags'] else '-'}")
        if derived["waiting_planner"]:
            print(
                f"planner_wait: wake={derived['wake_id']} delivered={_fmt_ts(derived['wake_delivered_at'])} "
                f"due={_fmt_ts(derived['planner_due_at'])} stalled={str(derived['stalled']).lower()} "
                f"alerted={str(derived['stalled_alerted']).lower()}"
            )
        if derived["queue_expired"]:
            print("queue_deadline: EXPIRED (reaper will record TIMEOUT / queue_timeout)")
        print(
            f"config: lease_s={run['lease_s']} queue_timeout_s={run['queue_timeout_s']} "
            f"verify_timeout_s={run['verify_timeout_s']} planner_grace_s={run['planner_grace_s']} "
            f"auto_retries={run['auto_retries_used']}/{run['max_auto_retries']}"
        )
        if run["parent_run_id"]:
            print(f"parent_run_id: {run['parent_run_id']}")
        print("")
        print(f"TIMELINE ({len(events)} events)")
        if not events:
            print("  (no events)")
        for ev in events:
            data_text = json.dumps(ev["data"], ensure_ascii=False, sort_keys=True) if ev["data"] else ""
            if len(data_text) > 220:
                data_text = data_text[:217] + "..."
            att_text = f" [{ev['attempt_id']}]" if ev["attempt_id"] else ""
            line = f"  #{ev['id']:<4} {ev['time']}  {ev['actor']:<22} {ev['kind']}{att_text}"
            if data_text and data_text != "{}":
                line += f"  {data_text}"
            print(line)
        print("")
        print("OUTBOX")
        if not outbox:
            print("  (no wake rows)")
        for ob in outbox:
            print(
                f"  {ob['wake_id']}  {ob['event_type']}  status={ob['status']}  "
                f"attempts={ob['attempts']}/{ob['max_attempts']}  "
                f"sent_at={_fmt_ts(ob['sent_at'])}  next_retry_at={_fmt_ts(ob['next_retry_at'])}  "
                f"target={ob['target_agent']}:{ob['target_session_id']}"
            )
            if ob["last_error"]:
                print(f"    last_error: {ob['last_error']}")
        print("")
        print("DIAGNOSIS")
        for line in diagnosis["reasons"]:
            print(f"  - {line}")
        print("NEXT")
        for line in diagnosis["next_actions"]:
            print(f"  - {line}")
        return 0
    finally:
        conn.close()


def _cmd_internal_reap(args: argparse.Namespace) -> int:
    res = reap_all_projects(spawn_workers=not args.no_spawn)
    if args.json:
        _print_json({"ok": True, "results": res})
    return 0


def _cmd_internal_verify(args: argparse.Namespace) -> int:
    return run_verify_worker(args.project, args.attempt)


def _cmd_internal_spawn_dsh(args: argparse.Namespace) -> int:
    return run_dsh_wrapper(args.project, args.attempt)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agentbus",
        description="Minimal, project-isolated, zero-polling task bus for local coding agents on macOS.",
    )
    parser.add_argument("--version", action="version", version=f"agentbus {__version__}")
    sub = parser.add_subparsers(
        dest="command",
        required=True,
        metavar="{init,dispatch,claim,done,ls,cancel,why}",
    )

    p_init = sub.add_parser("init", help="Register current git repo as an isolated project.")
    p_init.add_argument("alias", nargs="?", help="Optional project slug alias.")
    p_init.add_argument("--dsh-profile", help="Pin DSH headless profile (default: headless).")
    p_init.add_argument("--dsh-approval-policy", choices=("ask", "never"), help="Default DSH approval policy.")
    p_init.add_argument("--lease", help="Default attempt lease duration (e.g. 30m, 1800).")
    p_init.add_argument("--queue-timeout", help="Default QUEUED deadline (e.g. 1h, 3600).")
    p_init.add_argument("--verify-timeout", help="Default verify timeout duration (e.g. 10m).")
    p_init.add_argument("--planner-grace", help="WAITING_PLANNER alert grace duration (e.g. 10m).")
    p_init.add_argument("--max-retries", type=int, help="Max auto-retries for clean spawn timeout (default: 1).")
    p_init.add_argument("--codex-bin", help="Pinned codex binary supporting `queue --resume`.")
    p_init.add_argument("--dsh-bin", help="Pinned dsh CLI binary.")
    p_init.add_argument("--install-reaper", action="store_true", help="Install the single global launchd reaper plist.")
    p_init.set_defaults(func=_cmd_init)

    p_disp = sub.add_parser("dispatch", help="Preflight and dispatch a task to pull or dsh.")
    p_disp.add_argument("--to", required=True, help="Target agent: pull or dsh.")
    p_disp.add_argument("--prompt-file", required=True, help="Path to markdown/text task prompt.")
    p_disp.add_argument("--from", dest="caller", help="Caller session, e.g. codex:<thread-uuid>.")
    p_disp.add_argument("--model", help="Rejected for dsh (headless CLI has no --model flag).")
    p_disp.add_argument("--profile", help="DSH profile (must match pinned profile).")
    p_disp.add_argument("--session-id", help="Optional DSH persisted session ID to adopt.")
    p_disp.add_argument("--permission-mode", help="DSH permission preset (default: workspace-write).")
    p_disp.add_argument("--approval-policy", choices=("ask", "never"), help="DSH approval policy.")
    p_disp.add_argument("--lease", help="Override lease duration (e.g. 30m).")
    p_disp.add_argument("--queue-timeout", help="Override QUEUED deadline (e.g. 10m, 600).")
    p_disp.add_argument("--verify", help="Optional shell command run asynchronously after done --status succeeded.")
    p_disp.add_argument("--verify-timeout", help="Override verify timeout duration (e.g. 10m).")
    p_disp.add_argument("--max-retries", type=int, help="Override max auto-retries.")
    p_disp.add_argument("--retry-of", help="Link this run to a prior run ID.")
    p_disp.add_argument("--project", help="Explicit project ID override.")
    p_disp.set_defaults(func=_cmd_dispatch)

    p_claim = sub.add_parser("claim", help="Claim a queued pull task or manually resume an existing run.")
    p_claim.add_argument("--run", help="Existing run ID to resume (creates a new attempt, keeps caller callback).")
    p_claim.add_argument("--agent", help="Worker agent label (e.g. dsh, opencode).")
    p_claim.add_argument("--session", help="Optional worker session ID.")
    p_claim.add_argument("--lease", help="Override lease duration.")
    p_claim.add_argument("--force", action="store_true", help="Atomically supersede an active attempt or reopen a cancelled run.")
    p_claim.add_argument("--json", action="store_true", help="Output JSON instead of text.")
    p_claim.add_argument("--project", help="Explicit project ID override.")
    p_claim.set_defaults(func=_cmd_claim)

    p_done = sub.add_parser("done", help="Record attempt outcome using the unique attempt token.")
    p_done.add_argument("--token", required=True, help="Exact attempt token printed by claim or injected into prompt.")
    p_done.add_argument("--run", help="Optional run ID cross-check.")
    p_done.add_argument("--status", required=True, choices=("succeeded", "failed", "blocked"))
    p_done.add_argument("--summary", help="One-line outcome summary.")
    p_done.add_argument("--commit", help="Git commit SHA if applicable.")
    p_done.add_argument("--evidence", help="Path to evidence/log file.")
    p_done.add_argument("--project", help="Explicit project ID override.")
    p_done.set_defaults(func=_cmd_done)

    p_ls = sub.add_parser("ls", help="List runs in the current project (or --all projects).")
    p_ls.add_argument("--all", action="store_true", help="Show runs across all registered projects.")
    p_ls.add_argument("--json", action="store_true", help="Output JSON.")
    p_ls.add_argument("--project", help="Explicit project ID override.")
    p_ls.set_defaults(func=_cmd_ls)

    p_cancel = sub.add_parser("cancel", help="Cancel a queued/active run (terminal runs are immutable).")
    p_cancel.add_argument("--run", required=True, help="Run ID to cancel.")
    p_cancel.add_argument("--reason", help="Optional cancellation reason.")
    p_cancel.add_argument("--project", help="Explicit project ID override.")
    p_cancel.set_defaults(func=_cmd_cancel)

    p_why = sub.add_parser("why", help="Show the complete causal timeline for a run.")
    p_why.add_argument("run_id", help="Run ID to explain.")
    p_why.add_argument("--json", action="store_true", help="Output JSON.")
    p_why.add_argument("--project", help="Explicit project ID override.")
    p_why.set_defaults(func=_cmd_why)

    # Hidden internal subcommands used by launchd reaper and detached wrappers.
    p_reap = sub.add_parser("_reap")
    p_reap.add_argument("--no-spawn", action="store_true")
    p_reap.add_argument("--json", action="store_true")
    p_reap.set_defaults(func=_cmd_internal_reap)

    p_verify = sub.add_parser("_verify")
    p_verify.add_argument("--project", required=True)
    p_verify.add_argument("--attempt", required=True)
    p_verify.set_defaults(func=_cmd_internal_verify)

    p_spawn = sub.add_parser("_spawn_dsh")
    p_spawn.add_argument("--project", required=True)
    p_spawn.add_argument("--attempt", required=True)
    p_spawn.set_defaults(func=_cmd_internal_spawn_dsh)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except PreflightError as exc:
        _print_json(exc.to_dict(), err=True)
        return 2
    except (ProjectError, ValueError) as exc:
        _print_json({"ok": False, "error_code": "error", "message": str(exc)}, err=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
