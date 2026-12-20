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
from .gitinfo import snapshot_git
from .notify import notify
from .preflight import PreflightError, run_dispatch_preflight
from .reaper import install_reaper_plist, is_reaper_loaded, kickstart_reaper, reap_all_projects
from .registry import ProjectError, list_projects, register_project, resolve_project
from .store import (
    ACTIVE_ATTEMPT_STATES,
    TERMINAL_ATTEMPT_STATES,
    connect_bus,
    enqueue_wake_in_tx,
    make_attempt_token,
    next_run_id,
)
from .verify import is_pid_alive, kill_process_group, run_verify_worker
from .wake import drain_outbox_for_project


def _print_json(data: dict[str, Any], *, err: bool = False) -> None:
    stream = sys.stderr if err else sys.stdout
    stream.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def _fmt_ts(ts: int | None) -> str:
    if not ts:
        return "-"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def _clear_planner_waiting(conn, caller_agent: str, caller_session_id: str, now: int) -> None:
    conn.execute(
        """
        UPDATE runs
        SET waiting_planner = 0, planner_due_at = NULL, updated_at = ?
        WHERE caller_agent = ? AND caller_session_id = ? AND waiting_planner = 1
        """,
        (now, caller_agent, caller_session_id),
    )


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
        verify_cmd=args.verify,
        verify_timeout_raw=args.verify_timeout,
        max_retries_override=args.max_retries,
        check_live_codex=True,
    )

    now = int(time.time())
    conn = connect_bus(proj.project_id)
    try:
        if args.retry_of:
            parent = conn.execute("SELECT run_id FROM runs WHERE run_id = ?", (args.retry_of,)).fetchone()
            if parent is None:
                raise PreflightError(
                    "parent_run_not_found",
                    f"--retry-of run '{args.retry_of}' does not exist in project '{proj.project_id}'",
                )

        conn.execute("BEGIN IMMEDIATE")
        run_id = next_run_id(conn, proj.project_id)
        attempt_id = f"{run_id}-a1"
        attempt_token = make_attempt_token(attempt_id)
        stored_prompt = project_prompts_dir(proj.project_id) / f"{run_id}.md"
        write_private_file(stored_prompt, plan.prompt_text)

        mode = "spawn" if plan.target_agent == "dsh" else "pull"
        conn.execute(
            """
            INSERT INTO runs (
              run_id, project_id, caller_agent, caller_session_id, caller_cwd,
              target_agent, target_profile, target_model, dsh_session_id,
              permission_mode, approval_policy, prompt_path,
              verify_cmd, verify_timeout_s, lease_s, planner_grace_s,
              max_auto_retries, auto_retries_used, state, active_attempt_id,
              parent_run_id, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'queued', ?, ?, ?, ?)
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
              worker_agent, status, lease_until
            ) VALUES (?, ?, ?, 1, ?, ?, 'queued', NULL)
            """,
            (attempt_id, attempt_token, run_id, mode, plan.target_agent),
        )
        _clear_planner_waiting(conn, plan.caller_agent, plan.caller_session_id, now)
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


def _cmd_claim(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    now = int(time.time())
    worker_agent = (args.agent or "pull").strip().lower()
    worker_session = args.session.strip() if args.session else None

    conn = connect_bus(proj.project_id)
    try:
        conn.execute("BEGIN IMMEDIATE")
        if args.run:
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run,)).fetchone()
            if run_row is None:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "run_not_found",
                        "message": f"run '{args.run}' not found in project '{proj.project_id}'",
                    },
                    err=True,
                )
                return 1
        else:
            run_row = conn.execute(
                """
                SELECT r.* FROM runs r
                JOIN attempts a ON a.attempt_id = r.active_attempt_id
                WHERE r.state = 'queued' AND a.dispatch_mode = 'pull'
                ORDER BY r.created_at ASC
                LIMIT 1
                """
            ).fetchone()
            if run_row is None:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "no_pull_task",
                        "message": f"no queued pull tasks in project '{proj.project_id}'",
                    },
                    err=True,
                )
                return 1

        run_id = run_row["run_id"]
        if run_row["state"] == "cancelled" and not args.force:
            conn.execute("ROLLBACK")
            _print_json(
                {
                    "ok": False,
                    "error_code": "run_cancelled",
                    "message": f"run '{run_id}' is cancelled; pass --force to reopen",
                },
                err=True,
            )
            return 1

        active_att = conn.execute(
            "SELECT * FROM attempts WHERE attempt_id = ?", (run_row["active_attempt_id"],)
        ).fetchone()
        lease_s = parse_duration(args.lease) if args.lease else int(run_row["lease_s"])
        lease_until = now + lease_s
        snap = snapshot_git(proj.root_path)

        if active_att is not None and active_att["status"] == "queued" and active_att["dispatch_mode"] == "pull" and not args.run:
            # First claim of a queued pull task reuses a1 cleanly.
            attempt_id = active_att["attempt_id"]
            attempt_token = active_att["attempt_token"]
            attempt_no = active_att["attempt_no"]
            conn.execute(
                """
                UPDATE attempts
                SET status = 'running',
                    worker_agent = ?,
                    worker_session_id = ?,
                    start_head_sha = ?,
                    start_dirty_count = ?,
                    started_at = ?,
                    lease_until = ?
                WHERE attempt_id = ?
                """,
                (worker_agent, worker_session, snap.head_sha, snap.dirty_count, now, lease_until, attempt_id),
            )
        elif active_att is not None and active_att["status"] == "queued" and active_att["dispatch_mode"] == "pull":
            attempt_id = active_att["attempt_id"]
            attempt_token = active_att["attempt_token"]
            attempt_no = active_att["attempt_no"]
            conn.execute(
                """
                UPDATE attempts
                SET status = 'running',
                    worker_agent = ?,
                    worker_session_id = ?,
                    start_head_sha = ?,
                    start_dirty_count = ?,
                    started_at = ?,
                    lease_until = ?
                WHERE attempt_id = ?
                """,
                (worker_agent, worker_session, snap.head_sha, snap.dirty_count, now, lease_until, attempt_id),
            )
        else:
            if active_att is not None and active_att["status"] in ("running", "verifying"):
                if not args.force:
                    conn.execute("ROLLBACK")
                    _print_json(
                        {
                            "ok": False,
                            "error_code": "attempt_still_active",
                            "message": f"attempt '{active_att['attempt_id']}' is still {active_att['status']}; pass --force to supersede it",
                            "active_attempt_id": active_att["attempt_id"],
                        },
                        err=True,
                    )
                    return 1
                if active_att["dispatch_mode"] == "spawn" and active_att["worker_pid"] and is_pid_alive(active_att["worker_pid"]):
                    kill_process_group(active_att["worker_pid"])
                if active_att["status"] == "verifying" and active_att["verify_pid"] and is_pid_alive(active_att["verify_pid"]):
                    kill_process_group(active_att["verify_pid"])
                conn.execute(
                    """
                    UPDATE attempts
                    SET status = 'superseded', wake_enqueued = 1, finished_at = ?,
                        summary = COALESCE(summary, 'superseded by manual claim --run --force')
                    WHERE attempt_id = ?
                    """,
                    (now, active_att["attempt_id"]),
                )

            max_no = conn.execute(
                "SELECT COALESCE(MAX(attempt_no), 0) AS m FROM attempts WHERE run_id = ?", (run_id,)
            ).fetchone()["m"]
            attempt_no = int(max_no) + 1
            attempt_id = f"{run_id}-a{attempt_no}"
            attempt_token = make_attempt_token(attempt_id)
            conn.execute(
                """
                INSERT INTO attempts (
                  attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                  worker_agent, worker_session_id, start_head_sha, start_dirty_count,
                  status, started_at, lease_until
                ) VALUES (?, ?, ?, ?, 'pull', ?, ?, ?, ?, 'running', ?, ?)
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
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))
    done_prefix = f"agentbus done --project {proj.project_id} --token {attempt_token}"
    prompt_text = Path(run_row["prompt_path"]).read_text(encoding="utf-8") if Path(run_row["prompt_path"]).is_file() else ""

    if args.json:
        _print_json(
            {
                "ok": True,
                "project_id": proj.project_id,
                "run_id": run_id,
                "attempt_id": attempt_id,
                "attempt_no": attempt_no,
                "attempt_token": attempt_token,
                "will_wake": f"{run_row['caller_agent']}:{run_row['caller_session_id']}",
                "lease_until": lease_until,
                "lease_until_local": _fmt_ts(lease_until),
                "verify_cmd": run_row["verify_cmd"],
                "prompt_path": run_row["prompt_path"],
                "done_succeeded": f'{done_prefix} --status succeeded --summary "<one-line result>"',
                "done_failed": f'{done_prefix} --status failed --summary "<why it failed>"',
                "done_blocked": f'{done_prefix} --status blocked --summary "<what is needed>"',
            }
        )
    else:
        print(f"project:    {proj.project_id}")
        print(f"run_id:     {run_id}")
        print(f"attempt_id: {attempt_id} (#{attempt_no})")
        print(f"token:      {attempt_token}")
        print(f"will_wake:  {run_row['caller_agent']}:{run_row['caller_session_id']}")
        print(f"lease_until:{_fmt_ts(lease_until)}")
        if run_row["verify_cmd"]:
            print(f"verify_cmd: {run_row['verify_cmd']}")
        print(f"prompt_file:{run_row['prompt_path']}")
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

        # Duplicate / late receipt handling.
        if att["status"] in TERMINAL_ATTEMPT_STATES or att["status"] == "verifying" or att["wake_enqueued"]:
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

        end_snap = snapshot_git(proj.root_path)
        conn.execute(
            "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
            (end_snap.head_sha, end_snap.dirty_count, attempt_id),
        )

        if args.status == "succeeded" and run_row["verify_cmd"]:
            due_at = now + int(run_row["verify_timeout_s"])
            conn.execute(
                """
                UPDATE attempts
                SET status = 'verifying',
                    verify_started = 0,
                    verify_due_at = ?,
                    summary = COALESCE(?, summary),
                    commit_sha = COALESCE(?, commit_sha),
                    evidence_path = COALESCE(?, evidence_path)
                WHERE attempt_id = ? AND wake_enqueued = 0
                """,
                (due_at, args.summary, args.commit, args.evidence, attempt_id),
            )
            conn.execute(
                "UPDATE runs SET state = 'verifying', updated_at = ? WHERE run_id = ?",
                (now, run_id),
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
    proj = resolve_project(Path.cwd(), args.project)
    now = int(time.time())
    conn = connect_bus(proj.project_id)
    try:
        conn.execute("BEGIN IMMEDIATE")
        run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run,)).fetchone()
        if run_row is None:
            conn.execute("ROLLBACK")
            _print_json(
                {
                    "ok": False,
                    "error_code": "run_not_found",
                    "message": f"run '{args.run}' not found in project '{proj.project_id}'",
                },
                err=True,
            )
            return 1
        att = conn.execute(
            "SELECT * FROM attempts WHERE attempt_id = ?", (run_row["active_attempt_id"],)
        ).fetchone()
        killed_pids: list[int] = []
        if att is not None:
            if att["status"] in ("running", "queued") and att["worker_pid"] and is_pid_alive(att["worker_pid"]):
                kill_process_group(att["worker_pid"])
                killed_pids.append(att["worker_pid"])
            if att["status"] == "verifying" and att["verify_pid"] and is_pid_alive(att["verify_pid"]):
                kill_process_group(att["verify_pid"])
                killed_pids.append(att["verify_pid"])
            if att["status"] in ACTIVE_ATTEMPT_STATES:
                conn.execute(
                    """
                    UPDATE attempts
                    SET status = 'cancelled', wake_enqueued = 1, finished_at = ?,
                        summary = COALESCE(?, 'cancelled by user')
                    WHERE attempt_id = ?
                    """,
                    (now, args.reason, att["attempt_id"]),
                )
        conn.execute(
            """
            UPDATE runs
            SET state = 'cancelled', waiting_planner = 0, planner_due_at = NULL, updated_at = ?
            WHERE run_id = ?
            """,
            (now, args.run),
        )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    _print_json(
        {
            "ok": True,
            "project_id": proj.project_id,
            "run_id": args.run,
            "state": "cancelled",
            "killed_pids": killed_pids,
        }
    )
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
            dead_out = conn.execute(
                "SELECT COUNT(*) AS c FROM outbox WHERE run_id = ? AND status = 'dead'", (r["run_id"],)
            ).fetchone()["c"]
            pending_out = conn.execute(
                "SELECT COUNT(*) AS c FROM outbox WHERE run_id = ? AND status IN ('pending', 'sending')",
                (r["run_id"],),
            ).fetchone()["c"]
            flags: list[str] = []
            if r["waiting_planner"] and r["planner_due_at"] and r["planner_due_at"] <= now:
                flags.append("STALLED")
            elif r["waiting_planner"]:
                flags.append("WAITING_PLANNER")
            if dead_out > 0:
                flags.append("DEAD_OUTBOX")
            elif pending_out > 0:
                flags.append("OUTBOX_PENDING")
            if r["last_wake_warning"]:
                flags.append("RESUME_WARN")
            items.append(
                {
                    "project_id": project_id,
                    "run_id": r["run_id"],
                    "attempt_id": att["attempt_id"] if att else "-",
                    "target": r["target_agent"],
                    "profile": r["target_profile"] or "-",
                    "state": r["state"],
                    "retries": f"{r['auto_retries_used']}/{r['max_auto_retries']}",
                    "flags": flags,
                    "lease_until": att["lease_until"] if att else None,
                    "summary": (att["summary"] if att and att["summary"] else ""),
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
        print(f"{'PROJECT':<14} {'RUN':<18} {'ATTEMPT':<21} {'TO':<6} {'STATE':<12} {'FLAGS':<26} SUMMARY")
        for item in rows:
            flags = ",".join(item["flags"]) if item["flags"] else "-"
            summary = item["summary"].replace("\n", " ")[:60]
            print(
                f"{item['project_id']:<14} {item['run_id']:<18} {item['attempt_id']:<21} "
                f"{item['target']:<6} {item['state']:<12} {flags:<26} {summary}"
            )
    if not reaper_loaded and sys.platform == "darwin":
        print(
            "\nwarning: com.agentbus.reap is not loaded (timeouts/async verify need `agentbus init --install-reaper`)",
            file=sys.stderr,
        )
    return 0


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
        metavar="{init,dispatch,claim,done,ls,cancel}",
    )

    p_init = sub.add_parser("init", help="Register current git repo as an isolated project.")
    p_init.add_argument("alias", nargs="?", help="Optional project slug alias.")
    p_init.add_argument("--dsh-profile", help="Pin DSH headless profile (default: headless).")
    p_init.add_argument("--dsh-approval-policy", choices=("ask", "never"), help="Default DSH approval policy.")
    p_init.add_argument("--lease", help="Default attempt lease duration (e.g. 30m, 1800).")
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
    p_claim.add_argument("--force", action="store_true", help="Supersede an active attempt or reopen a cancelled run.")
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

    p_cancel = sub.add_parser("cancel", help="Cancel a run and stop any active worker/verify process.")
    p_cancel.add_argument("--run", required=True, help="Run ID to cancel.")
    p_cancel.add_argument("--reason", help="Optional cancellation reason.")
    p_cancel.add_argument("--project", help="Explicit project ID override.")
    p_cancel.set_defaults(func=_cmd_cancel)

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
