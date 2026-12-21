from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse
import time

from ..events import TERMINAL_ATTEMPT_STATES, log_event
from ..explain import _print_json, _worker_actor
from ..gitinfo import snapshot_git
from ..notify import notify
from ..reaper import kickstart_reaper
from ..registry import resolve_project
from ..store import connect_bus, enqueue_wake_in_tx
from ..wake import drain_outbox_for_project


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


def register(sub) -> None:
    p = sub.add_parser("done", help="Record attempt outcome using the unique attempt token.")
    p.add_argument("--token", required=True, help="Exact attempt token printed by claim or injected into prompt.")
    p.add_argument("--run", help="Optional run ID cross-check.")
    p.add_argument("--status", required=True, choices=("succeeded", "failed", "blocked"))
    p.add_argument("--summary", help="One-line outcome summary.")
    p.add_argument("--commit", help="Git commit SHA if applicable.")
    p.add_argument("--evidence", help="Path to evidence/log file.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_done)
