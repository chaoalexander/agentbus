from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse
import time

from ..events import TERMINAL_RUN_STATES, log_event
from ..explain import _print_json
from ..registry import resolve_project
from ..store import ACTIVE_ATTEMPT_STATES, connect_bus
from ..verify import is_pid_alive, kill_process_group


class _CancelExit(Exception):
    def __init__(self, payload: dict[str, Any], exit_code: int = 1):
        super().__init__(payload.get("message", "cancel refused"))
        self.payload = payload
        self.exit_code = exit_code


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


def register(sub) -> None:
    p = sub.add_parser("cancel", help="Cancel a queued/active run (terminal runs are immutable).")
    p.add_argument("--run", required=True, help="Run ID to cancel.")
    p.add_argument("--reason", help="Optional cancellation reason.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_cancel)
