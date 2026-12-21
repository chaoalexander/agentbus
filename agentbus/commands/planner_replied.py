from __future__ import annotations

from pathlib import Path
import argparse
import time

from ..events import log_event
from ..explain import _print_json
from ..registry import resolve_project
from ..store import connect_bus


def _cmd_planner_replied(args: argparse.Namespace) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    summary = (args.summary or "").strip()
    source = (args.source or "human_window_confirmation").strip() or "human_window_confirmation"
    if not summary:
        _print_json(
            {"ok": False, "error_code": "summary_required", "message": "--summary must be non-empty"},
            err=True,
        )
        return 1
    now = int(time.time())
    conn = connect_bus(proj.project_id)
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (args.run,)).fetchone()
            if run_row is None:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "run_not_found",
                        "message": f"run '{args.run}' not found in project '{proj.project_id}' (fail-closed)",
                    },
                    err=True,
                )
                return 1
            attempt_id = run_row["active_attempt_id"]
            actor = f"{run_row['caller_agent']}:{run_row['caller_session_id']}"
            ev_id = log_event(
                conn,
                kind="planner_replied",
                run_id=run_row["run_id"],
                attempt_id=attempt_id,
                actor=actor,
                data={"summary": summary, "source": source},
                ts=now,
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
            "run_id": run_row["run_id"],
            "attempt_id": attempt_id,
            "event_id": ev_id,
            "kind": "planner_replied",
            "summary": summary,
            "source": source,
        }
    )
    return 0


def register(sub) -> None:
    p = sub.add_parser(
        "planner-replied",
        help="Record observed planner reply evidence (planner_replied event) for a run.",
    )
    p.add_argument("--run", required=True, help="Run ID the planner replied to.")
    p.add_argument("--summary", required=True, help="Reply summary text observed in the planner window.")
    p.add_argument(
        "--source",
        default="human_window_confirmation",
        help="Observation source (default: human_window_confirmation).",
    )
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_planner_replied)
