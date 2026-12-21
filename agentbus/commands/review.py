from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse
import json
import time

from ..adapters import dsh_host
from ..events import TERMINAL_RUN_STATES, log_event
from ..explain import _print_json
from ..registry import resolve_project
from ..store import connect_bus


def _review_run(args: argparse.Namespace, acceptance: str) -> int:
    proj = resolve_project(Path.cwd(), args.project)
    now = int(time.time())
    reason_raw = getattr(args, "reason", None)
    note_raw = getattr(args, "note", None)
    note: str | None = (note_raw or "").strip() or None
    if acceptance == "rejected":
        reason: str | None = (reason_raw or "").strip()
        if not reason:
            _print_json(
                {
                    "ok": False,
                    "error_code": "reason_required",
                    "message": "reject requires a non-empty --reason",
                },
                err=True,
            )
            return 1
    else:
        reason = None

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
            state = run_row["state"]
            if state == "cancelled":
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "run_cancelled",
                        "message": f"run '{args.run}' is cancelled; cancelled runs cannot be accepted or rejected",
                    },
                    err=True,
                )
                return 1
            if state not in TERMINAL_RUN_STATES:
                conn.execute("ROLLBACK")
                _print_json(
                    {
                        "ok": False,
                        "error_code": "run_not_terminal",
                        "message": (
                            f"run '{args.run}' is {state}; accept/reject only apply after a terminal outcome"
                        ),
                        "fix_command": f"agentbus why --project {proj.project_id} {args.run}",
                    },
                    err=True,
                )
                return 1

            run_id = run_row["run_id"]
            attempt_id = run_row["active_attempt_id"]
            prev_ev = conn.execute(
                "SELECT kind, attempt_id FROM events WHERE run_id = ? "
                "AND kind IN ('run_accepted', 'run_rejected') ORDER BY id DESC LIMIT 1",
                (run_id,),
            ).fetchone()
            previous = "unaccepted"
            if prev_ev is not None and attempt_id is not None and prev_ev["attempt_id"] == attempt_id:
                previous = "accepted" if prev_ev["kind"] == "run_accepted" else "rejected"
            caller_ident = f"{run_row['caller_agent']}:{run_row['caller_session_id']}"
            event_kind = "run_accepted" if acceptance == "accepted" else "run_rejected"
            ev_id = log_event(
                conn,
                kind=event_kind,
                run_id=run_id,
                attempt_id=attempt_id,
                actor=caller_ident,
                data={
                    "acceptance": acceptance,
                    "reason": reason,
                    "note": note,
                    "previous_acceptance": previous,
                    "run_state": state,
                    "attempt_id": attempt_id,
                },
                ts=now,
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise
    finally:
        conn.close()

    out: dict[str, Any] = {
        "ok": True,
        "project_id": proj.project_id,
        "run_id": run_id,
        "attempt_id": attempt_id,
        "state": state,
        "acceptance": acceptance,
        "previous_acceptance": previous,
        "reason": reason,
        "note": note,
        "event_id": ev_id,
    }
    if acceptance == "accepted":
        archive = _archive_dedicated_host_session(proj, run_id, attempt_id, run_row["dsh_session_id"])
        if archive is not None:
            out["host_session_archive"] = archive
    out["accepted" if acceptance == "accepted" else "rejected"] = True
    _print_json(out)
    return 0


def _archive_dedicated_host_session(proj, run_id: str, attempt_id: str | None, session_id: str | None) -> dict[str, Any] | None:
    """Best-effort archive of a host-mode session created for this run (never fails accept)."""
    if not session_id:
        return None
    conn = connect_bus(proj.project_id)
    try:
        row = conn.execute(
            "SELECT data_json FROM events WHERE run_id = ? AND kind = 'run_dispatched' ORDER BY id DESC LIMIT 1",
            (run_id,),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    try:
        data = json.loads(row["data_json"] or "{}")
    except (TypeError, ValueError):
        data = {}
    if not data.get("host_session_dedicated"):
        return None
    try:
        res = dsh_host.archive_session(session_id, stop_activity=False)
    except Exception as exc:  # adapter contract says never raise; guard anyway
        res = dsh_host.SendResult(False, "unexpected", str(exc)[:200])
    archive = {"ok": res.ok, "kind": res.kind, "detail": res.detail, "session_id": session_id}
    conn = connect_bus(proj.project_id)
    try:
        conn.execute("BEGIN IMMEDIATE")
        log_event(
            conn,
            kind="host_session_archived" if res.ok else "host_session_archive_failed",
            run_id=run_id,
            attempt_id=attempt_id,
            actor="agentbus",
            data=archive,
            ts=int(time.time()),
        )
        conn.execute("COMMIT")
    finally:
        conn.close()
    return archive



