from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse
import json
import time

from ..config import parse_duration
from ..events import ACTIVE_RUN_STATES, log_event
from ..explain import _fmt_ts, _print_json, _worker_actor
from ..gitinfo import snapshot_git
from ..reaper import kickstart_reaper
from ..registry import resolve_project
from ..store import ACTIVE_ATTEMPT_STATES, connect_bus, expire_queued_attempt_in_tx, make_attempt_token
from ..verify import is_pid_alive, kill_process_group
from ..wake import drain_outbox_for_project


class _ClaimAbort(Exception):
    def __init__(self, payload: dict[str, Any], exit_code: int = 1, *, commit: bool = False):
        super().__init__(payload.get("message", "claim aborted"))
        self.payload = payload
        self.exit_code = exit_code
        self.commit = commit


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


def register(sub) -> None:
    p = sub.add_parser("claim", help="Claim a queued pull task or manually resume an existing run.")
    p.add_argument("--run", help="Existing run ID to resume (creates a new attempt, keeps caller callback).")
    p.add_argument("--agent", help="Worker agent label (e.g. dsh, opencode).")
    p.add_argument("--session", help="Optional worker session ID.")
    p.add_argument("--lease", help="Override lease duration.")
    p.add_argument("--force", action="store_true", help="Atomically supersede an active attempt or reopen a cancelled run.")
    p.add_argument("--json", action="store_true", help="Output JSON instead of text.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_claim)
