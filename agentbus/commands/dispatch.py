from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shlex
import sys
import time
from pathlib import Path
from typing import Any

from ..adapters import dsh_host
from ..adapters.codex import codex_desktop_window_count
from ..adapters.dsh import build_dsh_prompt, spawn_dsh_wrapper_detached
from ..config import project_logs_dir, project_prompts_dir, split_dsh_model, write_private_file
from ..events import derive_run_status, log_event
from ..explain import _fmt_ts, _print_json
from ..gitinfo import snapshot_git
from ..i18n import t
from ..notify import notify
from ..preflight import PreflightError, run_dispatch_preflight
from ..reaper import kickstart_reaper
from ..registry import resolve_project
from ..store import connect_bus, make_attempt_token, next_run_id
from ..wake import drain_outbox_for_project


def _planner_window_notice(caller_agent: str, caller_session_id: str) -> tuple[bool, int | None, str | None]:
    """Best-effort pre-dispatch hint: no open Codex Desktop window -> wake may sit queued."""
    if caller_agent != "codex" or os.environ.get("AGENTBUS_DISABLE_WINDOW_CHECK") == "1":
        return False, None, None
    try:
        count = codex_desktop_window_count()
    except Exception:
        count = None
    if count == 0:
        notice = (
            f"planner_may_be_closed: no open Codex desktop window detected; "
            f"the wake will stay queued until you open thread {caller_session_id} "
            "(open that thread so the queued message drains)"
        )
        return True, count, notice
    return False, count, None


def _host_match_notice(match: dict[str, Any] | None) -> str | None:
    if not match:
        return None
    return (
        f"[agentbus] auto-matched DSH session {match.get('session_id')} "
        f"title={match.get('title') or '-'} updatedAt={match.get('updated_at_local')}"
    )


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
        reasoning_effort=args.reasoning_effort,
        profile=args.profile,
        dsh_session_id=args.session_id,
        approval_policy=args.approval_policy,
        permission_mode=args.permission_mode,
        lease_raw=args.lease,
        queue_timeout_raw=args.queue_timeout,
        verify_cmd=args.verify,
        verify_timeout_raw=args.verify_timeout,
        max_retries_override=args.max_retries,
        mode=args.mode,
        match_host_cwd=bool(getattr(args, "match_cwd", False)),
        check_live_codex=True,
        work_dir=args.cwd,
    )
    mode = plan.dispatch_mode
    planner_may_be_closed, window_count, window_notice = _planner_window_notice(
        plan.caller_agent, plan.caller_session_id
    )
    extra_warnings = [window_notice] if window_notice else []
    if window_notice:
        print(
            f"[agentbus] {t('dispatch.window_closed', thread=plan.caller_session_id)}",
            file=sys.stderr,
        )

    if args.dry_run:
        dry: dict[str, Any] = {
            "ok": True,
            "dry_run": True,
            "project_id": proj.project_id,
            "target_agent": plan.target_agent,
            "requested_mode": plan.requested_mode,
            "dispatch_mode": plan.dispatch_mode,
            "degraded": plan.degraded,
            "warnings": list(plan.warnings) + extra_warnings,
            "planner_may_be_closed": planner_may_be_closed,
            "planner_window_count": window_count,
            "caller": f"{plan.caller_agent}:{plan.caller_session_id}",
            "target_model": plan.target_model,
            "target_reasoning_effort": plan.target_reasoning_effort,
            "cwd": plan.work_dir,
            "lease_s": plan.lease_s,
            "queue_timeout_s": plan.queue_timeout_s,
            "verify_cmd": plan.verify_cmd,
            "agents_source": plan.agents_source,
        }
        if mode == "spawn":
            assert plan.spawn_command is not None
            dry["spawn_transport"] = plan.spawn_transport
            dry["spawn_transport_reason"] = plan.spawn_transport_reason
            dry["spawn_command"] = plan.spawn_command
            dry["spawn_command_shell"] = shlex.join(plan.spawn_command)
            dry["stdin_prompt_file"] = str(prompt_file)
        elif mode == "host":
            dry["host_adapter"] = "dsh-host"
            dry["host_session_id"] = plan.host_session
            dry["host_cwd"] = plan.work_dir
            dry["host_create_new"] = plan.host_create_new
            if plan.host_create_new:
                dry["host_session_title"] = "<run_id>"
            if plan.host_session_match:
                dry["host_session_match"] = plan.host_session_match
                notice = _host_match_notice(plan.host_session_match)
                if notice:
                    print(notice, file=sys.stderr)
            if plan.target_model:
                hp, hm = split_dsh_model(plan.target_model)
                dry["host_model"] = {"provider": hp, "model": hm, "reasoning_effort": plan.target_reasoning_effort}
            dry["host_request"] = {
                "endpoint": "POST /api/session/prompt",
                "session_id": plan.host_session or "<created at dispatch>",
                "mode": "queue",
            }
            dry["attempt_token_embedded_in_prompt"] = True
            dry["note"] = (
                "best-effort: any host delivery failure degrades to notification + "
                "printed pasteable prompt text"
            )
        else:
            dry["claim_command"] = f"agentbus claim --project {proj.project_id} --agent <your-agent>"
            dry["notify"] = f"agentbus [{proj.project_id}] new pull task"
        _print_json(dry)
        return 0

    host_session = plan.host_session
    host_model_selected = False
    host_model_data: dict[str, Any] | None = None
    host_dedicated = False
    if mode == "host" and plan.host_create_new:
        created = dsh_host.create_session(plan.work_dir)
        if created.ok and created.session_id:
            host_session = created.session_id
            host_dedicated = True
            plan = dataclasses.replace(plan, host_session=host_session)
        else:
            degraded = (
                f"host session creation failed for '{plan.target_agent}' "
                f"({created.kind}: {created.detail[:160]}); degraded to pull mode (manual claim)"
            )
            mode = "pull"
            host_session = None
            plan = dataclasses.replace(
                plan,
                dispatch_mode="pull",
                degraded=degraded,
                warnings=tuple(plan.warnings) + (degraded,),
                host_session=None,
            )
    if mode == "host" and host_session is not None:
        assert plan.target_model is not None
        provider, model_id = split_dsh_model(plan.target_model)
        sel = dsh_host.select_model(host_session, provider, model_id, plan.target_reasoning_effort)
        if sel.ok:
            host_model_selected = True
            host_model_data = {
                "session_id": host_session,
                "provider": provider,
                "model": model_id,
                "model_spec": plan.target_model,
                "reasoning_effort": plan.target_reasoning_effort,
                "selected": (sel.diagnostics or {}).get("selected"),
            }
        else:
            detail = f"{sel.kind}: {sel.detail}"
            not_found = "session/not-found" in detail
            if host_dedicated or sel.kind == "api" or not_found:
                code = "host_session_not_found" if not_found else "host_model_select_failed"
                raise PreflightError(
                    code,
                    f"cannot apply model {plan.target_model} (reasoning={plan.target_reasoning_effort}) "
                    f"to host session '{host_session}': {detail}",
                    fix_command=(
                        "omit --session so agentbus creates a dedicated session, or pick a live DSH session / valid --model"
                    ),
                )

    now = int(time.time())
    caller_ident = f"{plan.caller_agent}:{plan.caller_session_id}"
    queued_until: int | None = None
    lease_until: int | None = None
    session_id_for_run = host_session if mode == "host" else plan.dsh_session_id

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
            stored_prompt = project_prompts_dir(proj.project_id) / f"{run_id}.md"
            write_private_file(stored_prompt, plan.prompt_text)

            if mode == "host":
                lease_until = now + int(plan.lease_s)
                initial_state = "running"
            else:
                queued_until = now + int(plan.queue_timeout_s)
                initial_state = "queued"

            conn.execute(
                """
                INSERT INTO runs (
                  run_id, project_id, caller_agent, caller_session_id, caller_cwd, work_dir,
                  target_agent, target_profile, spawn_transport, target_model, target_reasoning_effort, dsh_session_id,
                  permission_mode, approval_policy, prompt_path,
                  verify_cmd, verify_timeout_s, lease_s, queue_timeout_s, planner_grace_s,
                  max_auto_retries, auto_retries_used, state, active_attempt_id,
                  parent_run_id, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    proj.project_id,
                    plan.caller_agent,
                    plan.caller_session_id,
                    plan.caller_cwd,
                    plan.work_dir,
                    plan.target_agent,
                    plan.target_profile,
                    plan.spawn_transport,
                    plan.target_model,
                    plan.target_reasoning_effort,
                    session_id_for_run,
                    plan.permission_mode,
                    plan.approval_policy,
                    str(stored_prompt),
                    plan.verify_cmd,
                    plan.verify_timeout_s,
                    plan.lease_s,
                    plan.queue_timeout_s,
                    plan.planner_grace_s,
                    plan.max_auto_retries,
                    initial_state,
                    attempt_id,
                    args.retry_of,
                    now,
                    now,
                ),
            )
            started_snap = None
            if mode == "host":
                started_snap = snapshot_git(Path(plan.work_dir))
                conn.execute(
                    """
                    INSERT INTO attempts (
                      attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
                      worker_agent, worker_session_id, start_head_sha, start_dirty_count,
                      start_porcelain, status, started_at, lease_until, claimed_at_ns
                    ) VALUES (?, ?, ?, 1, 'host', ?, ?, ?, ?, ?, 'running', ?, ?, ?)
                    """,
                    (
                        attempt_id,
                        attempt_token,
                        run_id,
                        plan.target_agent,
                        host_session,
                        started_snap.head_sha,
                        started_snap.dirty_count,
                        started_snap.porcelain,
                        now,
                        lease_until,
                        time.time_ns(),
                    ),
                )
            else:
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
                    "spawn_transport": plan.spawn_transport,
                    "spawn_transport_reason": plan.spawn_transport_reason,
                    "work_dir": plan.work_dir,
                    "target_model": plan.target_model,
                    "target_reasoning_effort": plan.target_reasoning_effort,
                    "approval_policy": plan.approval_policy,
                    "permission_mode": plan.permission_mode,
                    "requested_mode": plan.requested_mode,
                    "degraded": plan.degraded,
                    "target_session_id": host_session if mode == "host" else None,
                    "host_session_dedicated": bool(mode == "host" and host_dedicated),
                    "planner_may_be_closed": planner_may_be_closed,
                    "planner_thread_id": plan.caller_session_id if plan.caller_agent == "codex" else None,
                    "planner_window_count": window_count,
                },
                ts=now,
            )
            if mode == "host":
                assert started_snap is not None
                log_event(
                    conn,
                    kind="attempt_started",
                    run_id=run_id,
                    attempt_id=attempt_id,
                    actor=f"{plan.target_agent}:host",
                    data={
                        "attempt_no": 1,
                        "worker_agent": plan.target_agent,
                        "worker_session_id": host_session,
                        "via": "host",
                        "lease_until": lease_until,
                        "start_head_sha": started_snap.head_sha,
                        "start_dirty_count": started_snap.dirty_count,
                    },
                    ts=now,
                )
            else:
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
    host_out: dict[str, Any] | None = None
    if mode == "spawn":
        spawn_wrapper_pid = spawn_dsh_wrapper_detached(proj.project_id, attempt_id)
    elif mode == "host":
        assert host_session is not None
        if plan.host_session_match:
            notice = _host_match_notice(plan.host_session_match)
            if notice:
                print(notice, file=sys.stderr)
        if host_model_data is not None:
            mconn = connect_bus(proj.project_id)
            try:
                mconn.execute("BEGIN IMMEDIATE")
                log_event(
                    mconn,
                    kind="host_model_selected",
                    run_id=run_id,
                    attempt_id=attempt_id,
                    actor="host",
                    data=host_model_data,
                    ts=int(time.time()),
                )
                mconn.execute("COMMIT")
            finally:
                mconn.close()
        rename_result: dict[str, Any] | None = None
        if host_dedicated:
            rr = dsh_host.rename_session(host_session, run_id)
            rename_result = {"ok": rr.ok, "kind": rr.kind, "detail": rr.detail, "title": run_id}
            rconn = connect_bus(proj.project_id)
            try:
                rconn.execute("BEGIN IMMEDIATE")
                log_event(
                    rconn,
                    kind="host_session_renamed" if rr.ok else "host_session_rename_failed",
                    run_id=run_id,
                    attempt_id=attempt_id,
                    actor="host",
                    data={"session_id": host_session, "title": run_id, "kind": rr.kind, "detail": rr.detail},
                    ts=int(time.time()),
                )
                rconn.execute("COMMIT")
            finally:
                rconn.close()
        full_prompt = build_dsh_prompt(
            original_prompt=plan.prompt_text,
            project_id=proj.project_id,
            run_id=run_id,
            attempt_id=attempt_id,
            attempt_token=attempt_token,
            work_dir=Path(plan.work_dir),
        )
        fallback_path = project_logs_dir(proj.project_id) / f"{attempt_id}.host_prompt.txt"
        write_private_file(fallback_path, full_prompt)
        sent_result = None
        err_kind = "unexpected"
        err_detail = ""
        try:
            sent_result = dsh_host.send_prompt(host_session, full_prompt)
        except Exception as exc:  # adapter contract says never raise; guard the happy path anyway
            err_detail = str(exc)[:200]
        if sent_result is not None and sent_result.ok:
            host_delivery = "sent"
            event_data: dict[str, Any] = {
                "session_id": host_session,
                "kind": sent_result.kind,
                "detail": sent_result.detail,
                "port": (sent_result.diagnostics or {}).get("port"),
            }
            host_event = "host_prompt_sent"
        else:
            if sent_result is not None:
                err_kind, err_detail = sent_result.kind, sent_result.detail
            host_delivery = "fallback"
            event_data = {
                "session_id": host_session,
                "kind": err_kind,
                "detail": err_detail,
                "fallback_path": str(fallback_path),
            }
            host_event = "host_prompt_failed"
        conn = connect_bus(proj.project_id)
        try:
            conn.execute("BEGIN IMMEDIATE")
            log_event(
                conn,
                kind=host_event,
                run_id=run_id,
                attempt_id=attempt_id,
                actor="host",
                data=event_data,
                ts=int(time.time()),
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
        host_out = {
            "host_session_id": host_session,
            "host_delivery": host_delivery,
            "fallback_prompt_path": str(fallback_path),
        }
        if plan.host_session_match:
            host_out["host_session_match"] = plan.host_session_match
        if host_dedicated:
            host_out["host_session_dedicated"] = True
            host_out["host_session_title"] = run_id
        host_out["host_model_selected"] = host_model_selected
        if host_model_data is not None:
            host_out["host_model"] = host_model_data
        if rename_result is not None:
            host_out["host_session_rename"] = rename_result
        if host_delivery == "fallback":
            host_out["host_failure_kind"] = err_kind
            notify(
                t("notify.host_fallback.title", project=proj.project_id),
                t(
                    "notify.host_fallback.body",
                    run_id=run_id,
                    kind=err_kind,
                    path=fallback_path,
                    session=host_session,
                ),
            )
            fallback_text = (
                sent_result.fallback_text
                if sent_result is not None and sent_result.fallback_text
                else full_prompt
            )
            print(
                t("dispatch.host_failed_line", kind=err_kind, detail=err_detail),
                file=sys.stderr,
            )
            print(
                t(
                    "dispatch.host_fallback_paste_line",
                    run_id=run_id,
                    session=host_session,
                    text=fallback_text,
                ),
                file=sys.stderr,
            )
    else:
        notify(
            t("notify.new_pull.title", project=proj.project_id),
            t("notify.new_pull.body", run_id=run_id, project=proj.project_id),
        )

    kickstart_reaper()
    drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))

    out: dict[str, Any] = {
        "ok": True,
        "project_id": proj.project_id,
        "run_id": run_id,
        "attempt_id": attempt_id,
        "requested_mode": plan.requested_mode,
        "dispatch_mode": mode,
        "degraded": plan.degraded,
        "target_agent": plan.target_agent,
        "target_profile": plan.target_profile,
        "target_model": plan.target_model,
        "target_reasoning_effort": plan.target_reasoning_effort,
        "cwd": plan.work_dir,
        "caller": f"{plan.caller_agent}:{plan.caller_session_id}",
        "lease_s": plan.lease_s,
        "queue_timeout_s": plan.queue_timeout_s,
        "queued_until": queued_until,
        "verify_cmd": plan.verify_cmd,
        "state": "running" if mode == "host" else "queued",
    }
    if plan.warnings or extra_warnings:
        out["warnings"] = list(plan.warnings) + extra_warnings
    if planner_may_be_closed:
        out["planner_may_be_closed"] = True
    out["planner_window_count"] = window_count
    if mode == "spawn":
        out["spawn_transport"] = plan.spawn_transport
        out["spawn_transport_reason"] = plan.spawn_transport_reason
        out["spawn_wrapper_pid"] = spawn_wrapper_pid
        out["permission_mode"] = plan.permission_mode
        out["approval_policy"] = plan.approval_policy
    elif mode == "host":
        out["lease_until"] = lease_until
        out["lease_until_local"] = _fmt_ts(lease_until)
        out["note"] = (
            "host delivery is best-effort; on any failure the fallback prompt text is printed to stderr "
            "and saved at fallback_prompt_path"
        )
        if host_out:
            out.update(host_out)
    else:
        out["claim_command"] = f"agentbus claim --project {proj.project_id} --run {run_id} --agent <your-agent>"
        out["note"] = "pull mode requires manual trigger in the target window"
    _print_json(out)
    return 0


def register(sub) -> None:
    p = sub.add_parser("dispatch", help="Preflight and dispatch a task to an agent or pull mode.")
    p.add_argument("--to", required=True, help="Target agent id (e.g. dsh) or 'pull' for manual claim.")
    p.add_argument("--mode", choices=("pull", "spawn", "host"), help="Override the agent's configured mode (pull is default).")
    p.add_argument("--prompt-file", required=True, help="Path to markdown/text task prompt.")
    p.add_argument("--from", dest="caller", help="Caller session, e.g. codex:<thread-uuid> (auto-detects CODEX_THREAD_ID / AGENTBUS_CALLER).")
    p.add_argument("--model", help="DSH model as provider/model (or bare model with provider opencode-go); default opencode-go/deepseek-v4.1-flash.")
    p.add_argument("--reasoning-effort", help="DSH reasoning effort (off|minimal|low|medium|high|xhigh|max); default high.")
    p.add_argument("--cwd", help="Working directory for the task (spawn/host; default: project root).")
    p.add_argument("--profile", help="DSH profile (must match pinned profile).")
    p.add_argument("--session", "--session-id", dest="session_id", help="Target DSH session ID (host: injected into it; spawn: adopted headless session).")
    p.add_argument("--match-cwd", action="store_true", help="Host mode: auto-match an existing session by cwd instead of creating a dedicated session.")
    p.add_argument("--permission-mode", help="DSH permission preset (default: workspace-write).")
    p.add_argument("--approval-policy", choices=("ask", "never"), help="DSH approval policy.")
    p.add_argument("--lease", help="Override lease duration (e.g. 30m).")
    p.add_argument("--queue-timeout", help="Override QUEUED deadline (e.g. 10m, 600).")
    p.add_argument("--verify", help="Optional shell command run asynchronously after done --status succeeded.")
    p.add_argument("--verify-timeout", help="Override verify timeout duration (e.g. 10m).")
    p.add_argument("--max-retries", type=int, help="Override max auto-retries.")
    p.add_argument("--retry-of", help="Link this run to a prior run ID.")
    p.add_argument("--dry-run", action="store_true", help="Run preflight and print the exact command(s) without creating a run.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_dispatch)
