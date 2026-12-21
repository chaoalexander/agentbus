from __future__ import annotations

import json
import sys
import time
from pathlib import Path
from typing import Any

from .events import TERMINAL_ATTEMPT_STATES, TERMINAL_RUN_STATES, derive_run_status
from .registry import resolve_project
from .store import connect_bus, planner_close_actions
from .wake import format_wake_message, reconcile_wake_state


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
    acceptance = derived.get("acceptance")
    acceptance_reason = derived.get("acceptance_reason")
    close_cmds = planner_close_actions(project_id, run_id)

    if derived.get("wake_evidence_unknown"):
        reasons.append(
            f"wake {derived.get('wake_id')} outbox row was migrated from legacy 'sent' status: "
            f"证据强度=unknown，迁移前无消费测量 (pre-migration consumption was never measured; evidence={derived.get('wake_evidence')})"
        )
    if derived.get("planner_may_be_closed") and (
        derived.get("waiting_consume") or derived.get("wake_unconsumed") or derived.get("consumed_weak")
    ):
        thread = derived.get("planner_thread_id") or derived.get("wake_thread_id") or "<thread>"
        reasons.append(
            f"planner_may_be_closed: no open Codex desktop window was detected when this run was dispatched; "
            f"回唤会停在队列直到你打开 thread {thread} (the wake stays queued until that thread is opened)"
        )
        actions.append(f"open codex thread {thread} (回唤会停在队列直到你打开 thread {thread})")
    if derived.get("waiting_consume") and active_attempt is not None:
        reasons.append(
            f"wake {derived['wake_id']} for {active_attempt['attempt_id']} was dispatched to codex thread "
            f"{derived.get('wake_thread_id')} at {_fmt_ts(derived.get('wake_dispatched_at'))}; waiting for local "
            f"consumption evidence before consume_due_at={_fmt_ts(derived.get('consume_due_at'))} "
            "(primary: rollout mtime/size advanced; weak only: queued row gone)"
        )
    if derived.get("consumed_weak") and active_attempt is not None:
        reasons.append(
            f"wake {derived['wake_id']} for {active_attempt['attempt_id']} recorded consumed_weak "
            f"(strength=weak, evidence={derived.get('wake_evidence') or 'queue_row_gone'}): the queued_items row "
            "disappeared but the rollout did not advance — consumption is NOT proven yet; awaiting strong "
            "rollout mtime/size evidence or accept/reject"
        )
        thread = derived.get("wake_thread_id") or "<thread>"
        actions.append(f"open codex thread {thread} to make the turn start (rollout advances) (有消息等你打开)")
        actions.extend(close_cmds)
    if derived.get("wake_unconsumed") and active_attempt is not None:
        reasons.append(
            f"WAKE_UNCONSUMED: wake {derived['wake_id']} for {active_attempt['attempt_id']} was queued to codex "
            f"thread {derived.get('wake_thread_id')} at {_fmt_ts(derived.get('wake_dispatched_at'))} but no "
            f"consumption evidence by {_fmt_ts(derived.get('consume_due_at'))} (queued item still present or "
            "rollout unchanged); the planner has NOT received it — open that thread (有消息等你打开) or it will be retried"
        )
        actions.append(
            f"open codex thread {derived.get('wake_thread_id')} so its queued message is consumed (有消息等你打开)"
        )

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
                f"terminal wake {derived['wake_id']} for {active_attempt['attempt_id']} was consumed at "
                f"{_fmt_ts(derived['wake_delivered_at'])} but planner {caller} has not dispatched since; "
                f"planner_grace_s={run['planner_grace_s']} elapsed (due {_fmt_ts(derived['planner_due_at'])}){alert_note}"
            )
        else:
            reasons.append(
                f"terminal wake {derived['wake_id']} for {active_attempt['attempt_id']} was consumed at "
                f"{_fmt_ts(derived['wake_delivered_at'])}; waiting for planner {caller} to act within "
                f"{run['planner_grace_s']}s (due {_fmt_ts(derived['planner_due_at'])})"
            )
        actions.append(
            f"act as planner {caller}: must finish your turn by running one of accept / reject / dispatch:"
        )
        actions.extend(close_cmds)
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
    elif derived.get("manual_outbox", 0) > 0:
        manual_rows = [ob for ob in outbox if ob["status"] == "manual"]
        last_manual = manual_rows[-1] if manual_rows else None
        if last_manual is not None:
            reasons.append(
                f"wake delivery was NOT automatic: no send adapter is configured for agent "
                f"'{last_manual['target_agent']}' ({last_manual['last_error'] or 'manual wake'}); "
                "paste the WAKE TEXT into that session"
            )
        actions.append(
            "paste the WAKE TEXT into the planner session, or declare [agents.<agent>.send] in agents.toml"
        )
    elif derived["pending_outbox"] > 0:
        pending = [ob for ob in outbox if ob["status"] in ("pending", "sending")]
        last = pending[-1] if pending else None
        if last is not None:
            reasons.append(
                f"wake {last['wake_id']} is {last['status']} ({last['attempts']}/{last['max_attempts']} attempts, "
                f"next_retry_at={_fmt_ts(last['next_retry_at'])}, last_error={last['last_error'] or 'none'})"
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
        if acceptance == "accepted":
            reasons.append("result was accepted by the planner (acknowledged; no longer waiting)")
            actions.append("accepted; no action is pending")
        elif acceptance == "rejected":
            reasons.append(
                f"result was rejected by the planner: {acceptance_reason or '(no reason recorded)'}"
            )
            actions.extend(close_cmds)
            actions.append(f"or resume this run manually: agentbus claim --project {project_id} --run {run_id} --agent <worker>")
        elif state == "succeeded":
            actions.extend(close_cmds)
        else:
            actions.extend(close_cmds)
            actions.append(f"or resume this run manually: agentbus claim --project {project_id} --run {run_id} --agent <worker>")
            actions.append(f"or abandon: agentbus cancel --project {project_id} --run {run_id}")

    replies = [ev for ev in events if ev["kind"] == "planner_replied"]
    if replies:
        last_reply = replies[-1]
        rdata = last_reply.get("data") or {}
        reasons.append(
            f"planner reply observed at {last_reply['time']} (source={rdata.get('source') or 'unknown'}): "
            f"{rdata.get('summary') or '(no summary)'}"
        )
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
    reconcile_wake_state(proj.project_id, now=now)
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
        outbox = []
        for ob in conn.execute("SELECT * FROM outbox WHERE run_id = ? ORDER BY id ASC", (args.run_id,)).fetchall():
            paste_text = format_wake_message(json.loads(ob["payload_json"])) if ob["status"] == "manual" else None
            outbox.append(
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
                    "wake_dispatched_at": ob["wake_dispatched_at"],
                    "consume_due_at": ob["consume_due_at"],
                    "consumed_at": ob["consumed_at"],
                    "wake_evidence": ob["wake_evidence"],
                    "wake_evidence_strength": ob["wake_evidence_strength"],
                    "wake_evidence_at": ob["wake_evidence_at"],
                    "paste_text": paste_text,
                }
            )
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
        if derived.get("acceptance"):
            acc_line = f"acceptance: {derived['acceptance']}"
            if derived.get("acceptance_reason"):
                acc_line += f" (reason: {derived['acceptance_reason']})"
            if derived.get("acceptance_note"):
                acc_line += f" (note: {derived['acceptance_note']})"
            print(acc_line)
        if derived["waiting_planner"]:
            print(
                f"planner_wait: wake={derived['wake_id']} delivered={_fmt_ts(derived['wake_delivered_at'])} "
                f"due={_fmt_ts(derived['planner_due_at'])} stalled={str(derived['stalled']).lower()} "
                f"alerted={str(derived['stalled_alerted']).lower()}"
            )
        if derived.get("wake_dispatched_at") or derived.get("consume_due_at") or derived.get("consumed_at"):
            ev_text = derived.get("wake_evidence") or "-"
            if derived.get("wake_evidence_unknown"):
                ev_text += " (unknown: 迁移前无消费测量)"
            print(
                f"wake_clocks: dispatched={_fmt_ts(derived.get('wake_dispatched_at'))} "
                f"consume_due={_fmt_ts(derived.get('consume_due_at'))} "
                f"consumed={_fmt_ts(derived.get('consumed_at'))} "
                f"evidence={ev_text} strength={derived.get('wake_evidence_strength') or '-'}"
            )
        if derived.get("planner_may_be_closed"):
            print(f"planner_may_be_closed: true (thread {derived.get('planner_thread_id') or '-'})")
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
                f"dispatched_at={_fmt_ts(ob.get('wake_dispatched_at'))}  "
                f"consume_due_at={_fmt_ts(ob.get('consume_due_at'))}  "
                f"consumed_at={_fmt_ts(ob.get('consumed_at'))}  "
                f"evidence={ob.get('wake_evidence') or '-'}"
                f"({ob.get('wake_evidence_strength') or '-'})  "
                f"next_retry_at={_fmt_ts(ob['next_retry_at'])}  "
                f"target={ob['target_agent']}:{ob['target_session_id']}"
            )
            if ob["last_error"]:
                print(f"    last_error: {ob['last_error']}")
        manual_rows = [ob for ob in outbox if ob["status"] == "manual"]
        if manual_rows:
            print("")
            print("WAKE TEXT (paste manually)")
            for ob in manual_rows:
                print(ob["paste_text"] or "")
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


