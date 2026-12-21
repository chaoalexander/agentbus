from __future__ import annotations

import json
import sys
import time
from typing import Any

from .adapters import dsh_host
from .adapters.codex import (
    SendResult,
    capture_dispatch_baseline,
    check_wake_consumption,
    finalize_dispatch_meta,
    resolve_codex_bin,
    send_with_adapter,
)
from .agents import AgentsConfigError, load_agents_config
from .events import log_event
from .i18n import t
from .notify import notify
from .store import connect_bus

STALE_SENDING_S = 60
CONSUME_DUE_S = 90
UNCONSUMED_RETRY_S = 300


def format_wake_message(payload: dict[str, Any]) -> str:
    lines = [
        f"[ACTION_REQUIRED] agentbus run={payload['run_id']} attempt={payload['attempt_id']} status={payload['status']}",
        f"delivery=at-least-once wake_id={payload['wake_id']} dedupe_key={payload['dedupe_key']} (if already handled, ignore)",
        f"project={payload['project_id']} failure_class={payload.get('failure_class') or 'none'} "
        f"retryable={str(bool(payload.get('retryable'))).lower()} auto_retries={payload.get('auto_retries', '0/0')}",
    ]
    if payload.get("commit_sha"):
        lines.append(f"commit={payload['commit_sha']}")
    if payload.get("start_head_sha") or payload.get("end_head_sha"):
        lines.append(
            f"git=HEAD {payload.get('start_head_sha') or '?'}->{payload.get('end_head_sha') or '?'} "
            f"dirty {payload.get('start_dirty_count') if payload.get('start_dirty_count') is not None else '?'}"
            f"->{payload.get('end_dirty_count') if payload.get('end_dirty_count') is not None else '?'}"
        )
    if payload.get("summary"):
        lines.append(f"summary: {payload['summary']}")
    if payload.get("evidence_path"):
        lines.append(f"evidence: {payload['evidence_path']}")
    if payload.get("extra_notes"):
        lines.append(f"notes: {payload['extra_notes']}")
    actions = payload.get("next_actions") or []
    if actions:
        lines.append("next_action (RUN exactly one of these commands to close the loop; prose-only replies do not clear WAITING_PLANNER):")
        for act in actions:
            lines.append(f"  - {act}")
    return "\n".join(lines)


def _backoff_s(attempts: int) -> int:
    return min(300, 10 * (2 ** max(0, attempts - 1)))


def _dispatch_meta(ob: Any) -> dict[str, Any]:
    raw = ob["dispatch_meta_json"] if "dispatch_meta_json" in ob.keys() else None
    if not raw:
        return {}
    try:
        loaded = json.loads(raw)
        return loaded if isinstance(loaded, dict) else {}
    except (TypeError, json.JSONDecodeError):
        return {}


def _recover_stale_sending(conn, ts: int, project_id: str) -> None:
    stale_cutoff = ts - STALE_SENDING_S
    stale_rows = conn.execute(
        """
        SELECT * FROM outbox
        WHERE status = 'sending' AND sending_started_at IS NOT NULL AND sending_started_at <= ?
        """,
        (stale_cutoff,),
    ).fetchall()
    if not stale_rows:
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        for ob in stale_rows:
            cur = conn.execute(
                """
                UPDATE outbox
                SET status = 'pending', next_retry_at = ?, sending_started_at = NULL
                WHERE id = ? AND status = 'sending'
                """,
                (ts, ob["id"]),
            )
            if cur.rowcount == 1:
                log_event(
                    conn,
                    kind="outbox_recovered",
                    run_id=ob["run_id"],
                    attempt_id=ob["attempt_id"],
                    actor="wake",
                    data={
                        "wake_id": ob["wake_id"],
                        "sending_started_at": ob["sending_started_at"],
                        "stale_after_s": STALE_SENDING_S,
                    },
                    ts=ts,
                )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def _reconcile_wake_state_conn(conn, project_id: str, ts: int) -> dict[str, int]:
    """Measure dispatched wakes locally and transition consumed / consumed_weak / unconsumed."""
    stats = {"consumed": 0, "consumed_weak": 0, "unconsumed": 0}
    rows = conn.execute(
        "SELECT * FROM outbox WHERE status IN ('dispatched', 'unconsumed', 'consumed_weak') ORDER BY id ASC"
    ).fetchall()
    for ob in rows:
        meta = _dispatch_meta(ob)
        adapter_kind = str(meta.get("adapter_kind") or "codex-queue")
        if adapter_kind == "dsh-host":
            ev = dsh_host.check_turn_started(ob["target_session_id"], meta.get("host_baseline"))
            strong = bool(ev.get("strong"))
            weak = False
            evidence = ev.get("evidence")
            strength = "strong" if strong else None
        else:
            ev = check_wake_consumption(
                thread_id=ob["target_session_id"],
                wake_id=ob["wake_id"],
                dispatch_meta=meta,
            )
            strong = bool(ev.get("strong"))
            weak = bool(ev.get("weak"))
            evidence = ev.get("evidence")
            strength = ev.get("strength")
        details = {
            k: v
            for k, v in ev.items()
            if k not in ("strong", "weak", "strength", "evidence")
        }

        if strong:
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'consumed', consumed_at = ?, sent_at = COALESCE(sent_at, ?),
                        wake_evidence = ?, wake_evidence_strength = 'strong', wake_evidence_at = ?,
                        sending_started_at = NULL, last_error = COALESCE(last_error, NULL)
                    WHERE id = ? AND status IN ('dispatched', 'unconsumed', 'consumed_weak')
                    """,
                    (ts, ts, evidence, ts, ob["id"]),
                )
                if cur.rowcount == 1:
                    log_event(
                        conn,
                        kind="wake_consumed",
                        run_id=ob["run_id"],
                        attempt_id=ob["attempt_id"],
                        actor="wake",
                        data={
                            "wake_id": ob["wake_id"],
                            "thread_id": ob["target_session_id"],
                            "adapter_kind": adapter_kind,
                            "evidence": evidence,
                            "strength": "strong",
                            "previous_status": ob["status"],
                            "wake_dispatched_at": ob["wake_dispatched_at"],
                            "consume_due_at": ob["consume_due_at"],
                            "consumed_at": ts,
                            **details,
                        },
                        ts=ts,
                    )
                    conn.execute("COMMIT")
                    stats["consumed"] += 1
                else:
                    conn.execute("ROLLBACK")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            continue

        if weak:
            if ob["status"] == "consumed_weak":
                continue
            conn.execute("BEGIN IMMEDIATE")
            try:
                cur = conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'consumed_weak', consumed_at = NULL, next_retry_at = ?,
                        wake_evidence = ?, wake_evidence_strength = 'weak', wake_evidence_at = ?,
                        sending_started_at = NULL
                    WHERE id = ? AND status IN ('dispatched', 'unconsumed')
                    """,
                    (ts, evidence, ts, ob["id"]),
                )
                if cur.rowcount == 1:
                    log_event(
                        conn,
                        kind="wake_consumed_weak",
                        run_id=ob["run_id"],
                        attempt_id=ob["attempt_id"],
                        actor="wake",
                        data={
                            "wake_id": ob["wake_id"],
                            "thread_id": ob["target_session_id"],
                            "adapter_kind": adapter_kind,
                            "evidence": evidence,
                            "strength": "weak",
                            "previous_status": ob["status"],
                            "wake_dispatched_at": ob["wake_dispatched_at"],
                            "consume_due_at": ob["consume_due_at"],
                            "wake_evidence_at": ts,
                            **details,
                        },
                        ts=ts,
                    )
                    conn.execute("COMMIT")
                    stats["consumed_weak"] += 1
                else:
                    conn.execute("ROLLBACK")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
            continue

        if ob["status"] == "consumed_weak":
            continue
        due = ob["consume_due_at"]
        if ob["status"] == "dispatched" and due is not None and int(due) <= ts:
            retry_at = ts + UNCONSUMED_RETRY_S
            conn.execute("BEGIN IMMEDIATE")
            try:
                fresh = conn.execute("SELECT * FROM outbox WHERE id = ?", (ob["id"],)).fetchone()
                if (
                    fresh is None
                    or fresh["status"] != "dispatched"
                    or fresh["consume_due_at"] is None
                    or int(fresh["consume_due_at"]) > ts
                ):
                    conn.execute("ROLLBACK")
                    continue
                prior = conn.execute(
                    "SELECT 1 FROM events WHERE kind = 'wake_unconsumed' AND run_id = ? AND attempt_id = ? "
                    "AND data_json LIKE ? LIMIT 1",
                    (ob["run_id"], ob["attempt_id"], f'%{ob["wake_id"]}%'),
                ).fetchone()
                cur = conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'unconsumed', next_retry_at = ?,
                        unconsumed_notified_at = COALESCE(unconsumed_notified_at, ?)
                    WHERE id = ? AND status = 'dispatched'
                    """,
                    (retry_at, ts, ob["id"]),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    continue
                log_event(
                    conn,
                    kind="wake_unconsumed",
                    run_id=ob["run_id"],
                    attempt_id=ob["attempt_id"],
                    actor="wake",
                    data={
                        "wake_id": ob["wake_id"],
                        "thread_id": ob["target_session_id"],
                        "adapter_kind": adapter_kind,
                        "wake_dispatched_at": ob["wake_dispatched_at"],
                        "consume_due_at": due,
                        "evidence": evidence,
                        "strength": strength,
                        "retry_at": retry_at,
                        **details,
                    },
                    ts=ts,
                )
                conn.execute("COMMIT")
                stats["unconsumed"] += 1
                if prior is None:
                    notify(
                        t("notify.wake_unconsumed.title", project=project_id),
                        t(
                            "notify.wake_unconsumed.body",
                            run_id=ob["run_id"],
                            thread=ob["target_session_id"],
                            wake_id=ob["wake_id"],
                        ),
                    )
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
    return stats


def reconcile_wake_state(
    project_id: str,
    *,
    now: int | None = None,
) -> dict[str, int]:
    """Zero-quota local check of dispatch clocks; transitions consumed/unconsumed."""
    ts = int(time.time()) if now is None else now
    conn = connect_bus(project_id)
    try:
        return _reconcile_wake_state_conn(conn, project_id, ts)
    finally:
        conn.close()


def drain_outbox_for_project(
    project_id: str,
    codex_bin_cfg: str | None = None,
    *,
    now: int | None = None,
    limit: int = 20,
) -> dict[str, int]:
    """
    Opportunistically flush pending / retryable unconsumed outbox rows OUTSIDE any
    DB transaction, then measure consumption evidence for dispatched wakes.

    `codex queue` exiting 0 only means the message entered the queue. A wake is
    `consumed` only when local evidence proves it (queued row gone or rollout
    mtime/size advanced). Otherwise it becomes unconsumed and stays retryable.
    """
    ts = int(time.time()) if now is None else now
    stats = {
        "dispatched": 0,
        "consumed": 0,
        "consumed_weak": 0,
        "unconsumed": 0,
        "retried": 0,
        "dead": 0,
        "manual": 0,
    }

    conn = connect_bus(project_id)
    try:
        _recover_stale_sending(conn, ts, project_id)
        rec = _reconcile_wake_state_conn(conn, project_id, ts)
        stats["consumed"] += rec["consumed"]
        stats["consumed_weak"] += rec.get("consumed_weak", 0)
        stats["unconsumed"] += rec["unconsumed"]

        rows = conn.execute(
            """
            SELECT id FROM outbox
            WHERE status IN ('pending', 'unconsumed') AND next_retry_at <= ?
            ORDER BY id ASC
            LIMIT ?
            """,
            (ts, limit),
        ).fetchall()
        if not rows:
            return stats

        agents_cfg = None
        agents_err: str | None = None
        try:
            agents_cfg = load_agents_config()
        except AgentsConfigError as exc:
            agents_err = str(exc)
        codex_bin_cache: dict[str, tuple[str | None, list[str]]] = {}

        for ref in rows:
            oid = ref["id"]
            item = conn.execute("SELECT * FROM outbox WHERE id = ?", (oid,)).fetchone()
            if item is None:
                continue

            adapter = None
            if agents_cfg is not None:
                agent_spec = agents_cfg.get(item["target_agent"])
                adapter = agent_spec.send if agent_spec is not None else None
                if adapter is None:
                    _mark_manual(
                        conn,
                        item,
                        f"no send adapter for agent '{item['target_agent']}' in {agents_cfg.source}; "
                        "paste the wake message manually into that session",
                        ts,
                        project_id,
                        stats,
                    )
                    continue

            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE outbox
                SET status = 'sending',
                    attempts = attempts + 1,
                    sending_started_at = ?
                WHERE id = ? AND status IN ('pending', 'unconsumed') AND next_retry_at <= ?
                """,
                (ts, oid, ts),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                continue
            item = conn.execute("SELECT * FROM outbox WHERE id = ?", (oid,)).fetchone()
            conn.execute("COMMIT")

            if agents_err is not None or agents_cfg is None or adapter is None:
                _mark_failure(
                    conn,
                    item,
                    f"agents config invalid: {agents_err or 'unknown error'}",
                    ts,
                    project_id,
                    stats,
                )
                continue

            payload = json.loads(item["payload_json"])
            msg = format_wake_message(payload)
            host_baseline: dict[str, Any] | None = None
            if adapter.kind == "codex-queue":
                if item["target_agent"] not in codex_bin_cache:
                    codex_bin_cache[item["target_agent"]] = resolve_codex_bin(
                        codex_bin_cfg, adapter, base_dir=agents_cfg.base_dir
                    )
                codex_bin, codex_notes = codex_bin_cache[item["target_agent"]]
                if codex_bin is None:
                    _mark_failure(
                        conn,
                        item,
                        f"no codex binary implementing the declared send adapter ({'; '.join(codex_notes)})",
                        ts,
                        project_id,
                        stats,
                    )
                    continue
                baseline = capture_dispatch_baseline(item["target_session_id"])
                result = send_with_adapter(
                    adapter,
                    codex_bin=codex_bin,
                    session_id=item["target_session_id"],
                    message=msg,
                    cwd=item["target_cwd"],
                    context=payload,
                )
            elif adapter.kind == "dsh-host":
                host_baseline = dsh_host.capture_baseline(item["target_session_id"])
                host_res = dsh_host.send_prompt(item["target_session_id"], msg)
                if not host_res.ok:
                    _mark_manual(
                        conn,
                        item,
                        f"dsh-host delivery failed for agent '{item['target_agent']}' "
                        f"({host_res.kind}: {host_res.detail[:160]}); paste the wake message manually",
                        ts,
                        project_id,
                        stats,
                        fallback_text=host_res.fallback_text or None,
                    )
                    continue
                result = SendResult(ok=True, exit_code=0, stdout="", stderr="")
                baseline = None
            else:
                _mark_failure(
                    conn,
                    item,
                    f"unsupported send adapter kind {adapter.kind!r} for agent {item['target_agent']!r}",
                    ts,
                    project_id,
                    stats,
                )
                continue

            if result.ok:
                resume_warning = result.resume_warning
                due_at = ts + CONSUME_DUE_S
                if adapter.kind == "codex-queue":
                    meta = finalize_dispatch_meta(
                        baseline or {},
                        thread_id=item["target_session_id"],
                        wake_id=item["wake_id"],
                    )
                    meta["adapter_kind"] = "codex-queue"
                    event_data: dict[str, Any] = {
                        "wake_id": item["wake_id"],
                        "event_type": item["event_type"],
                        "attempts": int(item["attempts"]),
                        "thread_id": item["target_session_id"],
                        "adapter_kind": "codex-queue",
                        "wake_dispatched_at": ts,
                        "consume_due_at": due_at,
                        "resume_warning": resume_warning,
                        "queued_row_present_at_dispatch": meta.get("queued_row_present_at_dispatch"),
                        "rollout_baseline": meta.get("rollout"),
                    }
                elif adapter.kind == "dsh-host":
                    meta = {
                        "adapter_kind": "dsh-host",
                        "host_baseline": host_baseline,
                        "host_accepted": True,
                    }
                    event_data = {
                        "wake_id": item["wake_id"],
                        "event_type": item["event_type"],
                        "attempts": int(item["attempts"]),
                        "thread_id": item["target_session_id"],
                        "adapter_kind": "dsh-host",
                        "dispatch_evidence": "host_accepted_not_consumed",
                        "host_accepted": True,
                        "host_baseline": host_baseline,
                        "wake_dispatched_at": ts,
                        "consume_due_at": due_at,
                    }
                else:
                    meta = {"adapter_kind": adapter.kind}
                    event_data = {
                        "wake_id": item["wake_id"],
                        "event_type": item["event_type"],
                        "attempts": int(item["attempts"]),
                        "thread_id": item["target_session_id"],
                        "adapter_kind": adapter.kind,
                        "wake_dispatched_at": ts,
                        "consume_due_at": due_at,
                    }
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'dispatched',
                            wake_dispatched_at = ?,
                            consume_due_at = ?,
                            consumed_at = NULL,
                            wake_evidence = NULL,
                            wake_evidence_strength = NULL,
                            wake_evidence_at = NULL,
                            dispatch_meta_json = ?,
                            unconsumed_notified_at = NULL,
                            sending_started_at = NULL,
                            sent_at = NULL,
                            next_retry_at = ?,
                            last_error = ?
                        WHERE id = ? AND status = 'sending'
                        """,
                        (
                            ts,
                            due_at,
                            json.dumps(meta, ensure_ascii=False, sort_keys=True),
                            due_at,
                            resume_warning,
                            oid,
                        ),
                    )
                    if cur.rowcount == 1:
                        if adapter.kind == "codex-queue":
                            conn.execute(
                                "UPDATE runs SET last_wake_warning = ?, last_wake_info = NULL, updated_at = ? WHERE run_id = ?",
                                (resume_warning, ts, item["run_id"]),
                            )
                        log_event(
                            conn,
                            kind="wake_dispatched",
                            run_id=item["run_id"],
                            attempt_id=item["attempt_id"],
                            actor="wake",
                            data=event_data,
                            ts=ts,
                        )
                    conn.execute("COMMIT")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if cur.rowcount == 1:
                    stats["dispatched"] += 1
            else:
                _mark_failure(conn, item, result.error or "codex queue failed", ts, project_id, stats)
        return stats
    finally:
        conn.close()


def _mark_manual(
    conn,
    item,
    reason: str,
    ts: int,
    project_id: str,
    stats: dict[str, int],
    *,
    fallback_text: str | None = None,
) -> None:
    """Degrade a wake that cannot be delivered automatically (no adapter or host failure)."""
    manual_text = ""
    conn.execute("BEGIN IMMEDIATE")
    try:
        cur = conn.execute(
            "UPDATE outbox SET status = 'manual', sending_started_at = NULL, last_error = ? "
            "WHERE id = ? AND status IN ('pending', 'unconsumed')",
            (reason[:500], item["id"]),
        )
        if cur.rowcount == 1:
            payload = json.loads(item["payload_json"])
            manual_text = fallback_text or format_wake_message(payload)
            log_event(
                conn,
                kind="outbox_manual",
                run_id=item["run_id"],
                attempt_id=item["attempt_id"],
                actor="wake",
                data={
                    "wake_id": item["wake_id"],
                    "event_type": item["event_type"],
                    "target_agent": item["target_agent"],
                    "target_session_id": item["target_session_id"],
                    "reason": reason,
                    "dedupe_key": payload.get("dedupe_key"),
                },
                ts=ts,
            )
            conn.execute("COMMIT")
        else:
            conn.execute("ROLLBACK")
            return
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    stats["manual"] += 1
    notify(
        t("notify.manual.title", project=project_id),
        t(
            "notify.manual.body",
            run_id=item["run_id"],
            attempt_id=item["attempt_id"],
            reason=reason[:140],
        ),
    )
    print(
        t("wake.manual_stderr", run_id=item["run_id"], reason=reason, text=manual_text),
        file=sys.stderr,
    )


def _mark_failure(conn, item, error_text: str, ts: int, project_id: str, stats: dict[str, int]) -> None:
    dead = False
    conn.execute("BEGIN IMMEDIATE")
    try:
        fresh = conn.execute(
            "SELECT attempts, max_attempts, status FROM outbox WHERE id = ?", (item["id"],)
        ).fetchone()
        if fresh is None or fresh["status"] != "sending":
            conn.execute("ROLLBACK")
            return
        attempts = int(fresh["attempts"])
        max_attempts = int(fresh["max_attempts"])
        if attempts >= max_attempts:
            conn.execute(
                "UPDATE outbox SET status = 'dead', sending_started_at = NULL, last_error = ? WHERE id = ?",
                (error_text[:500], item["id"]),
            )
            log_event(
                conn,
                kind="outbox_dead",
                run_id=item["run_id"],
                attempt_id=item["attempt_id"],
                actor="wake",
                data={
                    "wake_id": item["wake_id"],
                    "event_type": item["event_type"],
                    "attempts": attempts,
                    "max_attempts": max_attempts,
                    "last_error": error_text[:500],
                },
                ts=ts,
            )
            conn.execute("COMMIT")
            stats["dead"] += 1
            dead = True
        else:
            nxt = ts + _backoff_s(attempts)
            conn.execute(
                """
                UPDATE outbox
                SET status = 'pending', sending_started_at = NULL, next_retry_at = ?, last_error = ?
                WHERE id = ?
                """,
                (nxt, error_text[:500], item["id"]),
            )
            log_event(
                conn,
                kind="outbox_retry",
                run_id=item["run_id"],
                attempt_id=item["attempt_id"],
                actor="wake",
                data={
                    "wake_id": item["wake_id"],
                    "event_type": item["event_type"],
                    "attempts": attempts,
                    "max_attempts": max_attempts,
                    "error": error_text[:500],
                    "next_retry_at": nxt,
                },
                ts=ts,
            )
            conn.execute("COMMIT")
            stats["retried"] += 1
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    if dead:
        notify(
            t("notify.wake_failed.title", project=project_id),
            t(
                "notify.wake_failed.body",
                run_id=item["run_id"],
                attempt_id=item["attempt_id"],
                attempts=fresh["attempts"],
                error=error_text[:100],
            ),
        )
