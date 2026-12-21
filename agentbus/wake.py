from __future__ import annotations

import json
import sys
import time
from typing import Any

from .adapters import dsh_host
from .adapters.codex import SendResult, codex_wake_consumer, resolve_codex_bin, send_with_adapter
from .agents import AgentsConfigError, load_agents_config
from .events import log_event
from .notify import notify
from .store import connect_bus

STALE_SENDING_S = 60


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
        lines.append("next_action:")
        for act in actions:
            lines.append(f"  - {act}")
    return "\n".join(lines)


def _backoff_s(attempts: int) -> int:
    return min(300, 10 * (2 ** max(0, attempts - 1)))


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


def drain_outbox_for_project(
    project_id: str,
    codex_bin_cfg: str | None = None,
    *,
    now: int | None = None,
    limit: int = 20,
) -> dict[str, int]:
    """
    Opportunistically flush pending outbox rows OUTSIDE any DB transaction.
    Delivery semantics are explicitly at-least-once; wake messages carry wake_id + run/attempt dedupe keys.
    """
    ts = int(time.time()) if now is None else now
    stats = {"sent": 0, "retried": 0, "dead": 0, "warned": 0, "info": 0, "manual": 0}

    conn = connect_bus(project_id)
    try:
        # Recover rows stuck in 'sending' if a previous sender crashed mid-delivery.
        _recover_stale_sending(conn, ts, project_id)

        rows = conn.execute(
            """
            SELECT id FROM outbox
            WHERE status = 'pending' AND next_retry_at <= ?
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
                    # Degrade: no send adapter declared for this agent. Never sit
                    # pending/dead silently; mark manual, notify, print pasteable text.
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
                WHERE id = ? AND status = 'pending' AND next_retry_at <= ?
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
                result = send_with_adapter(
                    adapter,
                    codex_bin=codex_bin,
                    session_id=item["target_session_id"],
                    message=msg,
                    cwd=item["target_cwd"],
                    context=payload,
                )
            elif adapter.kind == "dsh-host":
                host_res = dsh_host.send_prompt(item["target_session_id"], msg)
                if not host_res.ok:
                    # Host delivery is best-effort: downgrade to manual paste text.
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
                resume_level: str | None = None
                wake_consumer: str | None = None
                if resume_warning:
                    wake_consumer = codex_wake_consumer()
                    resume_level = "info" if wake_consumer else "warn"
                warn_text = resume_warning if resume_level == "warn" else None
                info_text = resume_warning if resume_level == "info" else None
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'sent', sent_at = ?, sending_started_at = NULL, last_error = ?
                        WHERE id = ? AND status = 'sending'
                        """,
                        (ts, resume_warning, oid),
                    )
                    if cur.rowcount == 1:
                        conn.execute(
                            """
                            UPDATE runs
                            SET last_wake_warning = ?, last_wake_info = ?, updated_at = ?
                            WHERE run_id = ?
                            """,
                            (warn_text, info_text, ts, item["run_id"]),
                        )
                        log_event(
                            conn,
                            kind="outbox_sent",
                            run_id=item["run_id"],
                            attempt_id=item["attempt_id"],
                            actor="wake",
                            data={
                                "wake_id": item["wake_id"],
                                "event_type": item["event_type"],
                                "attempts": int(item["attempts"]),
                                "resume_warning": resume_warning,
                                "resume_level": resume_level,
                                "wake_consumer": wake_consumer,
                                "target_agent": item["target_agent"],
                                "target_session_id": item["target_session_id"],
                            },
                            ts=ts,
                        )
                    conn.execute("COMMIT")
                except Exception:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                    raise
                if cur.rowcount == 1:
                    stats["sent"] += 1
                    if resume_level == "warn":
                        stats["warned"] += 1
                        notify(
                            f"agentbus [{project_id}] wake warning",
                            f"{item['run_id']}: queued to codex but resume warned ({str(resume_warning)[:120]})",
                        )
                    elif resume_level == "info":
                        stats["info"] += 1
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
            "WHERE id = ? AND status = 'pending'",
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
        f"agentbus [{project_id}] MANUAL WAKE",
        f"{item['run_id']}/{item['attempt_id']}: {reason[:140]}; paste wake text into the planner session",
    )
    print(
        f"\n[agentbus] manual wake required for {item['run_id']} ({reason})\n{manual_text}\n",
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
            f"agentbus [{project_id}] WAKE FAILED",
            f"{item['run_id']}/{item['attempt_id']}: outbox dead after {fresh['attempts']} tries ({error_text[:100]})",
        )
