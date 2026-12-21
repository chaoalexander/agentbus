from __future__ import annotations

import json
import time
from typing import Any

from .adapters.codex import resolve_codex_bin, send_queue_message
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
    stats = {"sent": 0, "retried": 0, "dead": 0, "warned": 0}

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

        codex_bin, codex_notes = resolve_codex_bin(codex_bin_cfg)

        for ref in rows:
            oid = ref["id"]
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

            payload = json.loads(item["payload_json"])
            if item["target_agent"] != "codex":
                err = f"unsupported wake target agent {item['target_agent']!r}"
                _mark_failure(conn, item, err, ts, project_id, stats)
                continue
            if codex_bin is None:
                err = f"no codex binary supporting `queue --resume` ({'; '.join(codex_notes)})"
                _mark_failure(conn, item, err, ts, project_id, stats)
                continue

            msg = format_wake_message(payload)
            result = send_queue_message(
                codex_bin=codex_bin,
                thread_id=item["target_session_id"],
                message=msg,
                cwd=item["target_cwd"],
            )
            if result.ok:
                conn.execute("BEGIN IMMEDIATE")
                try:
                    cur = conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'sent', sent_at = ?, sending_started_at = NULL, last_error = ?
                        WHERE id = ? AND status = 'sending'
                        """,
                        (ts, result.resume_warning, oid),
                    )
                    if cur.rowcount == 1:
                        conn.execute(
                            """
                            UPDATE runs
                            SET last_wake_warning = ?, updated_at = ?
                            WHERE run_id = ?
                            """,
                            (result.resume_warning, ts, item["run_id"]),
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
                                "resume_warning": result.resume_warning,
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
                    if result.resume_warning:
                        stats["warned"] += 1
                        notify(
                            f"agentbus [{project_id}] wake warning",
                            f"{item['run_id']}: queued to codex but resume warned ({result.resume_warning[:120]})",
                        )
            else:
                _mark_failure(conn, item, result.error or "codex queue failed", ts, project_id, stats)
        return stats
    finally:
        conn.close()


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
