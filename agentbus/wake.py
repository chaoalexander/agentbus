from __future__ import annotations

import json
import time
from typing import Any

from .adapters.codex import resolve_codex_bin, send_queue_message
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
        conn.execute(
            """
            UPDATE outbox
            SET status = 'pending', next_retry_at = ?, sending_started_at = NULL
            WHERE status = 'sending' AND sending_started_at IS NOT NULL AND sending_started_at <= ?
            """,
            (ts, ts - STALE_SENDING_S),
        )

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
                run_row = conn.execute(
                    "SELECT planner_grace_s FROM runs WHERE run_id = ?", (item["run_id"],)
                ).fetchone()
                grace = int(run_row["planner_grace_s"]) if run_row else 600
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    "UPDATE outbox SET status = 'sent', sent_at = ?, sending_started_at = NULL, last_error = ? WHERE id = ?",
                    (ts, result.resume_warning, oid),
                )
                conn.execute(
                    """
                    UPDATE runs
                    SET waiting_planner = 1,
                        planner_due_at = ?,
                        planner_notified = 0,
                        last_wake_warning = ?,
                        updated_at = ?
                    WHERE run_id = ?
                    """,
                    (ts + grace, result.resume_warning, ts, item["run_id"]),
                )
                conn.execute("COMMIT")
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
    if item["attempts"] >= item["max_attempts"]:
        conn.execute(
            "UPDATE outbox SET status = 'dead', sending_started_at = NULL, last_error = ? WHERE id = ?",
            (error_text[:500], item["id"]),
        )
        stats["dead"] += 1
        notify(
            f"agentbus [{project_id}] WAKE FAILED",
            f"{item['run_id']}/{item['attempt_id']}: outbox dead after {item['attempts']} tries ({error_text[:100]})",
        )
    else:
        nxt = ts + _backoff_s(item["attempts"])
        conn.execute(
            "UPDATE outbox SET status = 'pending', sending_started_at = NULL, next_retry_at = ?, last_error = ? WHERE id = ?",
            (nxt, error_text[:500], item["id"]),
        )
        stats["retried"] += 1
