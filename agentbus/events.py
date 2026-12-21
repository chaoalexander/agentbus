from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

TERMINAL_ATTEMPT_STATES = frozenset(
    {"succeeded", "failed", "blocked", "gate_failed", "timeout", "orphaned", "cancelled", "superseded"}
)
TERMINAL_RUN_STATES = frozenset(
    {"succeeded", "failed", "blocked", "gate_failed", "timeout", "orphaned", "cancelled"}
)
ACTIVE_RUN_STATES = frozenset({"queued", "running", "verifying"})


def log_event(
    conn: sqlite3.Connection,
    *,
    kind: str,
    run_id: str | None = None,
    attempt_id: str | None = None,
    actor: str = "agentbus",
    data: dict[str, Any] | None = None,
    ts: int | None = None,
) -> int:
    """
    Append one event to the per-project causal event log.

    Callers that mutate runs/attempts/outbox must call this inside the same
    transaction so state and causal history commit atomically.
    """
    payload = json.dumps(data or {}, ensure_ascii=False, sort_keys=True)
    cur = conn.execute(
        "INSERT INTO events (run_id, attempt_id, ts, actor, kind, data_json) VALUES (?, ?, ?, ?, ?, ?)",
        (run_id, attempt_id, int(time.time()) if ts is None else int(ts), actor, kind, payload),
    )
    return int(cur.lastrowid)


def derive_run_status(
    conn: sqlite3.Connection,
    run_row: sqlite3.Row | dict[str, Any],
    *,
    now: int | None = None,
) -> dict[str, Any]:
    """
    Compute the user-facing run view (WAITING_PLANNER / STALLED / queue expiry /
    outbox state) from durable rows + the event log instead of mutable
    denormalized flags.

    WAITING_PLANNER means: the active attempt's terminal wake (`wake_planner`)
    was delivered, and the same caller session has not performed a planner
    activity (dispatch) since that delivery. STALLED means WAITING_PLANNER has
    exceeded planner_grace_s without planner activity.
    """
    ts = int(time.time()) if now is None else int(now)
    run = dict(run_row)
    run_id = run["run_id"]
    active_attempt_id = run.get("active_attempt_id")
    attempt = (
        conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (active_attempt_id,)).fetchone()
        if active_attempt_id
        else None
    )

    dead_out = int(
        conn.execute(
            "SELECT COUNT(*) AS c FROM outbox WHERE run_id = ? AND status = 'dead'", (run_id,)
        ).fetchone()["c"]
    )
    manual_out = int(
        conn.execute(
            "SELECT COUNT(*) AS c FROM outbox WHERE run_id = ? AND status = 'manual'", (run_id,)
        ).fetchone()["c"]
    )
    pending_out = int(
        conn.execute(
            "SELECT COUNT(*) AS c FROM outbox WHERE run_id = ? AND status IN ('pending', 'sending')",
            (run_id,),
        ).fetchone()["c"]
    )

    acc_ev = conn.execute(
        "SELECT id, attempt_id, ts, actor, kind, data_json FROM events "
        "WHERE run_id = ? AND kind IN ('run_accepted', 'run_rejected') ORDER BY id DESC LIMIT 1",
        (run_id,),
    ).fetchone()
    acc_data: dict[str, Any] = {}
    if acc_ev is not None:
        try:
            loaded = json.loads(acc_ev["data_json"] or "{}")
            acc_data = loaded if isinstance(loaded, dict) else {}
        except (TypeError, json.JSONDecodeError):
            acc_data = {}
    acceptance: str | None = None
    acceptance_reason: str | None = None
    acceptance_note: str | None = None
    acceptance_at: int | None = None
    acceptance_applicable = (
        run.get("state") in TERMINAL_RUN_STATES and run.get("state") != "cancelled"
    )
    if acceptance_applicable:
        if acc_ev is not None and attempt is not None and acc_ev["attempt_id"] == attempt["attempt_id"]:
            acceptance = "accepted" if acc_ev["kind"] == "run_accepted" else "rejected"
            acceptance_reason = acc_data.get("reason")
            acceptance_note = acc_data.get("note")
            acceptance_at = int(acc_ev["ts"])
        else:
            acceptance = "unaccepted"

    waiting_planner = False
    waiting_consume = False
    wake_unconsumed = False
    stalled = False
    stalled_alerted = False
    wake_delivered_at: int | None = None
    wake_dispatched_at: int | None = None
    consume_due_at: int | None = None
    consumed_at: int | None = None
    planner_due_at: int | None = None
    wake_id: str | None = None
    wake_thread_id: str | None = None

    if attempt is not None and run.get("state") != "cancelled":
        wake_row = conn.execute(
            """
            SELECT * FROM outbox
            WHERE run_id = ? AND attempt_id = ? AND event_type = 'wake_planner'
            ORDER BY id DESC LIMIT 1
            """,
            (run_id, attempt["attempt_id"]),
        ).fetchone()
        if wake_row is not None:
            status = wake_row["status"]
            wake_id = wake_row["wake_id"]
            wake_thread_id = wake_row["target_session_id"]
            if status in ("consumed", "sent"):
                consumed_at = wake_row["consumed_at"] or wake_row["sent_at"]
                wake_dispatched_at = wake_row["wake_dispatched_at"] or wake_row["sent_at"]
                consume_due_at = wake_row["consume_due_at"]
                wake_delivered_at = consumed_at
                consumed_ev = conn.execute(
                    "SELECT id FROM events WHERE run_id = ? AND attempt_id = ? AND kind = 'wake_consumed' "
                    "ORDER BY id DESC LIMIT 1",
                    (run_id, attempt["attempt_id"]),
                ).fetchone()
                if consumed_ev is None:
                    consumed_ev = conn.execute(
                        "SELECT id FROM events WHERE run_id = ? AND attempt_id = ? AND kind = 'outbox_sent' "
                        "ORDER BY id DESC LIMIT 1",
                        (run_id, attempt["attempt_id"]),
                    ).fetchone()
                consumed_id = int(consumed_ev["id"]) if consumed_ev is not None else 0
                caller_ident = f"{run['caller_agent']}:{run['caller_session_id']}"
                activity = conn.execute(
                    "SELECT id FROM events WHERE kind = 'planner_activity' AND actor = ? ORDER BY id DESC LIMIT 1",
                    (caller_ident,),
                ).fetchone()
                cleared_by_activity = activity is not None and int(activity["id"]) > consumed_id
                cleared_by_ack = (
                    acc_ev is not None and acc_ev["attempt_id"] == attempt["attempt_id"]
                )
                if not cleared_by_activity and not cleared_by_ack:
                    waiting_planner = True
                    if consumed_at is None:
                        consumed_at = int(run.get("updated_at") or 0)
                    planner_due_at = int(consumed_at) + int(run["planner_grace_s"])
                    stalled = ts >= planner_due_at
                    alert = conn.execute(
                        """
                        SELECT 1 FROM events
                        WHERE run_id = ? AND attempt_id = ? AND kind = 'stalled_alert'
                        LIMIT 1
                        """,
                        (run_id, attempt["attempt_id"]),
                    ).fetchone()
                    stalled_alerted = alert is not None
            elif status == "dispatched":
                wake_dispatched_at = wake_row["wake_dispatched_at"] or wake_row["sent_at"] or wake_row["created_at"]
                consume_due_at = wake_row["consume_due_at"] or (int(wake_dispatched_at) + 90)
                consumed_at = None
                if ts >= int(consume_due_at):
                    wake_unconsumed = True
                else:
                    waiting_consume = True
            elif status == "unconsumed":
                wake_dispatched_at = wake_row["wake_dispatched_at"] or wake_row["sent_at"] or wake_row["created_at"]
                consume_due_at = wake_row["consume_due_at"] or (int(wake_dispatched_at) + 90)
                consumed_at = None
                wake_unconsumed = True

    queue_expired = bool(
        attempt is not None
        and run.get("state") == "queued"
        and attempt["status"] == "queued"
        and not attempt["wake_enqueued"]
        and attempt["queued_until"] is not None
        and int(attempt["queued_until"]) <= ts
    )

    flags: list[str] = []
    if stalled:
        flags.append("STALLED")
    elif waiting_planner:
        flags.append("WAITING_PLANNER")
    elif wake_unconsumed:
        flags.append("WAKE_UNCONSUMED")
    elif waiting_consume:
        flags.append("WAITING_CONSUME")
    if queue_expired:
        flags.append("QUEUE_EXPIRED")
    if dead_out > 0:
        flags.append("DEAD_OUTBOX")
    elif manual_out > 0:
        flags.append("MANUAL_WAKE")
    elif pending_out > 0:
        flags.append("OUTBOX_PENDING")

    return {
        "flags": flags,
        "waiting_planner": waiting_planner,
        "waiting_consume": waiting_consume,
        "wake_unconsumed": wake_unconsumed,
        "stalled": stalled,
        "stalled_alerted": stalled_alerted,
        "wake_id": wake_id,
        "wake_thread_id": wake_thread_id,
        "wake_dispatched_at": wake_dispatched_at,
        "consume_due_at": consume_due_at,
        "consumed_at": consumed_at,
        "wake_delivered_at": wake_delivered_at,
        "planner_due_at": planner_due_at,
        "queue_expired": queue_expired,
        "dead_outbox": dead_out,
        "manual_outbox": manual_out,
        "pending_outbox": pending_out,
        "acceptance": acceptance,
        "acceptance_reason": acceptance_reason,
        "acceptance_note": acceptance_note,
        "acceptance_at": acceptance_at,
    }
