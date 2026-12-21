from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from typing import Any

from .config import project_db_path
from .events import ACTIVE_RUN_STATES, TERMINAL_ATTEMPT_STATES, TERMINAL_RUN_STATES, log_event

ACTIVE_ATTEMPT_STATES = frozenset({"queued", "running", "verifying", "timing_out"})

# Base schema is safe to execute against a v0 database: indexes over columns
# introduced by later migrations live in _POST_MIGRATION_INDEXES instead.
_BUS_SCHEMA = """
CREATE TABLE IF NOT EXISTS counters (
  name  TEXT PRIMARY KEY,
  value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
  run_id            TEXT PRIMARY KEY,
  project_id        TEXT NOT NULL,
  caller_agent      TEXT NOT NULL,
  caller_session_id TEXT NOT NULL,
  caller_cwd        TEXT,
  work_dir          TEXT,
  target_agent      TEXT NOT NULL,
  target_profile    TEXT,
  spawn_transport   TEXT,
  target_model      TEXT,
  target_reasoning_effort TEXT,
  dsh_session_id    TEXT,
  permission_mode   TEXT,
  approval_policy   TEXT,
  prompt_path       TEXT NOT NULL,
  verify_cmd        TEXT,
  verify_timeout_s  INTEGER NOT NULL DEFAULT 600,
  lease_s           INTEGER NOT NULL DEFAULT 1800,
  queue_timeout_s   INTEGER NOT NULL DEFAULT 3600,
  planner_grace_s   INTEGER NOT NULL DEFAULT 600,
  max_auto_retries  INTEGER NOT NULL DEFAULT 1,
  auto_retries_used INTEGER NOT NULL DEFAULT 0,
  state             TEXT NOT NULL,
  active_attempt_id TEXT,
  waiting_planner   INTEGER NOT NULL DEFAULT 0,
  planner_due_at    INTEGER,
  planner_notified  INTEGER NOT NULL DEFAULT 0,
  last_wake_warning TEXT,
  last_wake_info    TEXT,
  parent_run_id     TEXT,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
  attempt_id        TEXT PRIMARY KEY,
  attempt_token     TEXT NOT NULL UNIQUE,
  run_id            TEXT NOT NULL REFERENCES runs(run_id),
  attempt_no        INTEGER NOT NULL,
  dispatch_mode     TEXT NOT NULL,
  worker_agent      TEXT NOT NULL,
  worker_session_id TEXT,
  worker_pid        INTEGER,
  start_head_sha    TEXT,
  start_dirty_count INTEGER,
  start_porcelain   TEXT,
  end_head_sha      TEXT,
  end_dirty_count   INTEGER,
  verify_started    INTEGER NOT NULL DEFAULT 0,
  verify_pid        INTEGER,
  verify_due_at     INTEGER,
  verify_exit_code  INTEGER,
  lease_until       INTEGER,
  status            TEXT NOT NULL,
  failure_class     TEXT,
  retryable         INTEGER NOT NULL DEFAULT 0,
  queued_until      INTEGER,
  claimed_at_ns     INTEGER,
  commit_sha        TEXT,
  summary           TEXT,
  evidence_path     TEXT,
  cmd_path          TEXT,
  stdout_path       TEXT,
  stderr_path       TEXT,
  verify_log_path   TEXT,
  wake_enqueued     INTEGER NOT NULL DEFAULT 0,
  started_at        INTEGER,
  finished_at       INTEGER,
  UNIQUE(run_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS outbox (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  wake_id            TEXT NOT NULL UNIQUE,
  run_id             TEXT NOT NULL REFERENCES runs(run_id),
  attempt_id         TEXT NOT NULL REFERENCES attempts(attempt_id),
  event_type         TEXT NOT NULL,
  target_agent       TEXT NOT NULL,
  target_session_id  TEXT NOT NULL,
  target_cwd         TEXT,
  payload_json       TEXT NOT NULL,
  status             TEXT NOT NULL DEFAULT 'pending',
  attempts           INTEGER NOT NULL DEFAULT 0,
  max_attempts       INTEGER NOT NULL DEFAULT 5,
  next_retry_at      INTEGER NOT NULL,
  sending_started_at INTEGER,
  last_error         TEXT,
  created_at         INTEGER NOT NULL,
  sent_at            INTEGER,
  wake_dispatched_at INTEGER,
  consume_due_at     INTEGER,
  consumed_at        INTEGER,
  dispatch_meta_json TEXT,
  unconsumed_notified_at INTEGER,
  wake_evidence       TEXT,
  wake_evidence_strength TEXT,
  wake_evidence_at    INTEGER,
  UNIQUE(run_id, attempt_id, event_type)
);

CREATE TABLE IF NOT EXISTS events (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id      TEXT,
  attempt_id  TEXT,
  ts          INTEGER NOT NULL,
  actor       TEXT NOT NULL,
  kind        TEXT NOT NULL,
  data_json   TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_attempts_status_lease ON attempts(status, lease_until);
CREATE INDEX IF NOT EXISTS idx_attempts_run ON attempts(run_id);
CREATE INDEX IF NOT EXISTS idx_outbox_status_retry ON outbox(status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_runs_waiting ON runs(waiting_planner, planner_due_at);
CREATE INDEX IF NOT EXISTS idx_events_run ON events(run_id, id);
CREATE INDEX IF NOT EXISTS idx_events_kind_actor ON events(kind, actor, id);
"""

_POST_MIGRATION_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_attempts_status_queue ON attempts(status, queued_until);
"""


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _migrate_bus(conn: sqlite3.Connection) -> None:
    """Idempotent in-place migrations for v0 project databases."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        run_cols = _table_columns(conn, "runs")
        if "queue_timeout_s" not in run_cols:
            conn.execute("ALTER TABLE runs ADD COLUMN queue_timeout_s INTEGER NOT NULL DEFAULT 3600")
        if "last_wake_info" not in run_cols:
            conn.execute("ALTER TABLE runs ADD COLUMN last_wake_info TEXT")
        if "target_reasoning_effort" not in run_cols:
            conn.execute("ALTER TABLE runs ADD COLUMN target_reasoning_effort TEXT")
        if "work_dir" not in run_cols:
            conn.execute("ALTER TABLE runs ADD COLUMN work_dir TEXT")
        if "spawn_transport" not in run_cols:
            conn.execute("ALTER TABLE runs ADD COLUMN spawn_transport TEXT")
        att_cols = _table_columns(conn, "attempts")
        if "queued_until" not in att_cols:
            conn.execute("ALTER TABLE attempts ADD COLUMN queued_until INTEGER")
        if "claimed_at_ns" not in att_cols:
            conn.execute("ALTER TABLE attempts ADD COLUMN claimed_at_ns INTEGER")
        if "start_porcelain" not in att_cols:
            conn.execute("ALTER TABLE attempts ADD COLUMN start_porcelain TEXT")
        ob_cols = _table_columns(conn, "outbox")
        for col in (
            "wake_dispatched_at",
            "consume_due_at",
            "consumed_at",
            "dispatch_meta_json",
            "unconsumed_notified_at",
            "wake_evidence",
            "wake_evidence_strength",
            "wake_evidence_at",
        ):
            if col not in ob_cols:
                col_type = "TEXT" if col in ("dispatch_meta_json", "wake_evidence", "wake_evidence_strength") else "INTEGER"
                conn.execute(f"ALTER TABLE outbox ADD COLUMN {col} {col_type}")

        # Give pre-upgrade queued attempts a concrete deadline so nothing sits queued forever.
        conn.execute(
            """
            UPDATE attempts
            SET queued_until = COALESCE(
              (SELECT r.updated_at + COALESCE(r.queue_timeout_s, 3600) FROM runs r WHERE r.run_id = attempts.run_id),
              CAST(strftime('%s','now') AS INTEGER) + 3600
            )
            WHERE status = 'queued' AND queued_until IS NULL
            """
        )

        # Backfill one causal baseline for runs that predate the events table.
        legacy_runs = conn.execute(
            """
            SELECT r.* FROM runs r
            WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.run_id = r.run_id)
            ORDER BY r.created_at ASC, r.run_id ASC
            """
        ).fetchall()
        pending: list[tuple[int, int, str | None, str | None, str, str, str]] = []
        seq = 0
        for r in legacy_runs:
            rid = r["run_id"]
            caller = f"{r['caller_agent']}:{r['caller_session_id']}"
            a1 = conn.execute(
                "SELECT dispatch_mode FROM attempts WHERE run_id = ? ORDER BY attempt_no ASC LIMIT 1", (rid,)
            ).fetchone()
            pending.append(
                (
                    int(r["created_at"]),
                    seq,
                    rid,
                    None,
                    r["caller_agent"],
                    "run_dispatched",
                    json.dumps(
                        {
                            "backfilled": True,
                            "target": r["target_agent"],
                            "caller": caller,
                            "dispatch_mode": a1["dispatch_mode"] if a1 else None,
                            "prompt_path": r["prompt_path"],
                            "lease_s": r["lease_s"],
                            "planner_grace_s": r["planner_grace_s"],
                            "queue_timeout_s": r["queue_timeout_s"],
                            "verify_cmd": r["verify_cmd"],
                            "parent_run_id": r["parent_run_id"],
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                )
            )
            seq += 1
            # A dispatch is planner activity. Backfilling it lets derive_run_status
            # tell that a later legacy dispatch cleared an earlier legacy wake.
            pending.append(
                (
                    int(r["created_at"]),
                    seq,
                    rid,
                    None,
                    caller,
                    "planner_activity",
                    json.dumps(
                        {"backfilled": True, "new_run_id": rid, "target_agent": r["target_agent"]},
                        ensure_ascii=False,
                        sort_keys=True,
                    ),
                )
            )
            seq += 1
            for att in conn.execute(
                "SELECT * FROM attempts WHERE run_id = ? ORDER BY attempt_no ASC", (rid,)
            ).fetchall():
                aid = att["attempt_id"]
                queued_ts = int(att["started_at"] or r["created_at"])
                pending.append(
                    (
                        queued_ts,
                        seq,
                        rid,
                        aid,
                        "agentbus",
                        "attempt_queued",
                        json.dumps(
                            {
                                "backfilled": True,
                                "attempt_no": att["attempt_no"],
                                "dispatch_mode": att["dispatch_mode"],
                                "queued_until": att["queued_until"],
                                "queue_timeout_s": r["queue_timeout_s"],
                            },
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                    )
                )
                seq += 1
                if att["started_at"]:
                    pending.append(
                        (
                            int(att["started_at"]),
                            seq,
                            rid,
                            aid,
                            att["worker_agent"] or "worker",
                            "attempt_started",
                            json.dumps(
                                {
                                    "backfilled": True,
                                    "attempt_no": att["attempt_no"],
                                    "worker_agent": att["worker_agent"],
                                    "worker_session_id": att["worker_session_id"],
                                    "lease_until": att["lease_until"],
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                        )
                    )
                    seq += 1
                if att["status"] in TERMINAL_ATTEMPT_STATES:
                    pending.append(
                        (
                            int(att["finished_at"] or att["started_at"] or r["created_at"]),
                            seq,
                            rid,
                            aid,
                            att["worker_agent"] or "worker",
                            "attempt_finished",
                            json.dumps(
                                {
                                    "backfilled": True,
                                    "status": att["status"],
                                    "failure_class": att["failure_class"],
                                    "retryable": bool(att["retryable"]),
                                    "summary": att["summary"],
                                    "cause": "legacy_backfill",
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                        )
                    )
                    seq += 1
            for ob in conn.execute("SELECT * FROM outbox WHERE run_id = ? ORDER BY id ASC", (rid,)).fetchall():
                pending.append(
                    (
                        int(ob["created_at"]),
                        seq,
                        rid,
                        ob["attempt_id"],
                        "agentbus",
                        "outbox_enqueued",
                        json.dumps(
                            {
                                "backfilled": True,
                                "wake_id": ob["wake_id"],
                                "event_type": ob["event_type"],
                                "target_agent": ob["target_agent"],
                                "target_session_id": ob["target_session_id"],
                            },
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                    )
                )
                seq += 1
                if ob["status"] == "sent" and ob["sent_at"]:
                    pending.append(
                        (
                            int(ob["sent_at"]),
                            seq,
                            rid,
                            ob["attempt_id"],
                            "wake",
                            "outbox_sent",
                            json.dumps(
                                {
                                    "backfilled": True,
                                    "wake_id": ob["wake_id"],
                                    "event_type": ob["event_type"],
                                    "resume_warning": ob["last_error"],
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                        )
                    )
                    seq += 1
                elif ob["status"] == "dead":
                    pending.append(
                        (
                            int(ob["sent_at"] or ob["created_at"]),
                            seq,
                            rid,
                            ob["attempt_id"],
                            "wake",
                            "outbox_dead",
                            json.dumps(
                                {
                                    "backfilled": True,
                                    "wake_id": ob["wake_id"],
                                    "attempts": ob["attempts"],
                                    "last_error": ob["last_error"],
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                            ),
                        )
                    )
                    seq += 1
            if r["planner_notified"] and r["planner_due_at"]:
                pending.append(
                    (
                        int(r["planner_due_at"]),
                        seq,
                        rid,
                        r["active_attempt_id"],
                        "reaper",
                        "stalled_alert",
                        json.dumps(
                            {"backfilled": True, "planner_due_at": r["planner_due_at"]},
                            ensure_ascii=False,
                            sort_keys=True,
                        ),
                    )
                )
                seq += 1
        for ts, _seq, rid, aid, actor, kind, data_json in sorted(pending):
            conn.execute(
                "INSERT INTO events (run_id, attempt_id, ts, actor, kind, data_json) VALUES (?, ?, ?, ?, ?, ?)",
                (rid, aid, ts, actor, kind, data_json),
            )

        # Legacy rows written before wake-consumption measurement: old `sent`
        # rows are grandfathered as consumed_legacy_unknown. There was NO
        # consumption measurement before migration, so consumed_at stays NULL
        # and why explicitly marks the evidence as unknown / unmeasured.
        conn.execute(
            """
            UPDATE outbox
            SET status = 'consumed_legacy_unknown',
                wake_dispatched_at = COALESCE(wake_dispatched_at, sent_at, created_at),
                consume_due_at = COALESCE(consume_due_at, COALESCE(sent_at, created_at) + 90),
                consumed_at = NULL,
                wake_evidence = COALESCE(wake_evidence, 'legacy_sent_unmeasured'),
                wake_evidence_strength = COALESCE(wake_evidence_strength, 'unknown'),
                wake_evidence_at = NULL,
                sent_at = COALESCE(sent_at, created_at)
            WHERE status = 'sent'
            """
        )

        # Repair rows migrated by earlier builds that lacked evidence columns:
        # infer strength from the recorded wake_consumed event, or mark legacy
        # sent rows as consumed_legacy_unknown. Never keep an unsupported
        # `consumed` label for host_accepted / queue_row_gone / legacy sent.
        consumed_unlabeled = conn.execute(
            "SELECT * FROM outbox WHERE status = 'consumed' AND (wake_evidence IS NULL OR wake_evidence = '')"
        ).fetchall()
        for ob in consumed_unlabeled:
            ev = conn.execute(
                "SELECT data_json FROM events WHERE run_id = ? AND attempt_id = ? AND kind = 'wake_consumed' "
                "AND data_json LIKE ? ORDER BY id DESC LIMIT 1",
                (ob["run_id"], ob["attempt_id"], f'%{ob["wake_id"]}%'),
            ).fetchone()
            evidence = None
            if ev is not None:
                try:
                    evidence = (json.loads(ev["data_json"] or "{}") or {}).get("evidence")
                except (TypeError, ValueError):
                    evidence = None
            if evidence == "rollout_advanced":
                conn.execute(
                    "UPDATE outbox SET wake_evidence = 'rollout_advanced', wake_evidence_strength = 'strong', "
                    "wake_evidence_at = COALESCE(wake_evidence_at, consumed_at) WHERE id = ?",
                    (ob["id"],),
                )
            elif evidence == "queue_row_gone":
                conn.execute(
                    "UPDATE outbox SET status = 'consumed_weak', consumed_at = NULL, "
                    "wake_evidence = 'queue_row_gone', wake_evidence_strength = 'weak', "
                    "wake_evidence_at = COALESCE(wake_evidence_at, consumed_at, wake_dispatched_at) WHERE id = ?",
                    (ob["id"],),
                )
            elif evidence == "host_accepted":
                # `accepted: true` is not proof a turn started; re-measure from dispatch.
                conn.execute(
                    "UPDATE outbox SET status = 'dispatched', consumed_at = NULL, wake_evidence = NULL, "
                    "wake_evidence_strength = NULL, wake_evidence_at = NULL, "
                    "next_retry_at = COALESCE(consume_due_at, next_retry_at) WHERE id = ?",
                    (ob["id"],),
                )
            else:
                has_legacy_sent = conn.execute(
                    "SELECT 1 FROM events WHERE run_id = ? AND attempt_id = ? AND kind = 'outbox_sent' "
                    "AND data_json LIKE ? LIMIT 1",
                    (ob["run_id"], ob["attempt_id"], f'%{ob["wake_id"]}%'),
                ).fetchone()
                conn.execute(
                    "UPDATE outbox SET status = 'consumed_legacy_unknown', consumed_at = NULL, "
                    "wake_evidence = ?, wake_evidence_strength = 'unknown', wake_evidence_at = NULL WHERE id = ?",
                    ("legacy_sent_unmeasured" if has_legacy_sent else "unmeasured_before_evidence_tracking", ob["id"]),
                )

        # WAITING_PLANNER/STALLED are derived now; clear stale v0 denormalized fields once.
        conn.execute(
            """
            UPDATE runs
            SET waiting_planner = 0, planner_due_at = NULL, planner_notified = 0
            WHERE waiting_planner != 0 OR planner_due_at IS NOT NULL OR planner_notified != 0
            """
        )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def connect_bus(project_id: str) -> sqlite3.Connection:
    path = project_db_path(project_id)
    last_err: Exception | None = None
    for attempt in range(20):
        conn = sqlite3.connect(str(path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(_BUS_SCHEMA)
            _migrate_bus(conn)
            conn.executescript(_POST_MIGRATION_INDEXES)
            try:
                os.chmod(path, 0o600)
            except OSError:
                pass
            return conn
        except sqlite3.OperationalError as exc:
            conn.close()
            last_err = exc
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                time.sleep(0.05 * (attempt + 1))
                continue
            raise
    raise RuntimeError(f"failed to open project db at {path}: {last_err}")


def make_attempt_token(attempt_id: str) -> str:
    return f"{attempt_id}-{secrets.token_hex(4)}"


def make_wake_id() -> str:
    return f"wake-{secrets.token_hex(6)}"


def next_run_id(conn: sqlite3.Connection, project_id: str) -> str:
    """Must be called inside an active BEGIN IMMEDIATE transaction."""
    conn.execute(
        "INSERT INTO counters(name, value) VALUES('run_seq', 1) "
        "ON CONFLICT(name) DO UPDATE SET value = value + 1"
    )
    seq = conn.execute("SELECT value FROM counters WHERE name = 'run_seq'").fetchone()["value"]
    return f"{project_id}-{seq:04d}"


def planner_close_actions(project_id: str, run_id: str) -> list[str]:
    """The three executable commands every ACTION_REQUIRED wake ends with."""
    return [
        f'agentbus accept --project {project_id} --run {run_id} --note "<what you verified>"',
        f'agentbus reject --project {project_id} --run {run_id} --reason "<why it is rejected>"',
        f"agentbus dispatch --project {project_id} --retry-of {run_id} --prompt-file <fix.md>",
    ]


def build_wake_payload(
    *,
    wake_id: str,
    project_id: str,
    run_row: sqlite3.Row | dict[str, Any],
    attempt_row: sqlite3.Row | dict[str, Any],
    status: str,
    failure_class: str | None,
    retryable: bool,
    summary: str,
    commit_sha: str | None,
    evidence_path: str | None,
    extra_notes: str | None = None,
) -> dict[str, Any]:
    run_id = run_row["run_id"]
    attempt_id = attempt_row["attempt_id"]
    # Every wake template (success / failure / gate_failed / timeout / etc.)
    # ends with the same three executable close-out commands. Prose-only
    # replies used to leave WAITING_PLANNER uncleared and trigger false STALLED.
    next_actions = planner_close_actions(project_id, run_id)

    return {
        "kind": "ACTION_REQUIRED",
        "delivery_guarantee": "at-least-once",
        "wake_id": wake_id,
        "dedupe_key": f"{run_id}/{attempt_id}",
        "project_id": project_id,
        "run_id": run_id,
        "attempt_id": attempt_id,
        "attempt_no": attempt_row["attempt_no"],
        "status": status.upper(),
        "failure_class": failure_class,
        "retryable": bool(retryable),
        "auto_retries": f"{run_row['auto_retries_used']}/{run_row['max_auto_retries']}",
        "commit_sha": commit_sha,
        "start_head_sha": attempt_row["start_head_sha"],
        "end_head_sha": attempt_row["end_head_sha"],
        "start_dirty_count": attempt_row["start_dirty_count"],
        "end_dirty_count": attempt_row["end_dirty_count"],
        "summary": summary,
        "evidence_path": evidence_path,
        "extra_notes": extra_notes,
        "next_actions": next_actions,
    }


def enqueue_wake_in_tx(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    run_id: str,
    attempt_id: str,
    status: str,
    failure_class: str | None,
    retryable: bool,
    summary: str,
    commit_sha: str | None = None,
    evidence_path: str | None = None,
    extra_notes: str | None = None,
    actor: str = "agentbus",
    cause: str | None = None,
    now: int | None = None,
) -> tuple[bool, str | None]:
    """
    Transition attempt to terminal status and enqueue outbox wake inside an active BEGIN IMMEDIATE tx.
    Records attempt_finished + outbox_enqueued events in the same transaction.
    Returns (enqueued, wake_id).
    """
    ts = int(time.time()) if now is None else now
    row = conn.execute(
        "SELECT * FROM attempts WHERE attempt_id = ? AND run_id = ?", (attempt_id, run_id)
    ).fetchone()
    if row is None or row["wake_enqueued"]:
        return False, None
    if row["status"] in TERMINAL_ATTEMPT_STATES:
        return False, None

    cur = conn.execute(
        """
        UPDATE attempts
        SET status = ?,
            failure_class = ?,
            retryable = ?,
            summary = COALESCE(?, summary),
            commit_sha = COALESCE(?, commit_sha),
            evidence_path = COALESCE(?, evidence_path),
            wake_enqueued = 1,
            finished_at = COALESCE(finished_at, ?)
        WHERE attempt_id = ? AND wake_enqueued = 0
        """,
        (status, failure_class, 1 if retryable else 0, summary, commit_sha, evidence_path, ts, attempt_id),
    )
    if cur.rowcount != 1:
        return False, None

    conn.execute(
        """
        UPDATE runs
        SET state = ?, waiting_planner = 0, planner_due_at = NULL, planner_notified = 0, updated_at = ?
        WHERE run_id = ?
        """,
        (status, ts, run_id),
    )
    run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    attempt_row = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()

    wake_id = make_wake_id()
    payload = build_wake_payload(
        wake_id=wake_id,
        project_id=project_id,
        run_row=run_row,
        attempt_row=attempt_row,
        status=status,
        failure_class=failure_class,
        retryable=retryable,
        summary=summary or attempt_row["summary"] or "",
        commit_sha=commit_sha or attempt_row["commit_sha"],
        evidence_path=evidence_path or attempt_row["evidence_path"],
        extra_notes=extra_notes,
    )
    cur_out = conn.execute(
        """
        INSERT OR IGNORE INTO outbox (
          wake_id, run_id, attempt_id, event_type,
          target_agent, target_session_id, target_cwd,
          payload_json, status, attempts, max_attempts,
          next_retry_at, created_at
        ) VALUES (?, ?, ?, 'wake_planner', ?, ?, ?, ?, 'pending', 0, 5, ?, ?)
        """,
        (
            wake_id,
            run_id,
            attempt_id,
            run_row["caller_agent"],
            run_row["caller_session_id"],
            run_row["caller_cwd"],
            json.dumps(payload, ensure_ascii=False),
            ts,
            ts,
        ),
    )
    if cur_out.rowcount != 1:
        # Caller must roll back; this keeps the outcome atomic.
        return False, None

    event_data: dict[str, Any] = {
        "status": status,
        "failure_class": failure_class,
        "retryable": bool(retryable),
        "summary": summary or attempt_row["summary"] or "",
        "commit_sha": commit_sha or attempt_row["commit_sha"],
        "evidence_path": evidence_path or attempt_row["evidence_path"],
        "auto_retries_used": int(run_row["auto_retries_used"]),
        "max_auto_retries": int(run_row["max_auto_retries"]),
    }
    if cause:
        event_data["cause"] = cause
    log_event(
        conn,
        kind="attempt_finished",
        run_id=run_id,
        attempt_id=attempt_id,
        actor=actor,
        data=event_data,
        ts=ts,
    )
    log_event(
        conn,
        kind="outbox_enqueued",
        run_id=run_id,
        attempt_id=attempt_id,
        actor="agentbus",
        data={
            "wake_id": wake_id,
            "event_type": "wake_planner",
            "target_agent": run_row["caller_agent"],
            "target_session_id": run_row["caller_session_id"],
            "status": status.upper(),
        },
        ts=ts,
    )
    return True, wake_id


def expire_queued_attempt_in_tx(
    conn: sqlite3.Connection,
    *,
    project_id: str,
    run_row: sqlite3.Row | dict[str, Any],
    attempt_row: sqlite3.Row | dict[str, Any],
    now: int,
    actor: str = "reaper",
) -> tuple[bool, str | None]:
    """
    Atomically expire one queued attempt whose queued_until has passed inside an
    active tx. Enqueues a single TIMEOUT wake (failure_class=queue_timeout) and
    records queue_expired -> attempt_finished -> outbox_enqueued events.
    """
    run_id = run_row["run_id"]
    aid = attempt_row["attempt_id"]
    fresh_run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
    fresh_att = conn.execute(
        "SELECT * FROM attempts WHERE attempt_id = ? AND run_id = ?", (aid, run_id)
    ).fetchone()
    if (
        fresh_run is None
        or fresh_att is None
        or fresh_run["state"] != "queued"
        or fresh_run["active_attempt_id"] != aid
        or fresh_att["status"] != "queued"
        or fresh_att["wake_enqueued"]
        or fresh_att["queued_until"] is None
        or int(fresh_att["queued_until"]) > now
    ):
        return False, None

    mode = fresh_att["dispatch_mode"]
    qs = int(fresh_run["queue_timeout_s"])
    queued_until = int(fresh_att["queued_until"])
    log_event(
        conn,
        kind="queue_expired",
        run_id=run_id,
        attempt_id=aid,
        actor=actor,
        data={
            "attempt_no": fresh_att["attempt_no"],
            "dispatch_mode": mode,
            "queued_until": queued_until,
            "queue_timeout_s": qs,
            "late_by_s": max(0, now - queued_until),
        },
        ts=now,
    )
    summary = (
        f"{mode} attempt was not claimed before its queued_until deadline "
        f"(queue_timeout_s={qs}); marked timeout"
        if mode == "pull"
        else f"{mode} attempt did not start before its queued_until deadline "
        f"(queue_timeout_s={qs}); marked timeout"
    )
    enq, wake_id = enqueue_wake_in_tx(
        conn,
        project_id=project_id,
        run_id=run_id,
        attempt_id=aid,
        status="timeout",
        failure_class="queue_timeout",
        retryable=False,
        summary=summary,
        extra_notes=f"queued_until={queued_until} queue_timeout_s={qs}",
        actor=actor,
        cause="queue_timeout",
        now=now,
    )
    return enq, wake_id
