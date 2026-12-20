from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from pathlib import Path
from typing import Any

from .config import project_db_path

TERMINAL_ATTEMPT_STATES = frozenset(
    {"succeeded", "failed", "blocked", "gate_failed", "timeout", "orphaned", "cancelled", "superseded"}
)
ACTIVE_ATTEMPT_STATES = frozenset({"queued", "running", "verifying"})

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
  target_agent      TEXT NOT NULL,
  target_profile    TEXT,
  target_model      TEXT,
  dsh_session_id    TEXT,
  permission_mode   TEXT,
  approval_policy   TEXT,
  prompt_path       TEXT NOT NULL,
  verify_cmd        TEXT,
  verify_timeout_s  INTEGER NOT NULL DEFAULT 600,
  lease_s           INTEGER NOT NULL DEFAULT 1800,
  planner_grace_s   INTEGER NOT NULL DEFAULT 600,
  max_auto_retries  INTEGER NOT NULL DEFAULT 1,
  auto_retries_used INTEGER NOT NULL DEFAULT 0,
  state             TEXT NOT NULL,
  active_attempt_id TEXT,
  waiting_planner   INTEGER NOT NULL DEFAULT 0,
  planner_due_at    INTEGER,
  planner_notified  INTEGER NOT NULL DEFAULT 0,
  last_wake_warning TEXT,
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
  UNIQUE(run_id, attempt_id, event_type)
);

CREATE INDEX IF NOT EXISTS idx_attempts_status_lease ON attempts(status, lease_until);
CREATE INDEX IF NOT EXISTS idx_attempts_run ON attempts(run_id);
CREATE INDEX IF NOT EXISTS idx_outbox_status_retry ON outbox(status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_runs_waiting ON runs(waiting_planner, planner_due_at);
"""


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
    target_agent = run_row["target_agent"]
    next_actions = []
    if status == "succeeded":
        next_actions.append(f"review commit/evidence and close out (project: {project_id})")
    else:
        next_actions.append(
            f"retry with fix: agentbus dispatch --project {project_id} --retry-of {run_id} --prompt-file <fix.md>"
        )
        next_actions.append(
            f"manual resume same run: agentbus claim --project {project_id} --run {run_id} --agent {target_agent}"
        )
        next_actions.append(f"abandon run: agentbus cancel --project {project_id} --run {run_id}")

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
    now: int | None = None,
) -> tuple[bool, str | None]:
    """
    Transition attempt to terminal status and enqueue outbox wake inside an active BEGIN IMMEDIATE tx.
    Returns (enqueued, wake_id).
    """
    ts = int(time.time()) if now is None else now
    row = conn.execute(
        "SELECT * FROM attempts WHERE attempt_id = ? AND run_id = ?", (attempt_id, run_id)
    ).fetchone()
    if row is None or row["wake_enqueued"]:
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
        "UPDATE runs SET state = ?, updated_at = ? WHERE run_id = ?",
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
    return cur_out.rowcount == 1, wake_id if cur_out.rowcount == 1 else None
