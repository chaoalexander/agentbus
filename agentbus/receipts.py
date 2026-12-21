from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

from .config import run_work_dir
from .events import TERMINAL_ATTEMPT_STATES, log_event
from .gitinfo import snapshot_git
from .i18n import t
from .notify import notify
from .registry import ProjectRecord
from .store import connect_bus, enqueue_wake_in_tx


def _actor(worker_agent: str | None, worker_session_id: str | None) -> str:
    agent = (worker_agent or "worker").strip() or "worker"
    session = (worker_session_id or "").strip()
    return f"{agent}:{session}" if session else agent


def apply_done_record(
    conn,
    proj: ProjectRecord,
    *,
    token: str,
    run_id: str | None,
    status: str,
    summary: str | None,
    commit: str | None,
    evidence: str | None,
    now: int,
    via: str = "cli",
    receipt_path: Path | None = None,
) -> tuple[int, dict[str, Any]]:
    """
    Record one done receipt inside a BEGIN IMMEDIATE transaction.
    Shared by `agentbus done` (direct DB path) and the reaper (file receipts).
    Returns (exit_code, payload).
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        att = conn.execute("SELECT * FROM attempts WHERE attempt_token = ?", (token,)).fetchone()
        if att is None:
            conn.execute("ROLLBACK")
            return 1, {
                "ok": False,
                "error_code": "token_not_found",
                "message": f"attempt token not found in project '{proj.project_id}' (fail-closed)",
            }
        if run_id and run_id != att["run_id"]:
            conn.execute("ROLLBACK")
            return 1, {
                "ok": False,
                "error_code": "token_run_mismatch",
                "message": f"token belongs to run '{att['run_id']}', not '{run_id}'",
            }

        row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (att["run_id"],)).fetchone()
        attempt_id = att["attempt_id"]
        rid = att["run_id"]
        actor = _actor(att["worker_agent"], att["worker_session_id"])

        # Duplicate / late receipt handling. timing_out is owned by the reaper and cannot be overwritten.
        if (
            att["status"] in TERMINAL_ATTEMPT_STATES
            or att["status"] in ("verifying", "timing_out")
            or att["wake_enqueued"]
        ):
            same_success = status == "succeeded" and att["status"] in ("verifying", "succeeded", "gate_failed")
            same_exact = att["status"] == status
            conn.execute("ROLLBACK")
            if same_exact or same_success:
                return 0, {
                    "ok": True,
                    "duplicate": True,
                    "project_id": proj.project_id,
                    "run_id": rid,
                    "attempt_id": attempt_id,
                    "status": att["status"],
                    "message": "attempt already recorded; no duplicate wake enqueued",
                }
            return 1, {
                "ok": False,
                "error_code": "attempt_already_closed",
                "message": (
                    f"attempt '{attempt_id}' is already '{att['status']}' and cannot be overwritten with '{status}'"
                ),
                "fix_command": f"agentbus claim --project {proj.project_id} --run {rid} --agent {att['worker_agent']}",
            }
        if att["status"] != "running":
            conn.execute("ROLLBACK")
            return 1, {
                "ok": False,
                "error_code": "attempt_not_running",
                "message": (
                    f"attempt '{attempt_id}' is '{att['status']}', not 'running'; claim it before calling done"
                ),
                "fix_command": f"agentbus claim --project {proj.project_id} --run {rid} --agent <your-agent>",
            }

        if via.startswith("receipt"):
            log_event(
                conn,
                kind="receipt_settled",
                run_id=rid,
                attempt_id=attempt_id,
                actor="reaper",
                data={
                    "token": token,
                    "status": status,
                    "receipt_path": str(receipt_path) if receipt_path is not None else None,
                    "summary": summary,
                    "commit_sha": commit,
                    "evidence_path": evidence,
                },
                ts=now,
            )

        end_snap = snapshot_git(run_work_dir(proj.root_path, row))
        conn.execute(
            "UPDATE attempts SET end_head_sha = ?, end_dirty_count = ? WHERE attempt_id = ?",
            (end_snap.head_sha, end_snap.dirty_count, attempt_id),
        )

        if status == "succeeded" and row["verify_cmd"]:
            due_at = now + int(row["verify_timeout_s"])
            cur = conn.execute(
                """
                UPDATE attempts
                SET status = 'verifying',
                    verify_started = 0,
                    verify_due_at = ?,
                    summary = COALESCE(?, summary),
                    commit_sha = COALESCE(?, commit_sha),
                    evidence_path = COALESCE(?, evidence_path)
                WHERE attempt_id = ? AND wake_enqueued = 0 AND status = 'running'
                """,
                (due_at, summary, commit, evidence, attempt_id),
            )
            if cur.rowcount != 1:
                conn.execute("ROLLBACK")
                return 1, {
                    "ok": False,
                    "error_code": "attempt_already_closed",
                    "message": f"attempt '{attempt_id}' changed concurrently; retry is not allowed",
                }
            conn.execute(
                "UPDATE runs SET state = 'verifying', updated_at = ? WHERE run_id = ?",
                (now, rid),
            )
            log_event(
                conn,
                kind="verification_requested",
                run_id=rid,
                attempt_id=attempt_id,
                actor=actor,
                data={
                    "worker_status": "succeeded",
                    "summary": summary,
                    "commit_sha": commit,
                    "evidence_path": evidence,
                    "verify_cmd": row["verify_cmd"],
                    "verify_timeout_s": int(row["verify_timeout_s"]),
                    "verify_due_at": due_at,
                    "end_head_sha": end_snap.head_sha,
                    "end_dirty_count": end_snap.dirty_count,
                },
                ts=now,
            )
            conn.execute("COMMIT")
            return 0, {
                "ok": True,
                "project_id": proj.project_id,
                "run_id": rid,
                "attempt_id": attempt_id,
                "status": "verifying",
                "wake_id": None,
                "needs_verify": True,
            }

        fclass = {"succeeded": None, "failed": "task_failed", "blocked": "blocked"}[status]
        _, wake_id = enqueue_wake_in_tx(
            conn,
            project_id=proj.project_id,
            run_id=rid,
            attempt_id=attempt_id,
            status=status,
            failure_class=fclass,
            retryable=False,
            summary=summary or f"worker reported {status}",
            commit_sha=commit,
            evidence_path=evidence,
            actor=actor,
            cause="worker_done",
            now=now,
        )
        conn.execute("COMMIT")
        if status == "blocked":
            notify(
                t("notify.blocked.title", project=proj.project_id),
                t("notify.blocked.body", run_id=rid, summary=(summary or "needs planner input")[:120]),
            )
        return 0, {
            "ok": True,
            "project_id": proj.project_id,
            "run_id": rid,
            "attempt_id": attempt_id,
            "status": status,
            "wake_id": wake_id,
            "needs_verify": False,
        }
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


def receipt_dir(git_common_dir: Path) -> Path:
    return Path(git_common_dir) / "agentbus" / "receipts"


def write_done_receipt(
    git_common_dir: Path,
    *,
    project_id: str,
    token: str,
    run_id: str | None,
    status: str,
    summary: str | None,
    commit: str | None,
    evidence: str | None,
) -> Path:
    if not token or any(ch in token for ch in ("/", "\\", "\x00")) or token in (".", ".."):
        raise ValueError("invalid attempt token for receipt filename")
    directory = receipt_dir(git_common_dir)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    try:
        os.chmod(directory, 0o700)
    except OSError:
        pass
    path = directory / f"{token}.json"
    if path.exists():
        return path
    payload = {
        "version": 1,
        "project_id": project_id,
        "token": token,
        "run_id": run_id,
        "status": status,
        "summary": summary,
        "commit": commit,
        "evidence": evidence,
        "created_at": int(time.time()),
    }
    tmp = directory / f".{token}.{os.getpid()}.tmp"
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, sort_keys=True)
            fh.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    return path


def _quarantine(path: Path, suffix: str) -> None:
    try:
        os.replace(path, path.with_name(path.name + f".{suffix}"))
    except OSError:
        pass


def settle_receipts(proj: ProjectRecord, *, now: int) -> dict[str, int]:
    """Settle worker-written `.git/agentbus/receipts/<token>.json` files."""
    stats = {"settled": 0, "duplicate": 0, "rejected": 0}
    directory = receipt_dir(proj.git_common_dir)
    if not directory.is_dir():
        return stats
    files = sorted(directory.glob("*.json"), key=lambda p: p.name)
    for path in files:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            _quarantine(path, "invalid")
            stats["rejected"] += 1
            continue
        if (
            not isinstance(data, dict)
            or data.get("project_id") != proj.project_id
            or not isinstance(data.get("token"), str)
            or not data.get("token", "").strip()
            or data.get("status") not in ("succeeded", "failed", "blocked")
        ):
            _quarantine(path, "rejected")
            stats["rejected"] += 1
            continue
        conn = connect_bus(proj.project_id)
        try:
            code, payload = apply_done_record(
                conn,
                proj,
                token=data["token"].strip(),
                run_id=data.get("run_id"),
                status=data["status"],
                summary=data.get("summary"),
                commit=data.get("commit"),
                evidence=data.get("evidence"),
                now=now,
                via="receipt_reaper",
                receipt_path=path,
            )
        except Exception:
            # Leave the receipt for the next sweep rather than losing it.
            continue
        finally:
            conn.close()
        if code == 0:
            if payload.get("duplicate"):
                stats["duplicate"] += 1
            else:
                stats["settled"] += 1
            try:
                path.unlink()
            except OSError:
                pass
        else:
            _quarantine(path, "rejected")
            stats["rejected"] += 1
    return stats
