from __future__ import annotations

import argparse
import sqlite3
import time
from pathlib import Path
from typing import Any

from ..explain import _print_json
from ..gitinfo import resolve_git_location
from ..reaper import kickstart_reaper
from ..receipts import apply_done_record, write_done_receipt
from ..registry import ProjectError, read_project_marker, resolve_project
from ..store import connect_bus
from ..wake import drain_outbox_for_project


def _cmd_done(args: argparse.Namespace) -> int:
    cwd = Path.cwd()
    token = args.token.strip()
    now = int(time.time())
    proj = None
    try:
        proj = resolve_project(cwd, args.project)
        conn = connect_bus(proj.project_id)
        try:
            code, payload = apply_done_record(
                conn,
                proj,
                token=token,
                run_id=args.run,
                status=args.status,
                summary=args.summary,
                commit=args.commit,
                evidence=args.evidence,
                now=now,
                via="cli",
            )
        finally:
            conn.close()
    except ProjectError:
        raise
    except (sqlite3.Error, OSError, RuntimeError) as exc:
        # The DB/registry is unreachable (typical inside a workspace-write sandbox).
        # Degrade to a local receipt file inside the project's repository for the
        # reaper to settle. Prefer the resolved project's git-common-dir so custom
        # `--cwd DIR` (even a non-git parent directory) still lands where the reaper
        # looks, and fall back to cwd's git location when project resolution failed.
        loc = resolve_git_location(cwd)
        git_common_dir = proj.git_common_dir if proj is not None else (
            loc.git_common_dir if loc is not None else None
        )
        if git_common_dir is None:
            raise
        project_id = args.project or (proj.project_id if proj is not None else None)
        if not project_id:
            try:
                marker = read_project_marker(git_common_dir)
            except ProjectError:
                marker = None
            if marker is not None:
                project_id = str(marker.get("project_id") or "").strip() or None
        if not project_id:
            _print_json(
                {
                    "ok": False,
                    "error_code": "receipt_fallback_failed",
                    "message": f"bus unreachable ({exc}) and project id unknown in {cwd}",
                },
                err=True,
            )
            return 1
        try:
            receipt_path = write_done_receipt(
                git_common_dir,
                project_id=project_id,
                token=token,
                run_id=args.run,
                status=args.status,
                summary=args.summary,
                commit=args.commit,
                evidence=args.evidence,
            )
        except Exception as receipt_exc:
            _print_json(
                {
                    "ok": False,
                    "error_code": "receipt_fallback_failed",
                    "message": f"bus unreachable ({exc}); receipt write failed: {receipt_exc}",
                },
                err=True,
            )
            return 1
        _print_json(
            {
                "ok": True,
                "receipt_fallback": True,
                "project_id": project_id,
                "run_id": args.run,
                "status": "receipt_written",
                "receipt_path": str(receipt_path),
                "note": "bus DB/registry unreachable; worker wrote a local receipt under .git/agentbus/receipts for the reaper to settle",
            }
        )
        return 0

    if code != 0:
        _print_json(payload, err=True)
        return code
    if payload.get("duplicate"):
        _print_json(payload)
        return 0

    reaper_kicked = kickstart_reaper()
    drain_stats = drain_outbox_for_project(proj.project_id, proj.config.get("codex_bin"))
    resp: dict[str, Any] = {
        "ok": True,
        "project_id": proj.project_id,
        "run_id": payload["run_id"],
        "attempt_id": payload["attempt_id"],
        "status": payload["status"],
        "wake_id": payload.get("wake_id"),
        "reaper_kickstarted": reaper_kicked,
        "outbox_flushed": drain_stats,
    }
    if payload.get("needs_verify") and not reaper_kicked:
        resp["warning"] = (
            "async verify queued, but com.agentbus.reap is not loaded; "
            "run `agentbus init --install-reaper` (or run `agentbus _reap`)"
        )
    _print_json(resp)
    return 0


def register(sub) -> None:
    p = sub.add_parser("done", help="Record attempt outcome using the unique attempt token.")
    p.add_argument("--token", required=True, help="Exact attempt token printed by claim or injected into prompt.")
    p.add_argument("--run", help="Optional run ID cross-check.")
    p.add_argument("--status", required=True, choices=("succeeded", "failed", "blocked"))
    p.add_argument("--summary", help="One-line outcome summary.")
    p.add_argument("--commit", help="Git commit SHA if applicable.")
    p.add_argument("--evidence", help="Path to evidence/log file.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_done)
