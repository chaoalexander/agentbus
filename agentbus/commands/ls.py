from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse
import json
import sys
import time

from ..events import derive_run_status
from ..explain import _print_json
from ..reaper import is_reaper_loaded
from ..registry import list_projects, resolve_project
from ..store import connect_bus
from ..wake import drain_outbox_for_project


def _collect_project_rows(project_id: str, codex_bin_cfg: str | None, now: int) -> list[dict[str, Any]]:
    drain_outbox_for_project(project_id, codex_bin_cfg, now=now)
    conn = connect_bus(project_id)
    try:
        runs = conn.execute("SELECT * FROM runs ORDER BY created_at DESC, run_id DESC LIMIT 50").fetchall()
        items: list[dict[str, Any]] = []
        for r in runs:
            att = (
                conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (r["active_attempt_id"],)).fetchone()
                if r["active_attempt_id"]
                else None
            )
            derived = derive_run_status(conn, r, now=now)
            items.append(
                {
                    "project_id": project_id,
                    "run_id": r["run_id"],
                    "attempt_id": att["attempt_id"] if att else "-",
                    "target": r["target_agent"],
                    "profile": r["target_profile"] or "-",
                    "state": r["state"],
                    "retries": f"{r['auto_retries_used']}/{r['max_auto_retries']}",
                    "flags": derived["flags"],
                    "lease_until": att["lease_until"] if att else None,
                    "summary": (att["summary"] if att and att["summary"] else ""),
                    "queue_expired": derived["queue_expired"],
                    "waiting_planner": derived["waiting_planner"],
                    "waiting_consume": derived.get("waiting_consume", False),
                    "wake_unconsumed": derived.get("wake_unconsumed", False),
                    "consumed_weak": derived.get("consumed_weak", False),
                    "wake_evidence": derived.get("wake_evidence"),
                    "wake_evidence_strength": derived.get("wake_evidence_strength"),
                    "wake_evidence_unknown": derived.get("wake_evidence_unknown", False),
                    "planner_may_be_closed": derived.get("planner_may_be_closed", False),
                    "wake_dispatched_at": derived.get("wake_dispatched_at"),
                    "consume_due_at": derived.get("consume_due_at"),
                    "consumed_at": derived.get("consumed_at"),
                    "stalled": derived["stalled"],
                    "acceptance": derived["acceptance"],
                    "acceptance_reason": derived["acceptance_reason"],
                    "acceptance_note": derived.get("acceptance_note"),
                }
            )
        return items
    finally:
        conn.close()


def _cmd_ls(args: argparse.Namespace) -> int:
    now = int(time.time())
    if args.all:
        projects = list_projects()
    else:
        projects = [resolve_project(Path.cwd(), args.project)]

    rows: list[dict[str, Any]] = []
    for p in projects:
        rows.extend(_collect_project_rows(p.project_id, p.config.get("codex_bin"), now))

    reaper_loaded = is_reaper_loaded()
    if args.json:
        _print_json({"ok": True, "reaper_loaded": reaper_loaded, "runs": rows})
        return 0

    if not rows:
        print("(no runs)")
    else:
        print(f"{'PROJECT':<14} {'RUN':<18} {'ATTEMPT':<21} {'TO':<6} {'STATE':<12} {'FLAGS':<30} {'ACCEPT':<11} SUMMARY")
        for item in rows:
            flags = ",".join(item["flags"]) if item["flags"] else "-"
            accept = item.get("acceptance") or "-"
            summary = item["summary"].replace("\n", " ")[:60]
            print(
                f"{item['project_id']:<14} {item['run_id']:<18} {item['attempt_id']:<21} "
                f"{item['target']:<6} {item['state']:<12} {flags:<30} {accept:<11} {summary}"
            )
    if not reaper_loaded and sys.platform == "darwin":
        print(
            "\nwarning: com.agentbus.reap is not loaded (timeouts/async verify need `agentbus init --install-reaper`)",
            file=sys.stderr,
        )
    return 0


def register(sub) -> None:
    p = sub.add_parser("ls", help="List runs in the current project (or --all projects).")
    p.add_argument("--all", action="store_true", help="Show runs across all registered projects.")
    p.add_argument("--json", action="store_true", help="Output JSON.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_ls)
