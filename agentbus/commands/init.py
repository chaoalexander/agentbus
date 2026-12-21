from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse

from ..agent_rules import install_agent_rules
from ..config import parse_duration
from ..explain import _print_json
from ..reaper import install_reaper_plist
from ..registry import register_project
from ..store import connect_bus


def _cmd_init(args: argparse.Namespace) -> int:
    overrides: dict[str, Any] = {}
    if args.dsh_profile:
        if args.dsh_profile == "desktop":
            _print_json(
                {
                    "ok": False,
                    "error_code": "profile_forbidden",
                    "message": "dsh profile 'desktop' cannot be pinned for headless dispatch",
                },
                err=True,
            )
            return 1
        overrides["dsh_profile"] = args.dsh_profile
        overrides["dsh_allowed_profiles"] = [args.dsh_profile]
    if args.dsh_approval_policy:
        overrides["dsh_approval_policy"] = args.dsh_approval_policy
    if args.lease:
        overrides["lease_s"] = parse_duration(args.lease)
    if args.queue_timeout:
        overrides["queue_timeout_s"] = parse_duration(args.queue_timeout)
    if args.verify_timeout:
        overrides["verify_timeout_s"] = parse_duration(args.verify_timeout)
    if args.planner_grace:
        overrides["planner_grace_s"] = parse_duration(args.planner_grace)
    if args.max_retries is not None:
        if args.max_retries < 0:
            _print_json({"ok": False, "error_code": "invalid_retries", "message": "--max-retries must be >= 0"}, err=True)
            return 1
        overrides["max_auto_retries"] = args.max_retries
    if args.codex_bin:
        overrides["codex_bin"] = args.codex_bin
    if args.dsh_bin:
        overrides["dsh_bin"] = args.dsh_bin

    proj, created = register_project(Path.cwd(), project_id=args.alias, config_overrides=overrides or None)
    # Initialize per-project SQLite database immediately so directory permissions are set.
    conn = connect_bus(proj.project_id)
    conn.close()

    result: dict[str, Any] = {
        "ok": True,
        "created": created,
        "project_id": proj.project_id,
        "git_common_dir": str(proj.git_common_dir),
        "root_path": str(proj.root_path),
        "dsh_profile": proj.config["dsh_profile"],
        "dsh_permission_mode": proj.config["dsh_permission_mode"],
        "dsh_approval_policy": proj.config["dsh_approval_policy"],
        "lease_s": proj.config["lease_s"],
        "queue_timeout_s": proj.config["queue_timeout_s"],
        "verify_timeout_s": proj.config["verify_timeout_s"],
        "planner_grace_s": proj.config["planner_grace_s"],
        "max_auto_retries": proj.config["max_auto_retries"],
    }
    if args.install_reaper:
        result["reaper"] = install_reaper_plist()
    if args.install_agent_rules:
        result["agent_rules"] = install_agent_rules(proj.root_path)
    _print_json(result)
    return 0


def register(sub) -> None:
    p = sub.add_parser("init", help="Register current git repo as an isolated project.")
    p.add_argument("alias", nargs="?", help="Optional project slug alias.")
    p.add_argument("--dsh-profile", help="Pin DSH headless profile (default: headless).")
    p.add_argument("--dsh-approval-policy", choices=("ask", "never"), help="Default DSH approval policy.")
    p.add_argument("--lease", help="Default attempt lease duration (e.g. 30m, 1800).")
    p.add_argument("--queue-timeout", help="Default QUEUED deadline (e.g. 1h, 3600).")
    p.add_argument("--verify-timeout", help="Default verify timeout duration (e.g. 10m).")
    p.add_argument("--planner-grace", help="WAITING_PLANNER alert grace duration (e.g. 10m).")
    p.add_argument("--max-retries", type=int, help="Max auto-retries for spawn timeout with unchanged workspace snapshot (default: 1).")
    p.add_argument("--codex-bin", help="Pinned codex binary supporting `queue --resume`.")
    p.add_argument("--dsh-bin", help="Pinned dsh CLI binary.")
    p.add_argument("--install-reaper", action="store_true", help="Install the single global launchd reaper plist.")
    p.add_argument(
        "--install-agent-rules",
        action="store_true",
        help="Idempotently add/update the marked agentbus block in the repo root AGENTS.md.",
    )
    p.set_defaults(func=_cmd_init)
