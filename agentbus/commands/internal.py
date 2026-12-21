from __future__ import annotations

import argparse
import json

from ..adapters.dsh import run_dsh_wrapper
from ..explain import _print_json
from ..reaper import reap_all_projects
from ..verify import run_verify_worker


def _cmd_internal_reap(args: argparse.Namespace) -> int:
    res = reap_all_projects(spawn_workers=not args.no_spawn)
    if args.json:
        _print_json({"ok": True, "results": res})
    return 0


def _cmd_internal_verify(args: argparse.Namespace) -> int:
    return run_verify_worker(args.project, args.attempt)


def _cmd_internal_spawn_dsh(args: argparse.Namespace) -> int:
    return run_dsh_wrapper(args.project, args.attempt)


def register(sub) -> None:
    p_reap = sub.add_parser("_reap")
    p_reap.add_argument("--no-spawn", action="store_true")
    p_reap.add_argument("--json", action="store_true")
    p_reap.set_defaults(func=_cmd_internal_reap)

    p_verify = sub.add_parser("_verify")
    p_verify.add_argument("--project", required=True)
    p_verify.add_argument("--attempt", required=True)
    p_verify.set_defaults(func=_cmd_internal_verify)

    p_spawn = sub.add_parser("_spawn_dsh")
    p_spawn.add_argument("--project", required=True)
    p_spawn.add_argument("--attempt", required=True)
    p_spawn.set_defaults(func=_cmd_internal_spawn_dsh)
