from __future__ import annotations

import argparse
import json

from ..doctor import format_doctor, run_doctor
from ..explain import _print_json


def _cmd_doctor(args: argparse.Namespace) -> int:
    result = run_doctor(project_id=args.project)
    if args.json:
        _print_json(result)
    else:
        print(format_doctor(result))
    return 0 if result["ok"] else 1


def register(sub) -> None:
    p = sub.add_parser("doctor", help="Check runtime, adapters, reaper, and registered projects.")
    p.add_argument("--project", help="Check only this project id.")
    p.add_argument("--json", action="store_true", help="Output JSON.")
    p.set_defaults(func=_cmd_doctor)
