from __future__ import annotations

import argparse

from ..demo import run_demo


def _cmd_demo(args: argparse.Namespace) -> int:
    return run_demo(keep=args.keep)


def register(sub) -> None:
    p = sub.add_parser("demo", help="Run an isolated fake planner + fake worker loop (no real sessions).")
    p.add_argument("--keep", action="store_true", help="Keep the temporary demo workspace for inspection.")
    p.set_defaults(func=_cmd_demo)
