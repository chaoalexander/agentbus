from __future__ import annotations

import argparse

from . import __version__
from .commands import accept, cancel, claim, demo, dispatch, doctor, done, dsh_options, init, internal, ls, planner_replied, reject, why
from .explain import _print_json
from .preflight import PreflightError
from .registry import ProjectError

COMMAND_MODULES = (init, dispatch, dsh_options, claim, done, ls, cancel, why, accept, reject, planner_replied, doctor, demo, internal)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="agentbus",
        description="Minimal, project-isolated, zero-polling task bus for local coding agents.",
    )
    parser.add_argument("--version", action="version", version=f"agentbus {__version__}")
    sub = parser.add_subparsers(
        dest="command",
        required=True,
        metavar="{init,dispatch,dsh-options,claim,done,ls,cancel,why,accept,reject,planner-replied,doctor,demo}",
    )
    for module in COMMAND_MODULES:
        module.register(sub)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except PreflightError as exc:
        _print_json(exc.to_dict(), err=True)
        return 2
    except (ProjectError, ValueError) as exc:
        _print_json({"ok": False, "error_code": "error", "message": str(exc)}, err=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
