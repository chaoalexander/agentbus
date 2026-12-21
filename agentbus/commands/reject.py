from __future__ import annotations

from .review import _review_run


def _cmd_reject(args) -> int:
    return _review_run(args, "rejected")


def register(sub) -> None:
    p = sub.add_parser("reject", help="Reject a terminal run's result with a reason (clears WAITING_PLANNER/STALLED).")
    p.add_argument("--run", required=True, help="Run ID to reject.")
    p.add_argument("--reason", required=True, help="Why the result is rejected (required, non-empty).")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_reject)
