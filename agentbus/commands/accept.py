from __future__ import annotations

from .review import _review_run


def _cmd_accept(args) -> int:
    return _review_run(args, "accepted")


def register(sub) -> None:
    p = sub.add_parser("accept", help="Accept a terminal run's result (clears WAITING_PLANNER/STALLED).")
    p.add_argument("--run", required=True, help="Run ID to accept.")
    p.add_argument("--note", help="Optional acceptance note stored with the run_accepted event.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_accept)
