from __future__ import annotations

from ..explain import _cmd_why


def register(sub) -> None:
    p = sub.add_parser("why", help="Show the complete causal timeline for a run.")
    p.add_argument("run_id", help="Run ID to explain.")
    p.add_argument("--json", action="store_true", help="Output JSON.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_why)
