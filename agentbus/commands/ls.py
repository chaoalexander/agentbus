from __future__ import annotations

from pathlib import Path
from typing import Any
import argparse, hashlib, json, math, os, sqlite3, sys, time

from ..config import agentbus_home
from ..events import derive_run_status
from ..explain import _print_json
from ..gitinfo import resolve_git_location
from ..i18n import t
from ..reaper import is_reaper_loaded
from ..registry import ProjectError, list_projects, read_project_marker, resolve_project
from ..store import connect_bus
from ..wake import drain_outbox_for_project

_URGENT_FLAGS = frozenset({"WAKE_UNCONSUMED", "STALLED", "DEAD_OUTBOX", "MANUAL_WAKE", "PLANNER_MAY_BE_CLOSED"})
_RED, _RESET = "\x1b[31m", "\x1b[0m"


def _connect_watch(path: Path) -> sqlite3.Connection:
    # Normal connection + SQL-level query_only: participates in WAL locking for a consistent
    # snapshot without ever writing (and busy waits are bounded to ~500ms).
    conn = sqlite3.connect(str(path), timeout=0.5, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=500")
    conn.execute("PRAGMA query_only=ON")
    return conn


def _collect_project_rows(
    project_id: str, codex_bin_cfg: str | None, now: int, *, conn=None
) -> list[dict[str, Any]]:
    owned = conn is None
    if owned:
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
        if owned:
            conn.close()


def _render_ls_rows(rows: list[dict[str, Any]], *, color: bool = False) -> str:
    if not rows:
        return "(no runs)"
    out = [f"{'PROJECT':<14} {'RUN':<18} {'ATTEMPT':<21} {'TO':<6} {'STATE':<12} {'FLAGS':<30} {'ACCEPT':<11} SUMMARY"]
    for item in rows:
        flags = ",".join(item["flags"]) if item["flags"] else "-"
        pad = " " * max(0, 30 - len(flags))
        if color and item["flags"]:
            flags = ",".join((_RED + f + _RESET) if f in _URGENT_FLAGS else f for f in item["flags"]) + pad
        else:
            flags = f"{flags:<30}"
        accept = item.get("acceptance") or "-"; summary = item["summary"].replace("\n", " ")[:60]
        out.append(
            f"{item['project_id']:<14} {item['run_id']:<18} {item['attempt_id']:<21} "
            f"{item['target']:<6} {item['state']:<12} {flags} {accept:<11} {summary}"
        )
    return "\n".join(out)


def _registry_ids(sql: str = "SELECT project_id FROM projects ORDER BY project_id ASC", params: tuple = ()) -> list[str]:
    reg = agentbus_home() / "registry.sqlite"
    if not reg.is_file(): return []
    con = _connect_watch(reg)
    try: return [r[0] for r in con.execute(sql, params)]
    finally: con.close()


def _readonly_projects(args: argparse.Namespace) -> list[str]:
    if args.all:
        return _registry_ids()
    loc = resolve_git_location(Path.cwd())
    marker = read_project_marker(loc.git_common_dir) if loc is not None else None
    chosen = (args.project or os.environ.get("AGENTBUS_PROJECT") or "").strip()
    if chosen:
        if marker is not None and marker["project_id"] == chosen: return [chosen]
        if _registry_ids("SELECT 1 FROM projects WHERE project_id = ?", (chosen,)): return [chosen]
        raise ProjectError(f"project '{chosen}' is not registered (fail-closed)")
    if loc is None: raise ProjectError(f"{Path.cwd()} is not inside a git repository (fail-closed)")
    if marker is None:
        raise ProjectError(f"git repository {loc.main_root} is not initialized (missing .git/agentbus.json); run `agentbus init` first")
    return [marker["project_id"]]


def _parse_interval(raw: str) -> float:
    text = str(raw).strip().lower()
    try: value = float(text[:-2]) / 1000.0 if text.endswith("ms") else float(text[:-1] if text.endswith("s") else text)
    except ValueError as exc: raise ValueError(t("watch.err_interval_syntax", raw=raw)) from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(t("watch.err_interval_value", raw=raw))
    return value


def _watch_frame(rows: list[dict[str, Any]], *, now: int, interval: float, all_projects: bool) -> str:
    scope = t("watch.scope.all") if all_projects else t("watch.scope.current")
    ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now))
    header = t("watch.header", ts=ts, interval=interval, scope=scope)
    return "\x1b[2J\x1b[H" + header + "\n" + _render_ls_rows(rows, color=True) + "\n"


def _run_ls_watch(args: argparse.Namespace, interval: float) -> int:
    project_ids = _readonly_projects(args)
    conns: dict[str, sqlite3.Connection] = {}
    interactive = sys.stdout.isatty() and not args.json
    hidden = False
    last_hash: str | None = None
    try:
        for pid in project_ids:
            path = agentbus_home() / "projects" / pid / "bus.sqlite"
            if path.is_file():
                conns[pid] = _connect_watch(path)
        if interactive:
            sys.stdout.write("\x1b[?25l")
            sys.stdout.flush()
            hidden = True
        while True:
            now = int(time.time())
            rows: list[dict[str, Any]] = []
            busy = False
            for pid, conn in conns.items():
                try:
                    rows.extend(_collect_project_rows(pid, None, now, conn=conn))
                except sqlite3.OperationalError as exc:
                    msg = str(exc).lower()
                    if "locked" in msg or "busy" in msg:
                        busy = True
                        break
                    raise
            if not busy:
                if args.json:
                    payload = {
                        "ok": True,
                        "generated_at": now,
                        "interval_s": interval,
                        "read_only": True,
                        "all": bool(args.all),
                        "runs": rows,
                    }
                    sys.stdout.write(json.dumps(payload, ensure_ascii=False) + "\n")
                    sys.stdout.flush()
                else:
                    digest = hashlib.sha256(
                        json.dumps(rows, sort_keys=True, ensure_ascii=False).encode()
                    ).hexdigest()
                    if digest != last_hash:
                        sys.stdout.write(_watch_frame(rows, now=now, interval=interval, all_projects=args.all))
                        sys.stdout.flush()
                        last_hash = digest
            time.sleep(interval)
    except KeyboardInterrupt:
        return 0
    finally:
        for conn in conns.values():
            try:
                conn.close()
            except Exception:
                pass
        if hidden:
            sys.stdout.write("\x1b[0m\x1b[?25h\n")
            sys.stdout.flush()


def _cmd_ls(args: argparse.Namespace) -> int:
    if args.watch:
        if (os.environ.get("CODEX_THREAD_ID") or os.environ.get("CODEX_SESSION_ID")) and not args.force:
            print(t("watch.err_agent"), file=sys.stderr)
            return 2
        if not sys.stdout.isatty() and not args.json:
            print(t("watch.err_tty"), file=sys.stderr)
            return 2
        try:
            interval = _parse_interval(args.interval)
        except ValueError as exc:
            print(t("watch.err_prefix", msg=exc), file=sys.stderr)
            return 2
        return _run_ls_watch(args, interval)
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

    print(_render_ls_rows(rows))
    if not reaper_loaded and sys.platform == "darwin":
        print(t("ls.reaper_warning"), file=sys.stderr)
    return 0


def register(sub) -> None:
    p = sub.add_parser("ls", help="List runs in the current project (or --all projects).")
    p.add_argument("--all", action="store_true", help="Show runs across all registered projects.")
    p.add_argument("--json", action="store_true", help="Output JSON (with --watch: one NDJSON object per tick).")
    p.add_argument("--watch", action="store_true", help="Read-only foreground refresh (humans/TTY; Ctrl-C to quit).")
    p.add_argument("--interval", default="3", help="--watch refresh interval in seconds (default: 3; e.g. 0.5, 3s, 500ms).")
    p.add_argument("--force", action="store_true", help="Override the agent-environment refusal for --watch.")
    p.add_argument("--project", help="Explicit project ID override.")
    p.set_defaults(func=_cmd_ls)
