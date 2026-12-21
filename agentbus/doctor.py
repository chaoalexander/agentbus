from __future__ import annotations

import os
import plistlib
import platform
import sys
import time
from pathlib import Path
from typing import Any

from . import __version__
from .adapters.codex import resolve_codex_bin
from .agent_rules import agent_rules_path, has_agent_rules
from .adapters.dsh import resolve_dsh_bin, verify_dsh_profile
from .agents import AgentsConfig, AgentsConfigError, agents_config_path, load_agents_config
from .config import REAPER_LABEL, REAPER_PLIST_PATH, agentbus_home
from .events import derive_run_status
from .gitinfo import resolve_git_location
from .i18n import t
from .registry import ProjectError, ProjectRecord, get_project, list_projects
from .reaper import is_reaper_loaded
from .store import connect_bus


def _check_reaper(add) -> None:
    if sys.platform != "darwin":
        add(
            "reaper",
            "launchd",
            "warn",
            f"launchd LaunchAgent is macOS-only; on {sys.platform} schedule `agentbus _reap` "
            "(cron or systemd timer) so timeouts, async verify, and outbox retries run",
        )
        return
    expected_root = str(Path(__file__).resolve().parents[1])
    plist = REAPER_PLIST_PATH
    if not plist.is_file():
        add(
            "reaper",
            "plist",
            "warn",
            f"{plist} not installed; timeouts and async verify will not run automatically",
            "agentbus init --install-reaper",
        )
        return
    try:
        data = plistlib.loads(plist.read_bytes())
        env_vars = data.get("EnvironmentVariables") or {}
        pp = str(env_vars.get("PYTHONPATH") or "")
        first = pp.split(os.pathsep)[0] if pp else ""
    except Exception as exc:
        add("reaper", "plist", "warn", f"cannot parse {plist}: {exc}", "agentbus init --install-reaper")
        return
    if first and first != expected_root:
        add(
            "reaper",
            "plist",
            "warn",
            f"{plist} PYTHONPATH points to {first}, but this source checkout is {expected_root}",
            "re-run `agentbus init --install-reaper` from the current source checkout",
        )
    if is_reaper_loaded():
        add("reaper", "loaded", "ok", f"{REAPER_LABEL} is loaded (StartInterval=30)", data={"plist": str(plist)})
    else:
        add("reaper", "loaded", "warn", f"{REAPER_LABEL} is not loaded", "agentbus init --install-reaper")


def _check_agents(add, cfg: AgentsConfig, probe_cfg: dict[str, Any]) -> None:
    for agent_id, spec in sorted(cfg.agents.items()):
        if spec.spawn is not None:
            if spec.spawn.kind == "dsh-headless":
                dsh_bin, notes = resolve_dsh_bin(
                    probe_cfg.get("dsh_bin"), spec.spawn, base_dir=cfg.base_dir
                )
                profile = str(probe_cfg.get("dsh_profile", "headless"))
                if dsh_bin is None:
                    add(
                        "agents",
                        f"{agent_id}.spawn",
                        "fail",
                        f"dsh binary not found ({'; '.join(notes)})",
                        "set AGENTBUS_DSH_BIN=/path/to/dsh or fix [agents.dsh.spawn].bin in agents.toml",
                        {"checked": notes},
                    )
                else:
                    ok, detail = verify_dsh_profile(dsh_bin, profile)
                    add(
                        "agents",
                        f"{agent_id}.spawn",
                        "ok" if ok else "fail",
                        f"{dsh_bin} profile={profile}: {detail}",
                        None if ok else f"verify `{dsh_bin} --profile {profile} --help`",
                        {"bin": dsh_bin, "profile": profile},
                    )
            else:
                add(
                    "agents",
                    f"{agent_id}.spawn",
                    "fail",
                    f"unsupported spawn adapter kind {spec.spawn.kind!r}",
                )
        else:
            is_warn = spec.mode == "spawn"
            add(
                "agents",
                f"{agent_id}.spawn",
                "warn" if is_warn else "ok",
                f"spawn adapter not configured for '{agent_id}' (spawn requests degrade to pull)"
                + ("; mode='spawn' therefore degrades" if is_warn else ""),
                "declare [agents.<id>.spawn] in agents.toml or use pull mode" if is_warn else None,
            )

        if spec.send is not None:
            if spec.send.kind == "codex-queue":
                codex_bin, notes = resolve_codex_bin(
                    probe_cfg.get("codex_bin"), spec.send, base_dir=cfg.base_dir
                )
                if codex_bin is None:
                    add(
                        "agents",
                        f"{agent_id}.send",
                        "fail",
                        f"codex binary implementing the declared send probe not found ({'; '.join(notes)})",
                        "set AGENTBUS_CODEX_BIN=/path/to/codex or fix [agents.<id>.send].bin in agents.toml",
                        {"checked": notes},
                    )
                else:
                    add(
                        "agents",
                        f"{agent_id}.send",
                        "ok",
                        f"{codex_bin} supports the declared codex-queue probe",
                        data={"bin": codex_bin},
                    )
            elif spec.send.kind == "dsh-host":
                add(
                    "agents",
                    f"{agent_id}.send",
                    "ok",
                    "dsh-host send adapter declared (optional, best-effort: random local port + derived cookie; "
                    "any failure degrades to notification + pasteable text)",
                    data={"kind": "dsh-host"},
                )
            else:
                add(
                    "agents",
                    f"{agent_id}.send",
                    "fail",
                    f"unsupported send adapter kind {spec.send.kind!r}",
                )
        else:
            add(
                "agents",
                f"{agent_id}.send",
                "warn",
                f"send adapter not configured for '{agent_id}': wakes degrade to notification + "
                "pasteable text (MANUAL_WAKE)",
                "declare [agents.<id>.send] in agents.toml",
            )


def _check_project(add, proj: ProjectRecord, now: int) -> None:
    try:
        conn = connect_bus(proj.project_id)
    except Exception as exc:
        add(
            "projects",
            proj.project_id,
            "fail",
            f"cannot open bus db: {exc}",
            f"check permissions under {agentbus_home()}/projects/{proj.project_id}",
        )
        return
    try:
        runs = conn.execute(
            "SELECT * FROM runs ORDER BY created_at DESC, run_id DESC LIMIT 500"
        ).fetchall()
        counts = {
            "runs": len(runs),
            "queue_expired": 0,
            "stalled": 0,
            "wake_unconsumed": 0,
            "outbox_pending": 0,
            "outbox_dead": 0,
            "outbox_manual": 0,
        }
        for r in runs:
            derived = derive_run_status(conn, r, now=now)
            if derived["queue_expired"]:
                counts["queue_expired"] += 1
            if derived["stalled"]:
                counts["stalled"] += 1
            if derived.get("wake_unconsumed"):
                counts["wake_unconsumed"] += 1
            if derived["dead_outbox"]:
                counts["outbox_dead"] += 1
            if derived.get("manual_outbox", 0):
                counts["outbox_manual"] += 1
            if derived["pending_outbox"]:
                counts["outbox_pending"] += 1
    except Exception as exc:
        add("projects", proj.project_id, "fail", f"failed to inspect bus db: {exc}")
        return
    finally:
        conn.close()

    issues = [
        name
        for name in ("queue_expired", "stalled", "wake_unconsumed", "outbox_dead", "outbox_manual", "outbox_pending")
        if counts[name]
    ]
    if issues:
        detail = (
            f"{counts['runs']} runs; needs attention: "
            + ", ".join(f"{name}={counts[name]}" for name in issues)
        )
        add(
            "projects",
            proj.project_id,
            "warn",
            detail,
            f"inspect `agentbus ls --project {proj.project_id}` and `agentbus why <run-id> --project {proj.project_id}`",
            counts,
        )
    else:
        add("projects", proj.project_id, "ok", f"{counts['runs']} runs; no pending/dead wakes or expiries", data=counts)


def run_doctor(project_id: str | None = None) -> dict[str, Any]:
    ts = int(time.time())
    checks: list[dict[str, Any]] = []

    def add(
        area: str,
        name: str,
        status: str,
        detail: str,
        fix: str | None = None,
        data: dict[str, Any] | None = None,
    ) -> None:
        checks.append(
            {
                "area": area,
                "name": name,
                "status": status,
                "detail": detail,
                "fix": fix,
                "data": data or {},
            }
        )

    py_ok = sys.version_info >= (3, 11)
    add(
        "runtime",
        "python",
        "ok" if py_ok else "fail",
        f"python {platform.python_version()} on {sys.platform}",
        None if py_ok else "install Python 3.11 or newer",
    )
    add("runtime", "version", "ok", f"agentbus {__version__} ({Path(__file__).resolve().parent})")

    home = agentbus_home()
    if home.exists():
        mode = oct(home.stat().st_mode & 0o777)
        writable = os.access(home, os.W_OK)
        add(
            "runtime",
            "home",
            "ok" if writable else "fail",
            f"{home} (mode {mode})",
            None if writable else f"fix permissions on {home}",
        )
    else:
        add(
            "runtime",
            "home",
            "warn",
            f"{home} does not exist yet",
            "run `agentbus init <alias> --install-reaper` inside a git repository",
        )

    target_proj: ProjectRecord | None = None
    if project_id is not None:
        target_proj = get_project(project_id)
        if target_proj is None:
            raise ProjectError(f"project '{project_id}' is not registered (fail-closed)")

    cfg: AgentsConfig | None = None
    try:
        cfg = load_agents_config()
    except AgentsConfigError as exc:
        add(
            "agents",
            "config",
            "fail",
            str(exc),
            f"fix TOML syntax/keys in {agents_config_path()} or unset AGENTBUS_AGENTS_TOML",
        )
    if cfg is not None:
        desc = (
            ", ".join(
                f"{aid}(mode={spec.mode}, spawn={spec.spawn.kind if spec.spawn else '-'}, "
                f"send={spec.send.kind if spec.send else '-'})"
                for aid, spec in sorted(cfg.agents.items())
            )
            or "(none)"
        )
        add(
            "agents",
            "config",
            "ok",
            f"source={cfg.source}; {desc}",
            data={"source": cfg.source, "agents": {aid: spec.summary() for aid, spec in cfg.agents.items()}},
        )
        probe_cfg = target_proj.config if target_proj is not None else {}
        _check_agents(add, cfg, probe_cfg)

    _check_reaper(add)

    rules_root: Path | None = None
    if target_proj is not None:
        rules_root = target_proj.root_path
    else:
        loc = resolve_git_location(Path.cwd())
        if loc is not None and (loc.git_common_dir / "agentbus.json").is_file():
            rules_root = loc.main_root
    if rules_root is not None:
        rules_ok = has_agent_rules(rules_root)
        add(
            "agents",
            "rules",
            "ok" if rules_ok else "warn",
            f"{agent_rules_path(rules_root)} {'contains' if rules_ok else 'is missing'} the marked agentbus block",
            None if rules_ok else "agentbus init --install-agent-rules",
            {"path": str(agent_rules_path(rules_root)), "present": rules_ok},
        )

    projects = [target_proj] if target_proj is not None else list_projects()
    if not projects:
        add(
            "projects",
            "registry",
            "warn",
            "no projects registered",
            "run `agentbus init <alias> --install-reaper` inside a git repository",
        )
    for p in projects:
        _check_project(add, p, ts)

    if os.environ.get("AGENTBUS_CALLER"):
        add("caller", "env", "ok", f"AGENTBUS_CALLER={os.environ['AGENTBUS_CALLER']}")
    elif os.environ.get("CODEX_THREAD_ID"):
        add(
            "caller",
            "env",
            "ok",
            f"CODEX_THREAD_ID detected: auto caller codex:{os.environ['CODEX_THREAD_ID']}",
        )
    else:
        add(
            "caller",
            "env",
            "ok",
            "no CODEX_THREAD_ID/AGENTBUS_CALLER here (normal for humans or MCP resident servers); "
            "pass `--from codex:<thread-uuid>` explicitly",
        )

    summary = {
        status: sum(1 for c in checks if c["status"] == status)
        for status in ("ok", "warn", "fail")
    }
    return {
        "ok": summary["fail"] == 0,
        "version": __version__,
        "generated_at": ts,
        "agents_config_source": cfg.source if cfg is not None else None,
        "checks": checks,
        "summary": summary,
    }


def format_doctor(result: dict[str, Any]) -> str:
    lines = [
        f"agentbus doctor {result['version']}  "
        f"({time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(result['generated_at']))})"
    ]
    for c in result["checks"]:
        lines.append(f"[{c['status'].upper():<4}] {c['area']}.{c['name']}: {c['detail']}")
        if c.get("fix"):
            lines.append(f"       {t('doctor.fix_prefix')}{c['fix']}")
    s = result["summary"]
    lines.append(
        f"summary: {'OK' if result['ok'] else 'PROBLEMS FOUND'} "
        f"({s['ok']} ok, {s['warn']} warn, {s['fail']} fail)"
    )
    return "\n".join(lines)
