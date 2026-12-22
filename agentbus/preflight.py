from __future__ import annotations

import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .adapters import dsh_exec, dsh_host
from .adapters.codex import resolve_codex_bin
from .adapters.dsh import build_dsh_argv, resolve_dsh_bin, verify_dsh_profile
from .agents import AgentsConfig, AgentsConfigError, load_agents_config
from .config import (
    DEFAULT_DSH_MODEL,
    DEFAULT_DSH_REASONING_EFFORT,
    REASONING_EFFORT_CHOICES,
    parse_duration,
    project_dir,
    split_dsh_model,
)
from .dsh_sessions import find_agent_preset_event
from .gitinfo import resolve_git_location
from .registry import ProjectRecord

SUPPORTED_CALLERS = ("codex",)


class PreflightError(RuntimeError):
    def __init__(self, code: str, message: str, fix_command: str | None = None, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.fix_command = fix_command
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": False,
            "error_code": self.code,
            "message": self.message,
            "fix_command": self.fix_command,
            "details": self.details,
        }


@dataclass(frozen=True)
class DispatchPlan:
    target_agent: str
    requested_mode: str
    dispatch_mode: str
    degraded: str | None
    warnings: tuple[str, ...]
    target_profile: str | None
    spawn_transport: str | None
    spawn_transport_reason: str | None
    target_model: str | None
    target_reasoning_effort: str | None
    caller_agent: str
    caller_session_id: str
    caller_cwd: str
    work_dir: str
    prompt_text: str
    dsh_session_id: str | None
    permission_mode: str | None
    approval_policy: str | None
    lease_s: int
    queue_timeout_s: int
    verify_cmd: str | None
    verify_timeout_s: int
    planner_grace_s: int
    max_auto_retries: int
    dsh_bin: str | None
    spawn_command: list[str] | None = None
    agents_source: str = "builtin"
    host_session: str | None = None
    host_session_match: dict[str, Any] | None = None
    host_create_new: bool = False


def parse_caller(raw_caller: str | None) -> tuple[str, str]:
    value = raw_caller or os.environ.get("AGENTBUS_CALLER")
    if not value:
        thread_id = os.environ.get("CODEX_THREAD_ID", "").strip()
        if thread_id:
            value = f"codex:{thread_id}"
    if not value:
        raise PreflightError(
            "missing_caller",
            "caller session is required so agentbus knows who to wake (fail-closed)",
            fix_command=(
                "pass --from codex:<thread-uuid> (Codex shell tool subprocesses auto-detect CODEX_THREAD_ID; "
                "MCP resident servers do not inherit it and must pass --from explicitly) "
                "or export AGENTBUS_CALLER=codex:<thread-uuid>"
            ),
        )
    if ":" not in value:
        raise PreflightError(
            "invalid_caller",
            f"invalid --from value {value!r}; expected <agent>:<session_id>",
            fix_command="use --from codex:<thread-uuid>",
        )
    agent, sid = value.split(":", 1)
    agent = agent.strip().lower()
    sid = sid.strip()
    if agent not in SUPPORTED_CALLERS:
        raise PreflightError(
            "unsupported_caller",
            f"caller agent {agent!r} is not supported; supported: {', '.join(SUPPORTED_CALLERS)}",
            fix_command="use --from codex:<thread-uuid>",
        )
    if not sid:
        raise PreflightError(
            "empty_caller_session",
            "caller session_id cannot be empty",
            fix_command="use --from codex:<thread-uuid>",
        )
    return agent, sid


def _norm_cwd(raw: Any) -> str:
    text = str(raw or "").strip()
    if not text:
        return ""
    try:
        return os.path.realpath(os.path.expanduser(text))
    except OSError:
        return os.path.normpath(text)


HOST_AUTO_MATCH_MAX_AGE_MS = 24 * 3600 * 1000


def _fmt_updated_at(raw_ms: Any) -> str:
    try:
        ms = int(raw_ms)
    except (TypeError, ValueError):
        return "-"
    if ms <= 0:
        return "-"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ms / 1000.0))


def _session_candidate(item: dict[str, Any]) -> dict[str, Any]:
    projections = item.get("projections") if isinstance(item.get("projections"), dict) else {}
    values = projections.get("values") if isinstance(projections.get("values"), dict) else {}
    raw_updated = item.get("updatedAt")
    return {
        "session_id": item.get("sessionId"),
        "cwd": item.get("cwd"),
        "title": values.get("title") if isinstance(values, dict) else None,
        "running": bool(item.get("running")),
        "blank": bool(item.get("blank")),
        "updated_at": raw_updated,
        "updated_at_local": _fmt_updated_at(raw_updated),
    }


def _load_agents_or_raise() -> AgentsConfig:
    try:
        return load_agents_config()
    except AgentsConfigError as exc:
        raise PreflightError(
            "agents_config_invalid",
            str(exc),
            fix_command="fix the agents.toml file or unset AGENTBUS_AGENTS_TOML",
        ) from exc


def run_dispatch_preflight(
    *,
    project: ProjectRecord,
    cwd: Path,
    target_agent: str,
    prompt_file: Path,
    caller_raw: str | None,
    model: str | None,
    profile: str | None,
    dsh_session_id: str | None,
    approval_policy: str | None,
    permission_mode: str | None,
    lease_raw: str | None,
    queue_timeout_raw: str | None,
    verify_cmd: str | None,
    verify_timeout_raw: str | None,
    max_retries_override: int | None,
    mode: str | None = None,
    match_host_cwd: bool = False,
    check_live_codex: bool = True,
    reasoning_effort: str | None = None,
    work_dir: str | Path | None = None,
) -> DispatchPlan:
    agents_cfg = _load_agents_or_raise()
    target = target_agent.strip().lower()
    supported_targets = agents_cfg.supported_targets()
    if target != "pull" and agents_cfg.get(target) is None:
        raise PreflightError(
            "unsupported_target",
            f"target agent {target!r} is not configured; supported: {', '.join(supported_targets)}",
            fix_command=f"agentbus dispatch --to pull --prompt-file {prompt_file}",
            details={"supported_targets": supported_targets},
        )
    if mode is not None and mode.strip().lower() not in ("pull", "spawn", "host"):
        raise PreflightError(
            "invalid_mode",
            f"invalid --mode {mode!r}; supported: pull, spawn, host",
            fix_command=f"agentbus dispatch --to {target} --mode pull --prompt-file {prompt_file}",
        )

    caller_agent, caller_session_id = parse_caller(caller_raw)

    if not prompt_file.is_file():
        raise PreflightError(
            "prompt_file_missing",
            f"prompt file does not exist: {prompt_file}",
        )
    prompt_text = prompt_file.read_text(encoding="utf-8")
    if not prompt_text.strip():
        raise PreflightError(
            "prompt_file_empty",
            f"prompt file is empty: {prompt_file}",
        )

    work_dir_arg_given = work_dir is not None
    if work_dir is not None:
        raw_work = str(work_dir).strip()
        if not raw_work:
            raise PreflightError(
                "cwd_not_found",
                "--cwd cannot be empty",
                fix_command="pass an existing directory with --cwd DIR, or omit --cwd for the project root",
            )
        cand = Path(raw_work).expanduser()
        if not cand.is_absolute():
            cand = cwd / cand
        try:
            resolved_work_dir = cand.resolve(strict=True)
        except OSError as exc:
            raise PreflightError(
                "cwd_not_found",
                f"--cwd does not exist: {cand}",
                fix_command="pass an existing directory with --cwd DIR, or omit --cwd for the project root",
                details={"cwd": str(cand)},
            ) from exc
        if not resolved_work_dir.is_dir():
            raise PreflightError(
                "cwd_not_directory",
                f"--cwd is not a directory: {resolved_work_dir}",
                fix_command="pass a directory with --cwd DIR, or omit --cwd for the project root",
                details={"cwd": str(resolved_work_dir)},
            )
    else:
        cfg_work = str(project.config.get("work_dir") or "").strip()
        if cfg_work:
            cand = Path(cfg_work).expanduser()
            if not cand.is_absolute():
                cand = cwd / cand
            resolved_work_dir = cand.resolve()
            if not resolved_work_dir.is_dir():
                raise PreflightError(
                    "cwd_not_directory",
                    f"configured work_dir is not a directory: {resolved_work_dir}",
                    fix_command="fix the project work_dir config or pass --cwd DIR",
                    details={"cwd": str(resolved_work_dir)},
                )
        else:
            resolved_work_dir = project.root_path.resolve()

    try:
        lease_s = parse_duration(lease_raw) if lease_raw else int(project.config["lease_s"])
        queue_timeout_s = (
            parse_duration(queue_timeout_raw)
            if queue_timeout_raw
            else int(project.config.get("queue_timeout_s", 3600))
        )
        verify_timeout_s = (
            parse_duration(verify_timeout_raw)
            if verify_timeout_raw
            else int(project.config["verify_timeout_s"])
        )
    except ValueError as exc:
        raise PreflightError("invalid_duration", str(exc)) from exc

    planner_grace_s = int(project.config["planner_grace_s"])
    max_auto_retries = (
        int(max_retries_override)
        if max_retries_override is not None
        else int(project.config["max_auto_retries"])
    )
    if max_auto_retries < 0:
        raise PreflightError("invalid_retries", "--max-retries must be >= 0")

    warnings: list[str] = []

    # Resolve how the target agent is driven. pull is the default for every agent;
    # spawn is opt-in via agents.toml or --mode spawn, and degrades to pull when
    # the spawn adapter is not configured.
    degraded: str | None = None
    if target == "pull":
        if mode is not None and mode.strip().lower() != "pull":
            raise PreflightError(
                "mode_conflict",
                "--to pull only supports pull mode",
                fix_command=f"use --to dsh --mode {mode.strip().lower()} or pick a configured agent",
            )
        requested_mode = "pull"
        dispatch_mode = "pull"
    else:
        spec = agents_cfg.get(target)
        assert spec is not None
        requested_mode = (mode or spec.mode).strip().lower()
        if requested_mode == "spawn" and spec.spawn is None:
            dispatch_mode = "pull"
            degraded = (
                f"spawn adapter for '{target}' is not configured in {agents_cfg.source}; "
                "degraded to pull mode (manual claim)"
            )
            warnings.append(degraded)
        elif requested_mode == "host" and (spec.send is None or spec.send.kind != "dsh-host"):
            dispatch_mode = "pull"
            degraded = (
                f"host send adapter (kind = 'dsh-host') for '{target}' is not configured in {agents_cfg.source}; "
                "degraded to pull mode (manual claim)"
            )
            warnings.append(degraded)
        else:
            dispatch_mode = requested_mode

    # Caller wake capability: missing send adapter degrades to manual paste text
    # at completion time instead of failing dispatch.
    caller_spec = agents_cfg.get(caller_agent)
    send_adapter = caller_spec.send if caller_spec is not None else None
    if send_adapter is None:
        warnings.append(
            f"send adapter for caller agent '{caller_agent}' is not configured in {agents_cfg.source}; "
            "terminal wakes will degrade to notification + pasteable text (MANUAL_WAKE)"
        )
    elif check_live_codex and send_adapter.kind == "codex-queue":
        resolved_codex, codex_notes = resolve_codex_bin(
            project.config.get("codex_bin"), send_adapter, base_dir=agents_cfg.base_dir
        )
        if resolved_codex is None:
            raise PreflightError(
                "codex_queue_unavailable",
                "no codex binary implementing the declared send adapter was found",
                fix_command="set AGENTBUS_CODEX_BIN=/path/to/codex or declare [agents.codex.send] in agents.toml",
                details={"checked": codex_notes},
            )

    def _dsh_model_selection() -> tuple[str, str]:
        raw = model if model is not None else str(project.config.get("dsh_model") or DEFAULT_DSH_MODEL)
        try:
            provider, model_id = split_dsh_model(raw)
        except ValueError as exc:
            raise PreflightError(
                "invalid_model",
                str(exc),
                fix_command=f"--model {DEFAULT_DSH_MODEL}",
            ) from exc
        effort = (
            reasoning_effort
            if reasoning_effort is not None
            else str(project.config.get("dsh_reasoning_effort") or DEFAULT_DSH_REASONING_EFFORT)
        ).strip().lower()
        if effort not in REASONING_EFFORT_CHOICES:
            raise PreflightError(
                "invalid_reasoning_effort",
                f"invalid --reasoning-effort {effort!r}; choices: {', '.join(REASONING_EFFORT_CHOICES)}",
                fix_command="--reasoning-effort high",
            )
        return f"{provider}/{model_id}", effort

    target_profile: str | None = None
    spawn_transport: str | None = None
    spawn_transport_reason: str | None = None
    target_model: str | None = None
    target_reasoning_effort: str | None = None
    resolved_dsh: str | None = None
    eff_perm: str | None = None
    eff_approval: str | None = None
    spawn_command: list[str] | None = None
    host_session: str | None = None
    host_session_match: dict[str, Any] | None = None
    host_create_new = False

    if dispatch_mode == "spawn":
        spec = agents_cfg.get(target)
        assert spec is not None and spec.spawn is not None
        target_model, target_reasoning_effort = _dsh_model_selection()
        pinned = str(project.config.get("dsh_profile", "headless"))
        allowed = list(project.config.get("dsh_allowed_profiles") or [pinned])
        chosen_profile = (profile or pinned).strip()
        if chosen_profile == "desktop":
            raise PreflightError(
                "profile_forbidden",
                "dsh profile 'desktop' is managed exclusively by the Electron app and cannot be spawned headless",
                fix_command=f"omit --profile (uses pinned '{pinned}') or use --to pull for a live desktop window",
            )
        if chosen_profile not in allowed:
            raise PreflightError(
                "profile_not_pinned",
                f"dsh profile {chosen_profile!r} is not in allowed profiles {allowed}",
                fix_command=f"use --profile {pinned} (or omit --profile)",
                details={"allowed_profiles": allowed},
            )
        target_profile = chosen_profile
        eff_perm = permission_mode or str(project.config.get("dsh_permission_mode", "workspace-write"))
        eff_approval = approval_policy or str(project.config.get("dsh_approval_policy", "ask"))
        if eff_approval not in ("ask", "never"):
            raise PreflightError(
                "invalid_approval_policy",
                f"invalid --approval-policy {eff_approval!r}; choices: ask, never",
            )
        transport_info = dsh_exec.choose_spawn_transport(
            target_reasoning_effort, project.config.get("dshx_bin")
        )
        spawn_transport = transport_info["transport"]
        spawn_transport_reason = transport_info["reason"]
        target_reasoning_effort = str(transport_info.get("effective_effort") or target_reasoning_effort)
        if spawn_transport == "dshx":
            dshx_bin = transport_info["dshx"].get("bin")
            if not isinstance(dshx_bin, str) or not dshx_bin:
                raise PreflightError("dshx_bin_missing", "dshx CLI binary was not found")
            provider, model_id = split_dsh_model(target_model)
            resolved_dsh = dshx_bin
            spawn_command = dsh_exec.build_dshx_argv(
                dshx_bin=dshx_bin,
                work_dir=str(resolved_work_dir),
                provider=provider,
                model_id=model_id,
                reasoning_effort=target_reasoning_effort,
                permission_mode=eff_perm,
                approval_policy=eff_approval,
                dsh_session_id=dsh_session_id,
            )
        else:
            resolved_dsh, dsh_notes = resolve_dsh_bin(
                project.config.get("dsh_bin"), spec.spawn, base_dir=agents_cfg.base_dir
            )
            if resolved_dsh is None:
                raise PreflightError(
                    "dsh_bin_missing",
                    "dsh CLI binary was not found",
                    fix_command="set AGENTBUS_DSH_BIN=/path/to/dsh or declare [agents.dsh.spawn] in agents.toml",
                    details={"checked": dsh_notes},
                )
            ok, detail = verify_dsh_profile(resolved_dsh, chosen_profile)
            if not ok:
                raise PreflightError(
                    "dsh_profile_invalid",
                    detail,
                    fix_command=f"verify `{resolved_dsh} --profile {chosen_profile} --help`",
                )
            work_git = resolve_git_location(resolved_work_dir)
            work_git_common = work_git.git_common_dir if work_git is not None else resolved_work_dir
            try:
                spawn_command, _add_dirs = build_dsh_argv(
                    adapter=spec.spawn,
                    dsh_bin=resolved_dsh,
                    profile=chosen_profile,
                    permission_mode=eff_perm,
                    approval_policy=eff_approval,
                    project_root=resolved_work_dir,
                    git_common_dir=work_git_common,
                    dsh_session_id=dsh_session_id,
                    state_dir=project_dir(project.project_id),
                )
            except (AgentsConfigError, ValueError) as exc:
                raise PreflightError("spawn_adapter_invalid", str(exc)) from exc
        # One-way session ownership gate: once a DSH session has been messaged
        # from GUI/Host it records agent-preset/selected and the headless
        # one-shot runner permanently refuses it. Detect this before spawning
        # and turn it into an explicit manual handoff (never retry).
        if dsh_session_id:
            try:
                preset_event = find_agent_preset_event(dsh_session_id)
            except RuntimeError as exc:
                raise PreflightError(
                    "session_preset_check_failed",
                    f"cannot verify ownership of DSH session '{dsh_session_id}': {exc}",
                    fix_command="check $DSH_HOME/sessions and zstd availability, or use --mode pull / --mode host manually",
                    details={"session_id": dsh_session_id},
                ) from exc
            if preset_event is not None:
                raise PreflightError(
                    "session_preset_locked",
                    (
                        f"DSH session '{dsh_session_id}' records agent-preset/selected "
                        f"(preset={preset_event.get('agentPreset')!r}); a session messaged from the GUI/Host is "
                        "permanently owned by that preset and the one-shot headless runner refuses it. "
                        "Do not retry spawn: use --mode pull or --mode host manually."
                    ),
                    fix_command=(
                        f"agentbus dispatch --project {project.project_id} --to {target} --mode pull "
                        f"--from {caller_agent}:{caller_session_id} --prompt-file {prompt_file}"
                    ),
                    details={"session_id": dsh_session_id, "preset_event": preset_event},
                )
    elif dispatch_mode == "host":
        # Host mode injects the prompt (with attempt token embedded) into an
        # existing desktop session via the optional dsh-host send adapter.
        for name, value in (
            ("--profile", profile),
            ("--permission-mode", permission_mode),
            ("--approval-policy", approval_policy),
        ):
            if value is not None:
                raise PreflightError(
                    "spawn_flag_unused",
                    f"{name} is only valid when dispatch mode is spawn",
                    fix_command="drop spawn-only flags for host mode (only --session, --model, --reasoning-effort and --lease apply)",
                )
        target_model, target_reasoning_effort = _dsh_model_selection()
        host_session = (dsh_session_id or "").strip() or None
        if host_session is not None and work_dir_arg_given:
            raise PreflightError(
                "host_cwd_unsupported",
                "--cwd cannot change the working directory of an existing host --session; "
                "drop --cwd or omit --session/--match-cwd",
                fix_command=(
                    f"agentbus dispatch --project {project.project_id} --to {target} --mode host "
                    f"--session {host_session} --from {caller_agent}:{caller_session_id} "
                    f"--prompt-file {prompt_file} (without --cwd), or omit --session to create a "
                    f"dedicated session at {resolved_work_dir}"
                ),
            )
        if host_session is None and not match_host_cwd:
            # Default host mode: create a dedicated desktop session at dispatch time
            # (title = run_id). cwd matching is opt-in via --match-cwd.
            host_create_new = True
        elif host_session is None:
            listed = dsh_host.list_sessions()
            if not listed.ok:
                dispatch_mode = "pull"
                degraded = (
                    f"host session lookup failed for '{target}' ({listed.kind}: {listed.detail[:160]}); "
                    "degraded to pull mode (manual claim)"
                )
                warnings.append(degraded)
            else:
                items = [
                    it for it in (listed.diagnostics.get("items") or []) if isinstance(it, dict)
                ]
                target_cwd = _norm_cwd(resolved_work_dir)
                matches = [it for it in items if _norm_cwd(it.get("cwd")) == target_cwd]
                if len(matches) == 1:
                    matched = _session_candidate(matches[0])
                    host_session = str(matched.get("session_id") or "").strip()
                    if not host_session:
                        raise PreflightError(
                            "host_session_invalid",
                            "matched DSH session entry has no sessionId",
                            details={"candidate": matched},
                        )
                    try:
                        updated_ms = int(matches[0].get("updatedAt") or 0)
                    except (TypeError, ValueError):
                        updated_ms = 0
                    now_ms = int(time.time() * 1000)
                    if updated_ms <= 0 or now_ms - updated_ms > HOST_AUTO_MATCH_MAX_AGE_MS:
                        raise PreflightError(
                            "host_session_ambiguous",
                            (
                                f"only matching DSH session is older than 24h: session={host_session} "
                                f"title={matched.get('title') or '-'} updatedAt={matched.get('updated_at_local')}; "
                                "refusing to auto-target a stale conversation — pass --session <SESSION_ID> explicitly "
                                "(fail-closed)"
                            ),
                            fix_command=(
                                f"agentbus dispatch --project {project.project_id} --to {target} --mode host "
                                f"--session {host_session} --from {caller_agent}:{caller_session_id} "
                                f"--prompt-file {prompt_file}"
                            ),
                            details={
                                "cwd": str(resolved_work_dir),
                                "reason": "stale_over_24h",
                                "max_age_hours": 24,
                                "candidates": [matched],
                            },
                        )
                    host_session_match = matched
                else:
                    if matches:
                        candidates = [_session_candidate(it) for it in matches]
                        raise PreflightError(
                            "host_session_ambiguous",
                            (
                                f"{len(matches)} DSH desktop sessions match cwd {resolved_work_dir}; "
                                "pass --session <SESSION_ID> explicitly (fail-closed)"
                            ),
                            fix_command=(
                                f"agentbus dispatch --project {project.project_id} --to {target} --mode host "
                                f"--session <SESSION_ID> --from {caller_agent}:{caller_session_id} "
                                f"--prompt-file {prompt_file}"
                            ),
                            details={"cwd": str(resolved_work_dir), "candidates": candidates},
                        )
                    recent = sorted(
                        items,
                        key=lambda it: int(it.get("updatedAt") or 0),
                        reverse=True,
                    )[:20]
                    candidates = [_session_candidate(it) for it in recent]
                    raise PreflightError(
                        "host_session_not_found",
                        (
                            f"no DSH desktop session matches cwd {resolved_work_dir}; pass --session <SESSION_ID> "
                            "or use --mode pull (fail-closed)"
                        ),
                        fix_command=(
                            f"agentbus dispatch --project {project.project_id} --to {target} --mode host "
                            f"--session <SESSION_ID> --from {caller_agent}:{caller_session_id} "
                            f"--prompt-file {prompt_file}"
                        ),
                        details={
                            "cwd": str(resolved_work_dir),
                            "total_sessions": len(items),
                            "candidates": candidates,
                        },
                    )
    else:
        # Pull mode: spawn-only flags are rejected instead of silently ignored.
        if profile is not None:
            code = "profile_unused" if target == "pull" else "spawn_flag_unused"
            raise PreflightError(code, "--profile is only valid in spawn mode")
        if dsh_session_id is not None:
            code = "session_id_unused" if target == "pull" else "spawn_flag_unused"
            raise PreflightError(code, "--session is only valid in host or spawn mode")
        spawn_flag = next(
            (
                (name, val)
                for name, val in (
                    ("--model", model),
                    ("--reasoning-effort", reasoning_effort),
                    ("--cwd", work_dir),
                    ("--permission-mode", permission_mode),
                    ("--approval-policy", approval_policy),
                )
                if val is not None
            ),
            None,
        )
        if spawn_flag is not None:
            extra = f"; {degraded}" if degraded else ""
            raise PreflightError(
                "spawn_flag_unused",
                f"{spawn_flag[0]} is only valid in spawn or host mode{extra}",
                fix_command="use --mode spawn/--mode host with a configured adapter, or drop model/spawn flags for pull mode",
            )

    return DispatchPlan(
        target_agent=target,
        requested_mode=requested_mode,
        dispatch_mode=dispatch_mode,
        degraded=degraded,
        warnings=tuple(warnings),
        target_profile=target_profile,
        spawn_transport=spawn_transport,
        spawn_transport_reason=spawn_transport_reason,
        target_model=target_model,
        target_reasoning_effort=target_reasoning_effort,
        caller_agent=caller_agent,
        caller_session_id=caller_session_id,
        caller_cwd=str(cwd.resolve()),
        work_dir=str(resolved_work_dir),
        prompt_text=prompt_text,
        dsh_session_id=dsh_session_id,
        permission_mode=eff_perm,
        approval_policy=eff_approval,
        lease_s=lease_s,
        queue_timeout_s=queue_timeout_s,
        verify_cmd=verify_cmd,
        verify_timeout_s=verify_timeout_s,
        planner_grace_s=planner_grace_s,
        max_auto_retries=max_auto_retries,
        dsh_bin=resolved_dsh,
        spawn_command=spawn_command,
        agents_source=agents_cfg.source,
        host_session=host_session,
        host_session_match=host_session_match,
        host_create_new=host_create_new,
    )
