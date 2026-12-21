from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .adapters.codex import resolve_codex_bin
from .adapters.dsh import resolve_dsh_bin, verify_dsh_profile
from .config import parse_duration
from .registry import ProjectRecord

SUPPORTED_TARGETS = ("pull", "dsh")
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
    target_profile: str | None
    target_model: str | None
    caller_agent: str
    caller_session_id: str
    caller_cwd: str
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
    codex_bin: str
    dsh_bin: str | None


def parse_caller(raw_caller: str | None) -> tuple[str, str]:
    value = raw_caller or os.environ.get("AGENTBUS_CALLER")
    if not value:
        raise PreflightError(
            "missing_caller",
            "caller session is required so agentbus knows who to wake (fail-closed)",
            fix_command="add --from codex:<thread-uuid> (or export AGENTBUS_CALLER=codex:<thread-uuid>)",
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
            f"caller agent {agent!r} is not supported in v0; supported: {', '.join(SUPPORTED_CALLERS)}",
            fix_command="use --from codex:<thread-uuid>",
        )
    if not sid:
        raise PreflightError(
            "empty_caller_session",
            "caller session_id cannot be empty",
            fix_command="use --from codex:<thread-uuid>",
        )
    return agent, sid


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
    check_live_codex: bool = True,
) -> DispatchPlan:
    target = target_agent.strip().lower()
    if target not in SUPPORTED_TARGETS:
        raise PreflightError(
            "unsupported_target",
            f"target agent {target!r} is not supported in v0; supported: {', '.join(SUPPORTED_TARGETS)}",
            fix_command=f"agentbus dispatch --to dsh --prompt-file {prompt_file}",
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

    codex_bin = ""
    if check_live_codex:
        resolved_codex, codex_notes = resolve_codex_bin(project.config.get("codex_bin"))
        if resolved_codex is None:
            raise PreflightError(
                "codex_queue_unavailable",
                "no codex binary supporting `queue --thread ... --resume` was found",
                fix_command="set AGENTBUS_CODEX_BIN=/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex",
                details={"checked": codex_notes},
            )
        codex_bin = resolved_codex

    target_profile: str | None = None
    target_model: str | None = model
    resolved_dsh: str | None = None
    eff_perm: str | None = None
    eff_approval: str | None = None

    if target == "dsh":
        if model is not None:
            pinned = project.config.get("dsh_profile", "headless")
            raise PreflightError(
                "model_flag_unsupported",
                "DSH headless CLI has no --model flag; model selection is pinned via profile, so --model is rejected",
                fix_command=(
                    f"agentbus dispatch --project {project.project_id} --to dsh "
                    f"--profile {pinned} --from {caller_agent}:{caller_session_id} "
                    f"--prompt-file {prompt_file}"
                ),
            )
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
        resolved_dsh, dsh_notes = resolve_dsh_bin(project.config.get("dsh_bin"))
        if resolved_dsh is None:
            raise PreflightError(
                "dsh_bin_missing",
                "dsh CLI binary was not found",
                fix_command="set AGENTBUS_DSH_BIN=/usr/local/bin/dsh",
                details={"checked": dsh_notes},
            )
        ok, detail = verify_dsh_profile(resolved_dsh, chosen_profile)
        if not ok:
            raise PreflightError(
                "dsh_profile_invalid",
                detail,
                fix_command=f"verify `{resolved_dsh} --profile {chosen_profile} --help`",
            )
        target_profile = chosen_profile
        target_model = None
        eff_perm = permission_mode or str(project.config.get("dsh_permission_mode", "workspace-write"))
        eff_approval = approval_policy or str(project.config.get("dsh_approval_policy", "ask"))
        if eff_approval not in ("ask", "never"):
            raise PreflightError(
                "invalid_approval_policy",
                f"invalid --approval-policy {eff_approval!r}; choices: ask, never",
            )
    elif profile is not None:
        raise PreflightError(
            "profile_unused",
            "--profile is only valid with --to dsh",
        )
    elif dsh_session_id is not None:
        raise PreflightError(
            "session_id_unused",
            "--session-id is only valid with --to dsh",
        )

    return DispatchPlan(
        target_agent=target,
        target_profile=target_profile,
        target_model=target_model,
        caller_agent=caller_agent,
        caller_session_id=caller_session_id,
        caller_cwd=str(cwd.resolve()),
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
        codex_bin=codex_bin,
        dsh_bin=resolved_dsh,
    )
