from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from ..agents import AgentsConfigError, SpawnAdapter, load_agents_config, render_argv
from ..config import (
    DEFAULT_DSH_MODEL,
    DEFAULT_DSH_REASONING_EFFORT,
    ensure_private_dir,
    project_dir,
    project_logs_dir,
    run_work_dir,
    split_dsh_model,
    write_private_file,
)
from ..dsh_sessions import find_agent_preset_event
from ..events import TERMINAL_ATTEMPT_STATES, log_event
from ..gitinfo import resolve_git_location, snapshot_git
from ..runtime import resolve_binary
from ..store import connect_bus, enqueue_wake_in_tx
from . import dsh_exec

# Only exact, structured JSON reason.error.code matches are classified specifically.
# Everything else (including free-form error messages or stderr noise) stays "unknown"
# and is never guessed as retryable.
_KNOWN_DSH_ERROR_CODES = {
    "MISSING_CREDENTIAL": "credential_error",
}


def resolve_dsh_bin(
    configured: str | None = None,
    adapter: SpawnAdapter | None = None,
    *,
    base_dir: Path | None = None,
) -> tuple[str | None, list[str]]:
    bin_spec = adapter.bin if adapter is not None else "dsh"
    return resolve_binary(
        bin_spec,
        env_var="AGENTBUS_DSH_BIN",
        project_override=configured,
        base_dir=base_dir,
    )


def build_dsh_argv(
    *,
    adapter: SpawnAdapter,
    dsh_bin: str,
    profile: str,
    permission_mode: str,
    approval_policy: str,
    project_root: Path,
    git_common_dir: Path,
    dsh_session_id: str | None,
    state_dir: Path | None = None,
    model_patch: Path | None = None,
) -> tuple[list[str], list[str]]:
    """
    Render the declarative `spawn` adapter template into the real DSH argv.

    Kind `dsh-headless` adds the required `--add-dir` entries (project root, the
    agentbus per-project state dir so the worker can run `agentbus done` and
    write logs, the agentbus state root containing `registry.sqlite` so the
    worker can read the global registry, plus git common dir when it lives
    outside the root) and `--session-id` before the trailing `-` stdin sentinel
    when the template did not already include them.
    """
    if adapter.kind != "dsh-headless":
        raise ValueError(f"unsupported dsh spawn adapter kind: {adapter.kind!r}")
    add_dirs = [str(project_root)]
    if state_dir is not None:
        state_str = str(state_dir)
        if state_str not in add_dirs:
            add_dirs.append(state_str)
        # project state dir is <agentbus-home>/projects/<id>; its grandparent is <agentbus-home> (registry.sqlite).
        state_root = str(state_dir.parent.parent)
        if state_root not in add_dirs:
            add_dirs.append(state_root)
    common_str = str(git_common_dir)
    try:
        git_common_dir.relative_to(project_root)
    except ValueError:
        if common_str not in add_dirs:
            add_dirs.append(common_str)
    values = {
        "profile": profile,
        "permission_mode": permission_mode,
        "approval_policy": approval_policy,
        "project_root": str(project_root),
        "git_common_dir": str(git_common_dir),
        "session_id": dsh_session_id or "",
    }
    args = render_argv(adapter.args, values)
    if model_patch is not None:
        patch_args = ["--patch", str(model_patch)]
        if "--profile" in args:
            at = args.index("--profile") + 2
            args = args[:at] + patch_args + args[at:]
        else:
            args = patch_args + args
    existing_add_dirs: set[str] = set()
    for i, tok in enumerate(args):
        if tok == "--add-dir" and i + 1 < len(args):
            existing_add_dirs.add(args[i + 1])
    extras: list[str] = []
    for ad in add_dirs:
        if ad not in existing_add_dirs:
            extras.extend(["--add-dir", ad])
    if dsh_session_id and "--session-id" not in args:
        extras.extend(["--session-id", dsh_session_id])
    if extras:
        if args and args[-1] == "-":
            args = args[:-1] + extras + ["-"]
        else:
            args = args + extras
    return [dsh_bin, *args], add_dirs


def verify_dsh_profile(dsh_bin: str, profile: str) -> tuple[bool, str]:
    if profile == "desktop":
        return False, "profile 'desktop' is managed exclusively by the Electron application"
    try:
        res = subprocess.run(
            [dsh_bin, "--profile", profile, "--help"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except Exception as exc:
        return False, f"failed to check dsh profile '{profile}': {exc}"
    if res.returncode != 0:
        msg = (res.stdout or res.stderr).strip().splitlines()
        detail = msg[-1] if msg else f"exit {res.returncode}"
        return False, f"dsh profile '{profile}' check failed: {detail}"
    return True, "ok"


def build_dsh_prompt(
    *,
    original_prompt: str,
    project_id: str,
    run_id: str,
    attempt_id: str,
    attempt_token: str,
    work_dir: Path,
) -> str:
    return (
        f"{original_prompt.rstrip()}\n\n"
        "---\n"
        "[agentbus receipt contract]\n"
        f"project: {project_id}\n"
        f"run_id: {run_id}\n"
        f"attempt_id: {attempt_id}\n"
        f"working_directory: {work_dir}\n"
        "When you finish (whether succeeded, failed, or blocked), run EXACTLY ONE of:\n"
        f'  agentbus done --project {project_id} --token {attempt_token} --status succeeded --summary "<one-line result>" [--commit <sha>]\n'
        f'  agentbus done --project {project_id} --token {attempt_token} --status failed --summary "<why it failed>"\n'
        f'  agentbus done --project {project_id} --token {attempt_token} --status blocked --summary "<what decision/input is needed>"\n'
        "Do not mark succeeded if tests or required steps failed. "
        "`agentbus done` writes the bus DB when reachable; in a sandboxed workspace where the DB/registry is "
        "unreachable it writes .git/agentbus/receipts/<token>.json and the reaper settles it — do NOT retry or "
        "request sandbox escalation for that. Exiting without calling `agentbus done` will be reported as "
        "ORPHANED (not succeeded).\n"
    )


def parse_dsh_stdout_json(stdout_text: str) -> dict[str, Any]:
    """
    Parse structured JSONL events emitted by `dsh --profile <p> --json` on stdout ONLY.
    Never inspects stderr (which contains Electron codesign noise on macOS).
    """
    session_id: str | None = None
    final_event: dict[str, Any] | None = None
    error_event: dict[str, Any] | None = None
    for line in stdout_text.splitlines():
        s = line.strip()
        if not s.startswith("{"):
            continue
        try:
            obj = json.loads(s)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        etype = obj.get("type")
        if etype == "session" and isinstance(obj.get("sessionId"), str):
            session_id = obj["sessionId"]
        elif etype == "final":
            final_event = obj
        elif etype == "error":
            error_event = obj
    return {
        "session_id": session_id,
        "final": final_event,
        "error": error_event,
    }


def classify_dsh_exit(returncode: int, parsed: dict[str, Any]) -> tuple[str, str, bool, str]:
    """
    Classify a DSH process exit when no `agentbus done` receipt was recorded.
    Returns (status, failure_class, retryable, summary).
    Conservative rule: unknown stays `unknown` with retryable=False.
    """
    final_ev = parsed.get("final")
    err_ev = parsed.get("error")

    if isinstance(final_ev, dict):
        reason = final_ev.get("reason")
        if isinstance(reason, dict) and reason.get("kind") == "error":
            err = reason.get("error") if isinstance(reason.get("error"), dict) else {}
            code = err.get("code") if isinstance(err.get("code"), str) else None
            msg = err.get("message") if isinstance(err.get("message"), str) else "dsh final error"
            fclass = _KNOWN_DSH_ERROR_CODES.get(code, "unknown") if code else "unknown"
            prefix = f"[{code}] " if code else ""
            return "failed", fclass, False, f"{prefix}{msg[:300]}"

    if isinstance(err_ev, dict) and returncode != 0:
        msg = err_ev.get("message") if isinstance(err_ev.get("message"), str) else "dsh error event"
        return "failed", "unknown", False, msg[:300]

    if returncode == 0:
        snippet = ""
        if isinstance(final_ev, dict) and isinstance(final_ev.get("text"), str) and final_ev["text"].strip():
            snippet = f" (final text: {final_ev['text'].strip()[:200]})"
        return (
            "orphaned",
            "no_done_receipt",
            False,
            f"dsh exited 0 without calling `agentbus done`{snippet}",
        )

    return (
        "orphaned",
        "unknown",
        False,
        f"dsh exited {returncode} without calling `agentbus done` or structured error code",
    )


def _agentbus_pythonpath() -> str:
    pkg_parent = str(Path(__file__).resolve().parents[2])
    existing = os.environ.get("PYTHONPATH", "")
    return f"{pkg_parent}{os.pathsep}{existing}" if existing else pkg_parent


def spawn_dsh_wrapper_detached(project_id: str, attempt_id: str) -> int:
    """Launch internal `_spawn_dsh` detached from the caller's terminal session."""
    env = os.environ.copy()
    env["PYTHONPATH"] = _agentbus_pythonpath()
    proc = subprocess.Popen(
        [sys.executable, "-m", "agentbus", "_spawn_dsh", "--project", project_id, "--attempt", attempt_id],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
        start_new_session=True,
        close_fds=True,
    )
    return proc.pid


def run_dsh_wrapper(project_id: str, attempt_id: str) -> int:
    """Internal entry point executed by `_spawn_dsh` (already detached)."""
    from ..registry import get_project
    from ..reaper import kickstart_reaper
    from ..wake import drain_outbox_for_project

    proj = get_project(project_id)
    if proj is None:
        return 1

    conn = connect_bus(project_id)
    try:
        attempt = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if attempt is None:
            return 1
        run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (attempt["run_id"],)).fetchone()
        if run_row is None:
            return 1
        if attempt["status"] in TERMINAL_ATTEMPT_STATES or attempt["status"] == "verifying" or attempt["wake_enqueued"]:
            return 0

        now = int(time.time())

        def _fail_spawn(summary: str, cause: str, failure_class: str = "unknown") -> int:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            conn.execute("BEGIN IMMEDIATE")
            enqueue_wake_in_tx(
                conn,
                project_id=project_id,
                run_id=run_row["run_id"],
                attempt_id=attempt_id,
                status="failed",
                failure_class=failure_class,
                retryable=False,
                summary=summary,
                actor="dsh",
                cause=cause,
                now=now,
            )
            conn.execute("COMMIT")
            kickstart_reaper()
            drain_outbox_for_project(project_id, proj.config.get("codex_bin"))
            return 1

        target_session = run_row["dsh_session_id"]
        if target_session:
            try:
                preset_event = find_agent_preset_event(target_session)
            except RuntimeError as exc:
                return _fail_spawn(
                    f"cannot verify ownership of DSH session '{target_session}' at spawn time: {exc}",
                    "session_preset_check_failed",
                )
            if preset_event is not None:
                return _fail_spawn(
                    f"DSH session '{target_session}' records agent-preset/selected "
                    f"(preset={preset_event.get('agentPreset')!r}); the one-shot headless runner refuses it "
                    "permanently. Not retrying spawn: use pull or host mode manually.",
                    "session_preset_locked",
                    failure_class="session_preset_locked",
                )

        work_dir = run_work_dir(proj.root_path, run_row)
        if not work_dir.is_dir():
            return _fail_spawn(
                f"task working directory does not exist: {work_dir}",
                "spawn_work_dir_missing",
            )
        logs_dir = ensure_private_dir(project_logs_dir(project_id))
        cmd_path = logs_dir / f"{attempt_id}.cmd.json"
        stdout_path = logs_dir / f"{attempt_id}.stdout.jsonl"
        stderr_path = logs_dir / f"{attempt_id}.stderr.log"

        profile = run_row["target_profile"] or proj.config.get("dsh_profile") or "headless"
        perm_mode = run_row["permission_mode"] or proj.config.get("dsh_permission_mode") or "workspace-write"
        approval_policy = run_row["approval_policy"] or proj.config.get("dsh_approval_policy") or "ask"

        model_spec = run_row["target_model"] or DEFAULT_DSH_MODEL
        try:
            model_provider, model_id = split_dsh_model(str(model_spec))
        except ValueError as exc:
            return _fail_spawn(f"invalid DSH model configuration: {exc}", "spawn_adapter_invalid")
        model_effort = (
            (run_row["target_reasoning_effort"] if "target_reasoning_effort" in run_row.keys() else None)
            or DEFAULT_DSH_REASONING_EFFORT
        )

        try:
            agents_cfg = load_agents_config()
        except AgentsConfigError as exc:
            return _fail_spawn(f"agents config invalid at spawn time: {exc}", "agents_config_invalid")
        agent_spec = agents_cfg.get(run_row["target_agent"])
        spawn_adapter = agent_spec.spawn if agent_spec is not None else None
        if spawn_adapter is None:
            return _fail_spawn(
                f"no spawn adapter configured for agent '{run_row['target_agent']}' at spawn time "
                f"(agents.toml: {agents_cfg.source})",
                "spawn_adapter_missing",
            )

        # Prefer dsh-exec (session appears live in the desktop sidebar); fall
        # back to the configured headless adapter when dshx/bridge is absent
        # or the CLI cannot express the requested effort.
        transport_info = dsh_exec.choose_spawn_transport(
            str(model_effort), proj.config.get("dshx_bin")
        )
        spawn_transport = transport_info["transport"]
        model_effort = str(transport_info.get("effective_effort") or model_effort)
        model_patch: Path | None = None
        if spawn_transport == "dshx":
            dshx_bin = transport_info["dshx"].get("bin")
            if not isinstance(dshx_bin, str) or not dshx_bin:
                return _fail_spawn("dshx CLI binary was not found at spawn time", "dshx_bin_missing")
            cmd = dsh_exec.build_dshx_argv(
                dshx_bin=dshx_bin,
                work_dir=str(work_dir),
                provider=model_provider,
                model_id=model_id,
                reasoning_effort=str(model_effort),
                permission_mode=perm_mode,
                approval_policy=approval_policy,
                dsh_session_id=run_row["dsh_session_id"],
            )
            add_dirs: list[str] = []
        else:
            dsh_bin, notes = resolve_dsh_bin(
                proj.config.get("dsh_bin"), spawn_adapter, base_dir=agents_cfg.base_dir
            )
            if dsh_bin is None:
                return _fail_spawn(
                    f"dsh binary not found at spawn time ({'; '.join(notes)})",
                    "dsh_bin_missing",
                )
            model_patch = logs_dir / f"{attempt_id}.model.yml"
            write_private_file(
                model_patch,
                "# agentbus per-attempt model override (generated; do not edit)\n"
                "- id: agent-default-model\n"
                "  config:\n"
                f"    provider: {json.dumps(model_provider)}\n"
                f"    model: {json.dumps(model_id)}\n"
                f"    reasoningEffort: {json.dumps(str(model_effort))}\n"
                "- id: credentials\n"
                "  disabled: false\n",
            )
            work_git = resolve_git_location(work_dir)
            work_git_common = work_git.git_common_dir if work_git is not None else work_dir
            try:
                cmd, add_dirs = build_dsh_argv(
                    adapter=spawn_adapter,
                    dsh_bin=dsh_bin,
                    profile=profile,
                    permission_mode=perm_mode,
                    approval_policy=approval_policy,
                    project_root=work_dir,
                    git_common_dir=work_git_common,
                    dsh_session_id=run_row["dsh_session_id"],
                    state_dir=project_dir(project_id),
                    model_patch=model_patch,
                )
            except (AgentsConfigError, ValueError) as exc:
                return _fail_spawn(f"failed to render spawn adapter command: {exc}", "spawn_adapter_invalid")

        start_snap = snapshot_git(work_dir)
        original_prompt = Path(run_row["prompt_path"]).read_text(encoding="utf-8")
        full_prompt = build_dsh_prompt(
            original_prompt=original_prompt,
            project_id=project_id,
            run_id=run_row["run_id"],
            attempt_id=attempt_id,
            attempt_token=attempt["attempt_token"],
            work_dir=work_dir,
        )

        meta = {
            "attempt_id": attempt_id,
            "run_id": run_row["run_id"],
            "project_id": project_id,
            "cwd": str(work_dir),
            "cmd": cmd,
            "spawn_transport": spawn_transport,
            "profile": profile,
            "permission_mode": perm_mode,
            "approval_policy": approval_policy,
            "target_model": f"{model_provider}/{model_id}",
            "model_provider": model_provider,
            "model_id": model_id,
            "reasoning_effort": str(model_effort),
            "model_patch": str(model_patch) if model_patch is not None else None,
            "add_dirs": add_dirs,
            "started_at": now,
            "start_head_sha": start_snap.head_sha,
            "start_dirty_count": start_snap.dirty_count,
        }
        write_private_file(cmd_path, json.dumps(meta, indent=2, ensure_ascii=False) + "\n")

        lease_until = now + int(run_row["lease_s"])
        claimed_ns = time.time_ns()
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            UPDATE attempts
            SET status = 'running',
                start_head_sha = ?,
                start_dirty_count = ?,
                start_porcelain = ?,
                cmd_path = ?,
                stdout_path = ?,
                stderr_path = ?,
                started_at = ?,
                lease_until = ?,
                claimed_at_ns = ?
            WHERE attempt_id = ? AND status = 'queued' AND wake_enqueued = 0
            """,
            (
                start_snap.head_sha,
                start_snap.dirty_count,
                start_snap.porcelain,
                str(cmd_path),
                str(stdout_path),
                str(stderr_path),
                now,
                lease_until,
                claimed_ns,
                attempt_id,
            ),
        )
        if cur.rowcount != 1:
            conn.execute("ROLLBACK")
            return 0
        conn.execute(
            "UPDATE runs SET state = 'running', spawn_transport = ?, updated_at = ? WHERE run_id = ?",
            (spawn_transport, now, run_row["run_id"]),
        )
        log_event(
            conn,
            kind="attempt_started",
            run_id=run_row["run_id"],
            attempt_id=attempt_id,
            actor=attempt["worker_agent"] or "dsh",
            data={
                "attempt_no": attempt["attempt_no"],
                "worker_agent": attempt["worker_agent"],
                "via": "spawn",
                "spawn_transport": spawn_transport,
                "lease_until": lease_until,
                "start_head_sha": start_snap.head_sha,
                "start_dirty_count": start_snap.dirty_count,
            },
            ts=now,
        )
        conn.execute("COMMIT")

        # A cancel or forced claim can land between the CAS above and Popen.
        pre_spawn = conn.execute(
            "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)
        ).fetchone()
        if pre_spawn is None or pre_spawn["status"] != "running" or pre_spawn["wake_enqueued"]:
            return 0

        out_fd = os.open(str(stdout_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        err_fd = os.open(str(stderr_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        returncode = -1
        spawn_exc: str | None = None
        aborted_after_spawn = False
        try:
            with os.fdopen(out_fd, "wb") as out_f, os.fdopen(err_fd, "wb") as err_f:
                env = os.environ.copy()
                env["PYTHONPATH"] = _agentbus_pythonpath()
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(work_dir),
                    env=env,
                    stdin=subprocess.PIPE,
                    stdout=out_f,
                    stderr=err_f,
                    start_new_session=True,
                )
                curp = conn.execute(
                    "UPDATE attempts SET worker_pid = ? WHERE attempt_id = ? AND status = 'running' AND wake_enqueued = 0",
                    (proc.pid, attempt_id),
                )
                if curp.rowcount != 1:
                    # Cancelled / superseded / timed out while the process was starting:
                    # do not feed the prompt; kill the just-spawned process group.
                    aborted_after_spawn = True
                    aborted_state = conn.execute(
                        "SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)
                    ).fetchone()
                    log_event(
                        conn,
                        kind="spawn_process_aborted",
                        run_id=run_row["run_id"],
                        attempt_id=attempt_id,
                        actor="dsh",
                        data={
                            "worker_pid": proc.pid,
                            "status": aborted_state["status"] if aborted_state else None,
                            "wake_enqueued": bool(aborted_state["wake_enqueued"]) if aborted_state else None,
                        },
                        ts=now,
                    )
                    kill_process_group(proc.pid)
                    try:
                        proc.wait(timeout=3)
                    except Exception:
                        pass
                else:
                    log_event(
                        conn,
                        kind="spawn_process_started",
                        run_id=run_row["run_id"],
                        attempt_id=attempt_id,
                        actor="dsh",
                        data={
                            "worker_pid": proc.pid,
                            "spawn_transport": spawn_transport,
                            "profile": profile,
                            "permission_mode": perm_mode,
                            "approval_policy": approval_policy,
                        },
                        ts=now,
                    )
                    assert proc.stdin is not None
                    try:
                        proc.stdin.write(full_prompt.encode("utf-8"))
                        proc.stdin.close()
                    except BrokenPipeError:
                        pass
                    returncode = proc.wait()
        except Exception as exc:
            spawn_exc = str(exc)
        if aborted_after_spawn:
            return 0

        end_snap = snapshot_git(work_dir)
        stdout_text = stdout_path.read_text(encoding="utf-8", errors="replace") if stdout_path.exists() else ""
        parsed = parse_dsh_stdout_json(stdout_text)
        conn.execute(
            """
            UPDATE attempts
            SET end_head_sha = ?,
                end_dirty_count = ?,
                worker_session_id = COALESCE(?, worker_session_id)
            WHERE attempt_id = ? AND wake_enqueued = 0
            """,
            (end_snap.head_sha, end_snap.dirty_count, parsed.get("session_id"), attempt_id),
        )

        # Re-check whether DSH already called `agentbus done` or reaper timed it out / cancelled it.
        fresh = conn.execute("SELECT status, wake_enqueued FROM attempts WHERE attempt_id = ?", (attempt_id,)).fetchone()
        if fresh is not None and not fresh["wake_enqueued"] and fresh["status"] == "running":
            if spawn_exc is not None:
                status, fclass, retryable, summary = (
                    "failed",
                    "unknown",
                    False,
                    f"failed to launch dsh: {spawn_exc}",
                )
            else:
                status, fclass, retryable, summary = classify_dsh_exit(returncode, parsed)
            extra_notes = None
            if end_snap.head_sha != start_snap.head_sha or end_snap.dirty_count != start_snap.dirty_count:
                extra_notes = (
                    f"git delta: HEAD {start_snap.head_sha}->{end_snap.head_sha}, "
                    f"dirty {start_snap.dirty_count}->{end_snap.dirty_count}"
                )
            conn.execute("BEGIN IMMEDIATE")
            enqueue_wake_in_tx(
                conn,
                project_id=project_id,
                run_id=run_row["run_id"],
                attempt_id=attempt_id,
                status=status,
                failure_class=fclass,
                retryable=retryable,
                summary=summary,
                evidence_path=str(stdout_path),
                extra_notes=extra_notes,
                actor="dsh",
                cause="spawn_launch_failed" if spawn_exc is not None else "spawn_wrapper_exit",
            )
            conn.execute("COMMIT")

        kickstart_reaper()
        drain_outbox_for_project(project_id, proj.config.get("codex_bin"))
        return 0
    finally:
        conn.close()
