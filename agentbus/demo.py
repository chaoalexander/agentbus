from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

_FAKE_CODEX = r'''#!/usr/bin/env python3
import json, os, pathlib, sys, time
INBOX = pathlib.Path(__INBOX__)
args = sys.argv[1:]
if args[:2] == ["queue", "--help"]:
    print("Usage: codex queue --thread <THREAD> --message <TEXT> [--resume]")
    raise SystemExit(0)
if args and args[0] == "queue":
    thread = args[args.index("--thread") + 1]
    message = args[args.index("--message") + 1]
    with INBOX.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"thread": thread, "message": message}) + "\n")
    # Simulate the planner thread consuming the wake: its rollout file advances.
    codex_home = pathlib.Path(os.environ.get("CODEX_HOME", str(pathlib.Path.home() / ".codex")))
    rollout = codex_home / "sessions" / "demo" / f"rollout-{thread}.jsonl"
    rollout.parent.mkdir(parents=True, exist_ok=True)
    with rollout.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"thread": thread, "consumed_at": time.time()}) + "\n")
    print(f"Queued demo message for thread {thread}.")
    raise SystemExit(0)
print("fake codex: unsupported args", args, file=sys.stderr)
raise SystemExit(2)
'''

_FAKE_DSH = r'''#!/usr/bin/env python3
import json, os, re, subprocess, sys
args = sys.argv[1:]
if "--help" in args:
    if "desktop" in args:
        print('error: profile "desktop" is managed exclusively by the Electron application', file=sys.stderr)
        raise SystemExit(1)
    print("Usage: dsh --profile headless [options]")
    raise SystemExit(0)
prompt = sys.stdin.read()
token_m = re.search(r"--token\s+(\S+)", prompt)
project_m = re.search(r"^project:\s+(\S+)$", prompt, re.M)
print(json.dumps({"type": "session", "sessionId": "session-demo", "cwd": os.getcwd()}))
subprocess.run(
    [
        sys.executable, "-m", "agentbus", "done",
        "--project", project_m.group(1),
        "--token", token_m.group(1),
        "--status", "succeeded",
        "--summary", "demo fake worker completed",
    ],
    check=True,
)
print(json.dumps({"type": "final", "sessionId": "session-demo", "reason": {"kind": "completed"}, "text": "demo fake worker done"}))
'''

_AGENTS_TOML = """\
version = 1

[agents.codex]
mode = "pull"

[agents.codex.send]
kind = "codex-queue"
bin = {codex_bin}
args = ["queue", "--thread", "{{session_id}}", "--message", "{{message}}", "--resume"]
cwd_args = ["-C", "{{cwd}}"]
probe_args = ["queue", "--help"]
probe_require = ["--thread", "--resume"]

[agents.dsh]
mode = "pull"

[agents.dsh.spawn]
kind = "dsh-headless"
bin = {dsh_bin}
args = ["--profile", "{{profile}}", "--json", "--permission-mode", "{{permission_mode}}", "--approval-policy", "{{approval_policy}}", "--add-dir", "{{project_root}}", "-"]
"""


def _package_parent() -> str:
    return str(Path(__file__).resolve().parents[1])


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def _demo_env(home: Path) -> dict[str, str]:
    env = os.environ.copy()
    for key in (
        "AGENTBUS_CODEX_BIN",
        "AGENTBUS_DSH_BIN",
        "AGENTBUS_AGENTS_TOML",
        "AGENTBUS_CALLER",
        "AGENTBUS_PROJECT",
        "CODEX_THREAD_ID",
    ):
        env.pop(key, None)
    env["AGENTBUS_HOME"] = str(home)
    env["CODEX_HOME"] = str(home / "codex_home")
    env["AGENTBUS_NO_NOTIFY"] = "1"
    env["AGENTBUS_DISABLE_KICKSTART"] = "1"
    env["AGENTBUS_DISABLE_WINDOW_CHECK"] = "1"
    env["PYTHONPATH"] = _package_parent()
    return env


def run_demo(*, keep: bool = False, out=None, err=None) -> int:
    """Run an isolated dispatch -> fake spawn worker -> verify -> fake planner wake loop."""
    out = out or sys.stdout
    err = err or sys.stderr
    base = Path(tempfile.mkdtemp(prefix="agentbus-demo-"))
    home = base / "home"
    repo = base / "repo"
    bin_dir = base / "bin"
    inbox = base / "planner_inbox.jsonl"
    succeeded = False
    try:
        home.mkdir(parents=True, exist_ok=True)
        repo.mkdir(parents=True, exist_ok=True)
        bin_dir.mkdir(parents=True, exist_ok=True)
        fake_codex = bin_dir / "codex"
        fake_dsh = bin_dir / "dsh"
        _write_exec(fake_codex, _FAKE_CODEX.replace("__INBOX__", repr(str(inbox))))
        _write_exec(fake_dsh, _FAKE_DSH)
        (home / "agents.toml").write_text(
            _AGENTS_TOML.format(
                codex_bin=json.dumps(str(fake_codex)),
                dsh_bin=json.dumps(str(fake_dsh)),
            ),
            encoding="utf-8",
        )

        env = _demo_env(home)

        def run_cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
            res = subprocess.run(
                [sys.executable, "-m", "agentbus", *args],
                cwd=str(repo),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
                check=False,
            )
            if check and res.returncode != 0:
                raise RuntimeError(
                    f"`agentbus {' '.join(args)}` failed (exit {res.returncode})\n"
                    f"stdout:\n{res.stdout}\nstderr:\n{res.stderr}"
                )
            return res

        print(
            "agentbus demo — isolated fake planner (codex) + fake worker (dsh); no real sessions are touched",
            file=out,
        )
        print(f"workspace: {base}", file=out)

        subprocess.run(["git", "init", "-q"], cwd=str(repo), check=True, capture_output=True)
        subprocess.run(["git", "config", "user.email", "demo@example.invalid"], cwd=str(repo), check=True, capture_output=True)
        subprocess.run(["git", "config", "user.name", "agentbus demo"], cwd=str(repo), check=True, capture_output=True)
        (repo / "README.md").write_text("# agentbus demo\n", encoding="utf-8")
        subprocess.run(["git", "add", "README.md"], cwd=str(repo), check=True, capture_output=True)
        subprocess.run(["git", "commit", "-qm", "init"], cwd=str(repo), check=True, capture_output=True)

        print("[1/5] init isolated project", file=out)
        run_cli("init", "demo", "--planner-grace", "5s")

        task = base / "task.txt"
        task.write_text("Say hello from the fake worker.\n", encoding="utf-8")
        print("[2/5] dispatch to dsh (spawn) with async verify", file=out)
        run_cli(
            "dispatch",
            "--to", "dsh",
            "--mode", "spawn",
            "--from", "codex:demo-thread",
            "--prompt-file", str(task),
            "--verify", "echo demo-verify-ok",
        )

        print("[3/5] wait for fake worker -> done -> verify -> wake delivery", file=out)
        deadline = time.time() + 20.0
        last_state = "?"
        while time.time() < deadline:
            run_cli("_reap")
            ls = run_cli("ls", "--json")
            rows = json.loads(ls.stdout)["runs"]
            last_state = rows[0]["state"] if rows else "?"
            if last_state == "succeeded" and inbox.is_file() and inbox.read_text(encoding="utf-8").strip():
                break
            time.sleep(0.2)
        else:
            raise RuntimeError(f"demo timed out (last run state: {last_state})")

        print("[4/5] fake planner inbox received:", file=out)
        wake = json.loads(inbox.read_text(encoding="utf-8").splitlines()[0])
        print(f"thread={wake['thread']}", file=out)
        for line in wake["message"].splitlines():
            print(f"  {line}", file=out)

        print("[5/5] agentbus why demo-0001", file=out)
        why = run_cli("why", "demo-0001")
        print(why.stdout.rstrip(), file=out)
        succeeded = True
        print(
            "demo OK — dispatch -> spawn -> done -> verify -> wake planner is recorded in the event timeline.",
            file=out,
        )
        return 0
    except Exception as exc:
        print(f"demo FAILED: {exc}", file=err)
        return 1
    finally:
        if keep or not succeeded:
            print(f"workspace kept: {base}", file=out)
        else:
            shutil.rmtree(base, ignore_errors=True)
