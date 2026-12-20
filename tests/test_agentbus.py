from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from agentbus.reaper import reap_project  # noqa: E402
from agentbus.registry import get_project  # noqa: E402
from agentbus.store import connect_bus  # noqa: E402


def _make_exec(path: Path, body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def _init_git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-b", "main"], cwd=str(path), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=str(path), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=str(path), check=True, capture_output=True)
    (path / "README.md").write_text("hello\n", encoding="utf-8")
    subprocess.run(["git", "add", "README.md"], cwd=str(path), check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=str(path), check=True, capture_output=True)
    return path


class AgentBusTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.home = self.root / "agentbus_home"
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir(parents=True)
        self.wake_log = self.root / "codex_calls.jsonl"
        self.codex_mode_file = self.root / "codex_mode.txt"
        self.codex_mode_file.write_text("ok", encoding="utf-8")
        self.dsh_mode_file = self.root / "dsh_mode.txt"
        self.dsh_mode_file.write_text("missing_cred", encoding="utf-8")

        self.agentbus_bin = _make_exec(
            self.bin_dir / "agentbus",
            f"""
import sys
sys.path.insert(0, {str(REPO_ROOT)!r})
from agentbus.cli import main
raise SystemExit(main())
""",
        )

        self.fake_codex = _make_exec(
            self.bin_dir / "codex-good",
            f"""
import json, sys, pathlib
args = sys.argv[1:]
if args[:2] == ["queue", "--help"]:
    print("Usage: codex queue --thread <THREAD> --message <TEXT> [--resume]")
    raise SystemExit(0)
if args and args[0] == "queue":
    mode = pathlib.Path({str(self.codex_mode_file)!r}).read_text().strip()
    thread = args[args.index("--thread") + 1] if "--thread" in args else None
    msg = args[args.index("--message") + 1] if "--message" in args else None
    rec = {{"args": args, "thread": thread, "message": msg, "mode": mode}}
    with open({str(self.wake_log)!r}, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec) + "\\n")
    if mode == "fail":
        print("simulated queue error", file=sys.stderr)
        raise SystemExit(1)
    if mode == "resume_warn":
        print(f"Queued message q1 for thread {{thread}}.")
        print(f"Warning: message was queued, but could not resume thread {{thread}}: simulated", file=sys.stderr)
        raise SystemExit(0)
    print(f"Queued message q1 for thread {{thread}}.")
    raise SystemExit(0)
raise SystemExit(2)
""",
        )

        self.bad_codex = _make_exec(
            self.bin_dir / "codex-no-queue",
            """
import sys
print("error: unrecognized subcommand 'queue'", file=sys.stderr)
raise SystemExit(2)
""",
        )

        self.fake_dsh = _make_exec(
            self.bin_dir / "dsh",
            f"""
import json, os, pathlib, re, subprocess, sys, time
args = sys.argv[1:]
if "--help" in args:
    if "desktop" in args:
        print('error: profile "desktop" is managed exclusively by the Electron application', file=sys.stderr)
        raise SystemExit(1)
    print("Usage: dsh --profile headless [options]")
    raise SystemExit(0)

prompt = sys.stdin.read()
mode = pathlib.Path({str(self.dsh_mode_file)!r}).read_text().strip()
print("[1220/220000:ERROR:electron/shell/common/mac/codesign_util.cc:149] SecCodeCheckValidity: noise", file=sys.stderr)

if mode == "missing_cred":
    print(json.dumps({{"type": "session", "sessionId": "session-test-1", "cwd": os.getcwd()}}))
    print(json.dumps({{"type": "final", "sessionId": "session-test-1", "reason": {{"kind": "error", "error": {{"code": "MISSING_CREDENTIAL", "message": "no API key"}}}}, "text": ""}}))
    raise SystemExit(1)
elif mode == "session_locked":
    print(json.dumps({{"type": "error", "message": 'session "session-live" is already owned by an active write handle'}}))
    print('dsh: session "session-live" is already owned by an active write handle', file=sys.stderr)
    raise SystemExit(1)
elif mode == "commit_no_done":
    pathlib.Path("worker_out.txt").write_text("edited without done\\n", encoding="utf-8")
    subprocess.run(["git", "add", "worker_out.txt"], check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "worker commit"], check=True, capture_output=True)
    print(json.dumps({{"type": "session", "sessionId": "session-test-3", "cwd": os.getcwd()}}))
    print(json.dumps({{"type": "final", "sessionId": "session-test-3", "reason": {{"kind": "completed"}}, "text": "all done"}}))
    raise SystemExit(0)
elif mode == "call_done":
    m = re.search(r"--token\\s+(\\S+)", prompt)
    token = m.group(1)
    pm = re.search(r"^project:\\s+(\\S+)$", prompt, re.M)
    proj = pm.group(1)
    r = subprocess.run(
        ["agentbus", "done", "--project", proj, "--token", token, "--status", "succeeded", "--summary", "implemented by fake dsh"],
        check=True,
        capture_output=True,
        text=True,
    )
    print(json.dumps({{"type": "session", "sessionId": "session-test-4", "cwd": os.getcwd()}}))
    print(json.dumps({{"type": "final", "sessionId": "session-test-4", "reason": {{"kind": "completed"}}, "text": "ok"}}))
    raise SystemExit(0)
elif mode == "sleep_clean":
    time.sleep(30)
elif mode == "sleep_dirty":
    pathlib.Path("partial.txt").write_text("half done\\n", encoding="utf-8")
    time.sleep(30)
raise SystemExit(1)
""",
        )

        self._orig_env = os.environ.copy()
        os.environ["AGENTBUS_HOME"] = str(self.home)
        os.environ["AGENTBUS_NO_NOTIFY"] = "1"
        os.environ["AGENTBUS_DISABLE_KICKSTART"] = "1"
        os.environ["AGENTBUS_CODEX_BIN"] = str(self.fake_codex)
        os.environ["AGENTBUS_DSH_BIN"] = str(self.fake_dsh)
        os.environ["PATH"] = f"{self.bin_dir}:{os.environ.get('PATH', '')}"
        os.environ["PYTHONPATH"] = str(REPO_ROOT)
        self.env = os.environ.copy()

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self._orig_env)
        self.tmp.cleanup()

    def run_cli(self, *args: str, cwd: Path | None = None, env_extra: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        env = dict(self.env)
        if env_extra:
            env.update(env_extra)
        return subprocess.run(
            [sys.executable, "-m", "agentbus", *args],
            cwd=str(cwd or self.root),
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )

    def read_wakes(self) -> list[dict]:
        if not self.wake_log.exists():
            return []
        return [json.loads(line) for line in self.wake_log.read_text(encoding="utf-8").splitlines() if line.strip()]

    def wait_for(self, pred, timeout: float = 8.0, interval: float = 0.1) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if pred():
                return
            time.sleep(interval)
        self.fail(f"condition not met within {timeout}s")

    def test_project_isolation_worktree_and_fail_closed(self) -> None:
        non_git = self.root / "plain"
        non_git.mkdir()
        r = self.run_cli("ls", cwd=non_git)
        self.assertNotEqual(r.returncode, 0)

        repo_a = _init_git_repo(self.root / "alpha")
        repo_b = _init_git_repo(self.root / "beta")
        # Unregistered repo fails closed.
        self.assertNotEqual(self.run_cli("ls", cwd=repo_a).returncode, 0)

        self.assertEqual(self.run_cli("init", cwd=repo_a).returncode, 0)
        self.assertEqual(self.run_cli("init", cwd=repo_b).returncode, 0)

        # Worktree of alpha resolves to alpha.
        wt_a = self.root / "alpha-wt"
        subprocess.run(["git", "worktree", "add", str(wt_a), "-b", "wt-branch"], cwd=str(repo_a), check=True, capture_output=True)

        prompt = self.root / "task.md"
        prompt.write_text("Do task\n", encoding="utf-8")

        d_a = self.run_cli("dispatch", "--to", "pull", "--from", "codex:tid-a", "--prompt-file", str(prompt), cwd=wt_a)
        self.assertEqual(d_a.returncode, 0, d_a.stderr)
        obj_a = json.loads(d_a.stdout)
        self.assertEqual(obj_a["project_id"], "alpha")
        self.assertEqual(obj_a["run_id"], "alpha-0001")

        d_b = self.run_cli("dispatch", "--to", "pull", "--from", "codex:tid-b", "--prompt-file", str(prompt), cwd=repo_b)
        self.assertEqual(d_b.returncode, 0, d_b.stderr)
        obj_b = json.loads(d_b.stdout)
        self.assertEqual(obj_b["project_id"], "beta")
        self.assertEqual(obj_b["run_id"], "beta-0001")

        claim_a = self.run_cli("claim", "--agent", "dsh", "--json", cwd=repo_a)
        self.assertEqual(claim_a.returncode, 0, claim_a.stderr)
        tok_a = json.loads(claim_a.stdout)["attempt_token"]

        # Cross-project token and run_id must fail closed!
        cross_tok = self.run_cli("done", "--token", tok_a, "--status", "succeeded", cwd=repo_b)
        self.assertNotEqual(cross_tok.returncode, 0)
        cross_run = self.run_cli("claim", "--run", "alpha-0001", "--agent", "dsh", cwd=repo_b)
        self.assertNotEqual(cross_run.returncode, 0)

    def test_concurrent_registry_init(self) -> None:
        repos = [_init_git_repo(self.root / f"proj-{i}") for i in range(6)]
        procs = [
            subprocess.Popen(
                [sys.executable, "-m", "agentbus", "init"],
                cwd=str(r),
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            for r in repos
        ]
        # Two concurrent inits on the same repo should both succeed idempotently.
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "agentbus", "init"],
                cwd=str(repos[0]),
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
        for p in procs:
            out, err = p.communicate(timeout=15)
            self.assertEqual(p.returncode, 0, err + out)

        ls_all = self.run_cli("ls", "--all", "--json", cwd=repos[0])
        self.assertEqual(ls_all.returncode, 0, ls_all.stderr)
        self.assertIsNotNone(get_project("proj-5"))

    def test_preflight_rules(self) -> None:
        repo = _init_git_repo(self.root / "pre")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "task.md"
        prompt.write_text("Task\n", encoding="utf-8")

        # Missing caller fails closed.
        r = self.run_cli("dispatch", "--to", "dsh", "--prompt-file", str(prompt), cwd=repo)
        self.assertEqual(r.returncode, 2)
        self.assertEqual(json.loads(r.stderr)["error_code"], "missing_caller")

        # --model rejected for DSH!
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--model", "deepseek-flash",
            "--from", "codex:t1", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(r.returncode, 2)
        err = json.loads(r.stderr)
        self.assertEqual(err["error_code"], "model_flag_unsupported")
        self.assertIn("--profile headless", err["fix_command"])

        # desktop profile forbidden!
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--profile", "desktop",
            "--from", "codex:t1", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(r.returncode, 2)
        self.assertEqual(json.loads(r.stderr)["error_code"], "profile_forbidden")

        # unpinned profile rejected!
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--profile", "custom",
            "--from", "codex:t1", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(r.returncode, 2)
        self.assertEqual(json.loads(r.stderr)["error_code"], "profile_not_pinned")

        # codex binary without `queue` rejected!
        r = self.run_cli(
            "dispatch", "--to", "pull", "--from", "codex:t1", "--prompt-file", str(prompt),
            cwd=repo, env_extra={"AGENTBUS_CODEX_BIN": str(self.bad_codex)},
        )
        self.assertEqual(r.returncode, 2)
        self.assertEqual(json.loads(r.stderr)["error_code"], "codex_queue_unavailable")

    def test_g0client10_pull_loop_async_verify_and_manual_resume(self) -> None:
        repo = _init_git_repo(self.root / "g0")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "g0.md"
        prompt.write_text("Implement G0CLIENT10\n", encoding="utf-8")

        # Run 1: dispatch -> claim -> done (returns verifying) -> reaper spawns detached _verify -> wake codex.
        d1 = json.loads(self.run_cli(
            "dispatch", "--to", "pull", "--from", "codex:thread-g0",
            "--verify", "echo verify-ok", "--prompt-file", str(prompt), cwd=repo,
        ).stdout)
        c1 = json.loads(self.run_cli("claim", "--agent", "dsh", "--json", cwd=repo).stdout)
        self.assertIn("--token", c1["done_succeeded"])

        done1 = json.loads(self.run_cli(
            "done", "--token", c1["attempt_token"], "--status", "succeeded", "--summary", "done g0", cwd=repo,
        ).stdout)
        self.assertEqual(done1["status"], "verifying")

        proj = get_project("g0")
        assert proj is not None
        reap_project(proj)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        w1 = self.read_wakes()[0]
        self.assertEqual(w1["thread"], "thread-g0")
        self.assertIn("status=SUCCEEDED", w1["message"])
        self.assertIn("delivery=at-least-once", w1["message"])
        self.assertIn(f"dedupe_key={d1['run_id']}/{d1['attempt_id']}", w1["message"])
        self.assertIn("--resume", w1["args"])

        # Duplicate done -> no second wake!
        dup = json.loads(self.run_cli(
            "done", "--token", c1["attempt_token"], "--status", "succeeded", cwd=repo,
        ).stdout)
        self.assertTrue(dup["duplicate"])
        time.sleep(0.2)
        self.assertEqual(len(self.read_wakes()), 1)

        # Run 2: timeout -> late old token refused -> manual claim --run -> new token wakes original caller again!
        d2 = json.loads(self.run_cli(
            "dispatch", "--to", "pull", "--from", "codex:thread-g0",
            "--lease", "1s", "--prompt-file", str(prompt), cwd=repo,
        ).stdout)
        c2_a1 = json.loads(self.run_cli("claim", "--run", d2["run_id"], "--agent", "dsh", "--json", cwd=repo).stdout)
        reap_project(proj, now=int(time.time()) + 5)
        self.assertEqual(len(self.read_wakes()), 2)
        self.assertIn("status=TIMEOUT", self.read_wakes()[1]["message"])

        # Old token must be rejected and cannot overwrite TIMEOUT!
        late = self.run_cli("done", "--token", c2_a1["attempt_token"], "--status", "succeeded", cwd=repo)
        self.assertNotEqual(late.returncode, 0)
        self.assertEqual(json.loads(late.stderr)["error_code"], "attempt_already_closed")

        # Manual resume creates a2 with a new token and keeps original caller callback.
        c2_a2 = json.loads(self.run_cli("claim", "--run", d2["run_id"], "--agent", "dsh", "--json", cwd=repo).stdout)
        self.assertEqual(c2_a2["attempt_no"], 2)
        self.assertNotEqual(c2_a2["attempt_token"], c2_a1["attempt_token"])
        self.assertEqual(c2_a2["will_wake"], "codex:thread-g0")

        done2 = self.run_cli("done", "--token", c2_a2["attempt_token"], "--status", "succeeded", "--summary", "resumed ok", cwd=repo)
        self.assertEqual(done2.returncode, 0, done2.stderr)
        self.assertEqual(len(self.read_wakes()), 3)
        self.assertEqual(self.read_wakes()[2]["thread"], "thread-g0")
        self.assertIn(f"dedupe_key={d2['run_id']}/{c2_a2['attempt_id']}", self.read_wakes()[2]["message"])

    def test_verify_failure_and_timeout_still_wake_planner(self) -> None:
        repo = _init_git_repo(self.root / "vfail")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("vfail")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("Test verify\n", encoding="utf-8")

        # Case 1: verify exits 7 -> GATE_FAILED wakes planner!
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:tv", "--verify", "echo boom && exit 7", "--prompt-file", str(prompt), cwd=repo)
        c1 = json.loads(self.run_cli("claim", "--agent", "dsh", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c1["attempt_token"], "--status", "succeeded", "--summary", "coded", cwd=repo)
        reap_project(proj)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertIn("status=GATE_FAILED", self.read_wakes()[0]["message"])
        self.assertIn("boom", self.read_wakes()[0]["message"])

        # Case 2: verify times out -> killed cleanly, GATE_FAILED (verify_timeout) wakes planner!
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:tv", "--verify", "sleep 20", "--verify-timeout", "1s", "--prompt-file", str(prompt), cwd=repo)
        c2 = json.loads(self.run_cli("claim", "--agent", "dsh", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c2["attempt_token"], "--status", "succeeded", cwd=repo)
        reap_project(proj)
        self.wait_for(lambda: len(self.read_wakes()) == 2, timeout=10.0)
        self.assertIn("failure_class=verify_timeout", self.read_wakes()[1]["message"])

    def test_codex_resume_warning_outbox_dead_and_stale_sending(self) -> None:
        repo = _init_git_repo(self.root / "out")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("out")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("Outbox test\n", encoding="utf-8")

        # 1. Resume warning detected even when codex exits 0.
        self.codex_mode_file.write_text("resume_warn", encoding="utf-8")
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:to", "--prompt-file", str(prompt), cwd=repo)
        c1 = json.loads(self.run_cli("claim", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c1["attempt_token"], "--status", "succeeded", cwd=repo)
        ls1 = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        self.assertIn("RESUME_WARN", ls1["runs"][0]["flags"])

        # 2. Repeated send failure reaches dead outbox.
        self.codex_mode_file.write_text("fail", encoding="utf-8")
        d2 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:to", "--prompt-file", str(prompt), cwd=repo).stdout)
        c2 = json.loads(self.run_cli("claim", "--run", d2["run_id"], "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c2["attempt_token"], "--status", "failed", "--summary", "oops", cwd=repo)
        t = int(time.time()) + 10
        for _ in range(5):
            reap_project(proj, now=t)
            t += 600
        ls2 = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        r2 = [x for x in ls2["runs"] if x["run_id"] == d2["run_id"]][0]
        self.assertIn("DEAD_OUTBOX", r2["flags"])

        # 3. Stale 'sending' row recovered and delivered.
        self.codex_mode_file.write_text("ok", encoding="utf-8")
        d3 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:to", "--prompt-file", str(prompt), cwd=repo).stdout)
        c3 = json.loads(self.run_cli("claim", "--run", d3["run_id"], "--json", cwd=repo).stdout)
        conn = connect_bus("out")
        conn.execute("BEGIN IMMEDIATE")
        from agentbus.store import enqueue_wake_in_tx
        enqueue_wake_in_tx(conn, project_id="out", run_id=d3["run_id"], attempt_id=c3["attempt_id"], status="blocked", failure_class="blocked", retryable=False, summary="need input")
        conn.execute("UPDATE outbox SET status='sending', sending_started_at=? WHERE run_id=?", (int(time.time()) - 120, d3["run_id"]))
        conn.execute("COMMIT")
        conn.close()
        reap_project(proj)
        self.assertTrue(any(d3["run_id"] in w["message"] for w in self.read_wakes()))

    def test_waiting_planner_stalled_and_clear(self) -> None:
        repo = _init_git_repo(self.root / "stall")
        self.assertEqual(self.run_cli("init", "--planner-grace", "5s", cwd=repo).returncode, 0)
        proj = get_project("stall")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("Stall test\n", encoding="utf-8")

        self.run_cli("dispatch", "--to", "pull", "--from", "codex:ts", "--prompt-file", str(prompt), cwd=repo)
        c = json.loads(self.run_cli("claim", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c["attempt_token"], "--status", "succeeded", cwd=repo)

        future = int(time.time()) + 30
        s1 = reap_project(proj, now=future)
        self.assertEqual(s1["stalled_alerts"], 1)
        # Idempotent: second reap does not re-alert.
        s2 = reap_project(proj, now=future + 30)
        self.assertEqual(s2["stalled_alerts"], 0)

        # New dispatch from the same caller clears WAITING_PLANNER.
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:ts", "--prompt-file", str(prompt), cwd=repo)
        conn = connect_bus("stall")
        cnt = conn.execute("SELECT COUNT(*) AS c FROM runs WHERE waiting_planner = 1").fetchone()["c"]
        conn.close()
        self.assertEqual(cnt, 0)

    def test_dsh_spawn_adapter_structured_only_and_retry_safety(self) -> None:
        repo = _init_git_repo(self.root / "dshproj")
        self.assertEqual(self.run_cli("init", "--max-retries", "1", cwd=repo).returncode, 0)
        proj = get_project("dshproj")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("DSH task\n", encoding="utf-8")

        # Mode A: MISSING_CREDENTIAL (with Electron stderr noise ignored).
        self.dsh_mode_file.write_text("missing_cred", encoding="utf-8")
        d1 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo).stdout)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        m1 = self.read_wakes()[0]["message"]
        self.assertIn("status=FAILED", m1)
        self.assertIn("failure_class=credential_error", m1)
        self.assertIn("retryable=false", m1)
        cmd_log = json.loads((self.home / "projects" / "dshproj" / "logs" / f"{d1['attempt_id']}.cmd.json").read_text())
        self.assertIn("--add-dir", cmd_log["cmd"])
        self.assertEqual(cmd_log["permission_mode"], "workspace-write")
        self.assertEqual(cmd_log["approval_policy"], "ask")

        # Mode B: session.lock JSON error without code -> classified as `unknown`, never guessed retryable.
        self.dsh_mode_file.write_text("session_locked", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--session-id", "session-live", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 2)
        m2 = self.read_wakes()[1]["message"]
        self.assertIn("status=FAILED", m2)
        self.assertIn("failure_class=unknown", m2)
        self.assertIn("retryable=false", m2)

        # Mode C: commit + exit 0 without calling `agentbus done` -> ORPHANED (never SUCCEEDED!).
        self.dsh_mode_file.write_text("commit_no_done", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 3)
        m3 = self.read_wakes()[2]["message"]
        self.assertIn("status=ORPHANED", m3)
        self.assertIn("failure_class=no_done_receipt", m3)

        # Mode D: fake dsh calls `agentbus done --token` -> SUCCEEDED.
        self.dsh_mode_file.write_text("call_done", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 4)
        self.assertIn("status=SUCCEEDED", self.read_wakes()[3]["message"])

        # Mode E1: spawn timeout on CLEAN repo -> auto-retries once!
        self.dsh_mode_file.write_text("sleep_clean", encoding="utf-8")
        d5 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--from", "codex:td", "--lease", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        conn = connect_bus("dshproj")
        self.wait_for(lambda: conn.execute("SELECT status FROM attempts WHERE attempt_id=?", (d5["attempt_id"],)).fetchone()["status"] == "running")
        conn.close()
        rs = reap_project(proj, now=int(time.time()) + 10)
        self.assertEqual(rs["auto_retries"], 1)
        # Cancel retry so test doesn't leave sleepers around.
        self.run_cli("cancel", "--run", d5["run_id"], cwd=repo)

        # Mode E2: spawn timeout on DIRTY repo -> skips auto-retry and wakes planner immediately!
        self.dsh_mode_file.write_text("sleep_dirty", encoding="utf-8")
        d6 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--from", "codex:td", "--lease", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        self.wait_for(lambda: (repo / "partial.txt").exists())
        rs2 = reap_project(proj, now=int(time.time()) + 10)
        self.assertEqual(rs2["auto_retries"], 0)
        self.wait_for(lambda: len(self.read_wakes()) == 5)
        self.assertIn("status=TIMEOUT", self.read_wakes()[4]["message"])
        self.assertIn("skipped auto-retry because workspace changed", self.read_wakes()[4]["message"])


if __name__ == "__main__":
    unittest.main()
