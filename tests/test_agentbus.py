from __future__ import annotations

import json
import os
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from agentbus.events import log_event  # noqa: E402
from agentbus.reaper import reap_project  # noqa: E402
from agentbus.registry import get_project  # noqa: E402
from agentbus.store import connect_bus, enqueue_wake_in_tx  # noqa: E402
from agentbus.verify import is_pid_alive  # noqa: E402

V0_BUS_SCHEMA = """
CREATE TABLE counters (
  name  TEXT PRIMARY KEY,
  value INTEGER NOT NULL
);
CREATE TABLE runs (
  run_id            TEXT PRIMARY KEY,
  project_id        TEXT NOT NULL,
  caller_agent      TEXT NOT NULL,
  caller_session_id TEXT NOT NULL,
  caller_cwd        TEXT,
  target_agent      TEXT NOT NULL,
  target_profile    TEXT,
  target_model      TEXT,
  dsh_session_id    TEXT,
  permission_mode   TEXT,
  approval_policy   TEXT,
  prompt_path       TEXT NOT NULL,
  verify_cmd        TEXT,
  verify_timeout_s  INTEGER NOT NULL DEFAULT 600,
  lease_s           INTEGER NOT NULL DEFAULT 1800,
  planner_grace_s   INTEGER NOT NULL DEFAULT 600,
  max_auto_retries  INTEGER NOT NULL DEFAULT 1,
  auto_retries_used INTEGER NOT NULL DEFAULT 0,
  state             TEXT NOT NULL,
  active_attempt_id TEXT,
  waiting_planner   INTEGER NOT NULL DEFAULT 0,
  planner_due_at    INTEGER,
  planner_notified  INTEGER NOT NULL DEFAULT 0,
  last_wake_warning TEXT,
  parent_run_id     TEXT,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL
);
CREATE TABLE attempts (
  attempt_id        TEXT PRIMARY KEY,
  attempt_token     TEXT NOT NULL UNIQUE,
  run_id            TEXT NOT NULL REFERENCES runs(run_id),
  attempt_no        INTEGER NOT NULL,
  dispatch_mode     TEXT NOT NULL,
  worker_agent      TEXT NOT NULL,
  worker_session_id TEXT,
  worker_pid        INTEGER,
  start_head_sha    TEXT,
  start_dirty_count INTEGER,
  end_head_sha      TEXT,
  end_dirty_count   INTEGER,
  verify_started    INTEGER NOT NULL DEFAULT 0,
  verify_pid        INTEGER,
  verify_due_at     INTEGER,
  verify_exit_code  INTEGER,
  lease_until       INTEGER,
  status            TEXT NOT NULL,
  failure_class     TEXT,
  retryable         INTEGER NOT NULL DEFAULT 0,
  commit_sha        TEXT,
  summary           TEXT,
  evidence_path     TEXT,
  cmd_path          TEXT,
  stdout_path       TEXT,
  stderr_path       TEXT,
  verify_log_path   TEXT,
  wake_enqueued     INTEGER NOT NULL DEFAULT 0,
  started_at        INTEGER,
  finished_at       INTEGER,
  UNIQUE(run_id, attempt_no)
);
CREATE TABLE outbox (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  wake_id            TEXT NOT NULL UNIQUE,
  run_id             TEXT NOT NULL REFERENCES runs(run_id),
  attempt_id         TEXT NOT NULL REFERENCES attempts(attempt_id),
  event_type         TEXT NOT NULL,
  target_agent       TEXT NOT NULL,
  target_session_id  TEXT NOT NULL,
  target_cwd         TEXT,
  payload_json       TEXT NOT NULL,
  status             TEXT NOT NULL DEFAULT 'pending',
  attempts           INTEGER NOT NULL DEFAULT 0,
  max_attempts       INTEGER NOT NULL DEFAULT 5,
  next_retry_at      INTEGER NOT NULL,
  sending_started_at INTEGER,
  last_error         TEXT,
  created_at         INTEGER NOT NULL,
  sent_at            INTEGER,
  UNIQUE(run_id, attempt_id, event_type)
);
CREATE INDEX idx_attempts_status_lease ON attempts(status, lease_until);
CREATE INDEX idx_attempts_run ON attempts(run_id);
CREATE INDEX idx_outbox_status_retry ON outbox(status, next_retry_at);
CREATE INDEX idx_runs_waiting ON runs(waiting_planner, planner_due_at);
"""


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
        self.tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.root = Path(self.tmp.name)
        self.home = self.root / "agentbus_home"
        self.bin_dir = self.root / "bin"
        self.bin_dir.mkdir(parents=True)
        self.wake_log = self.root / "codex_calls.jsonl"
        self.codex_mode_file = self.root / "codex_mode.txt"
        self.codex_mode_file.write_text("ok", encoding="utf-8")
        self.dsh_mode_file = self.root / "dsh_mode.txt"
        self.dsh_mode_file.write_text("missing_cred", encoding="utf-8")
        self.dsh_home = self.root / "dsh_home"
        self.dsh_home.mkdir()
        self.codex_home = self.root / "codex_home"
        self.codex_home.mkdir()

        self.agentbus_bin = _make_exec(
            self.bin_dir / "agentbus",
            f"""
import sys
sys.path.insert(0, {str(REPO_ROOT)!r})
from agentbus.cli import main
raise SystemExit(main())
""",
        )

        codex_body = f"""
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
    else:
        print(f"Queued message q1 for thread {{thread}}.")
    if mode != "no_queue_row":
        import os, sqlite3, time
        home = os.environ.get("CODEX_HOME")
        if home:
            qdb = pathlib.Path(home) / "queue_1.sqlite"
            qdb.parent.mkdir(parents=True, exist_ok=True)
            con = sqlite3.connect(str(qdb))
            con.execute("CREATE TABLE IF NOT EXISTS queued_items (id TEXT PRIMARY KEY, thread_id TEXT, payload_json TEXT, queue_order INTEGER, created_at_ms INTEGER, updated_at_ms INTEGER)")
            now_ms = int(time.time() * 1000)
            con.execute("INSERT OR REPLACE INTO queued_items VALUES (?, ?, ?, ?, ?, ?)", (f"qi-{{time.time_ns()}}", thread, json.dumps({{"UserInput": {{"content": [{{"type": "text", "text": msg}}]}}}}), 0, now_ms, now_ms))
            con.commit()
            con.close()
    if mode == "kill_after_log":
        import os, signal, time
        os.kill(os.getppid(), signal.SIGKILL)
        time.sleep(0.2)
        raise SystemExit(9)
    raise SystemExit(0)
raise SystemExit(2)
"""
        self.fake_codex = _make_exec(self.bin_dir / "codex-good", codex_body)
        # Also discoverable by bare name on PATH (runtime path discovery tests).
        _make_exec(self.bin_dir / "codex", codex_body)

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
    m = re.search(r"attempt_id:\\s+(\\S+)", prompt)
    name = f"partial-{{m.group(1)}}.txt" if m else "partial.txt"
    pathlib.Path(name).write_text("half done\\n", encoding="utf-8")
    time.sleep(30)
raise SystemExit(1)
""",
        )

        self._orig_env = os.environ.copy()
        for key in ("AGENTBUS_AGENTS_TOML", "AGENTBUS_CALLER", "CODEX_THREAD_ID", "CODEX_SESSION_ID", "AGENTBUS_PROJECT"):
            os.environ.pop(key, None)
        os.environ["AGENTBUS_HOME"] = str(self.home)
        os.environ["AGENTBUS_NO_NOTIFY"] = "1"
        os.environ["AGENTBUS_DISABLE_KICKSTART"] = "1"
        os.environ["AGENTBUS_DISABLE_WINDOW_CHECK"] = "1"
        os.environ.pop("AGENTBUS_CODEX_WAKE_CONSUMER", None)
        os.environ["AGENTBUS_CODEX_BIN"] = str(self.fake_codex)
        os.environ["AGENTBUS_DSH_BIN"] = str(self.fake_dsh)
        os.environ["DSH_HOME"] = str(self.dsh_home)
        os.environ["CODEX_HOME"] = str(self.codex_home)
        os.environ["AGENTBUS_STATE"] = str(self.home)
        os.environ["PATH"] = f"{self.bin_dir}:{os.environ.get('PATH', '')}"
        os.environ["PYTHONPATH"] = str(REPO_ROOT)
        self.env = os.environ.copy()

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self._orig_env)
        self.tmp.cleanup()

    def run_cli(
        self,
        *args: str,
        cwd: Path | None = None,
        env_extra: dict[str, str | None] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = dict(self.env)
        if env_extra:
            for k, v in env_extra.items():
                if v is None:
                    env.pop(k, None)
                else:
                    env[k] = v
        return subprocess.run(
            [sys.executable, "-m", "agentbus", *args],
            cwd=str(cwd or self.root),
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )

    def popen_cli(self, *args: str, cwd: Path | None = None, env_extra: dict[str, str] | None = None) -> subprocess.Popen[str]:
        env = dict(self.env)
        if env_extra:
            env.update(env_extra)
        return subprocess.Popen(
            [sys.executable, "-m", "agentbus", *args],
            cwd=str(cwd or self.root),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def invoke_main(
        self,
        *args: str,
        cwd: Path | None = None,
        env_extra: dict[str, str | None] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        """Run the CLI in-process (for tests that patch host adapters)."""
        import contextlib
        import io
        from agentbus.cli import main as cli_main

        old_cwd = os.getcwd()
        saved: dict[str, str | None] = {}
        try:
            if env_extra:
                for k, v in env_extra.items():
                    saved[k] = os.environ.get(k)
                    if v is None:
                        os.environ.pop(k, None)
                    else:
                        os.environ[k] = v
            os.chdir(cwd or self.root)
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = cli_main(list(args))
            return subprocess.CompletedProcess(list(args), rc, out.getvalue(), err.getvalue())
        finally:
            os.chdir(old_cwd)
            for k, old in saved.items():
                if old is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = old

    def read_wakes(self) -> list[dict]:
        if not self.wake_log.exists():
            return []
        return [json.loads(line) for line in self.wake_log.read_text(encoding="utf-8").splitlines() if line.strip()]

    def _rollout_path(self, thread: str) -> Path:
        d = self.codex_home / "sessions" / "2026" / "12" / "21"
        d.mkdir(parents=True, exist_ok=True)
        return d / f"rollout-2026-12-21T00-00-00-{thread}.jsonl"

    def advance_rollout_for(self, thread: str) -> Path:
        path = self._rollout_path(thread)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"type": "turn", "thread": thread, "n": path.stat().st_size + 1}) + "\n")
        return path

    def consume_queued_wakes(self, *, advance_rollout: bool = True) -> list[str]:
        q = self.codex_home / "queue_1.sqlite"
        threads: list[str] = []
        if q.exists():
            con = sqlite3.connect(str(q))
            try:
                rows = con.execute("SELECT DISTINCT thread_id FROM queued_items").fetchall()
                threads = [r[0] for r in rows if r[0]]
                con.execute("DELETE FROM queued_items")
                con.commit()
            finally:
                con.close()
        if advance_rollout:
            for thread in threads:
                self.advance_rollout_for(thread)
        return threads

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

    def test_receipt_fallback_marker_resolution_and_reaper_settlement(self) -> None:
        from agentbus.receipts import receipt_dir, write_done_receipt

        repo = _init_git_repo(self.root / "rcpt")
        init_res = self.run_cli("init", cwd=repo)
        self.assertEqual(init_res.returncode, 0, init_res.stderr)
        marker_path = repo / ".git" / "agentbus.json"
        self.assertTrue(marker_path.is_file())
        self.assertEqual(marker_path.stat().st_mode & 0o777, 0o600)
        marker = json.loads(marker_path.read_text(encoding="utf-8"))
        self.assertEqual((marker["version"], marker["project_id"]), (1, "rcpt"))
        self.assertEqual(Path(marker["root_path"]), repo.resolve())
        proj = get_project("rcpt")
        assert proj is not None

        prompt = self.root / "rcpt.md"
        prompt.write_text("Receipt fallback task\n", encoding="utf-8")
        # 1) cwd + marker resolves without touching the global registry.
        registry = self.home / "registry.sqlite"
        moved: list[tuple[Path, Path]] = []
        for suffix in ("", "-wal", "-shm"):
            src = Path(str(registry) + suffix)
            if src.exists():
                dst = Path(str(registry) + suffix + ".away")
                src.rename(dst)
                moved.append((src, dst))
        try:
            ls_marker = self.run_cli("ls", "--json", cwd=repo)
            self.assertEqual(ls_marker.returncode, 0, ls_marker.stderr)
            self.assertFalse(registry.exists(), "marker-based project resolution must not read/recreate the registry")
            other = _init_git_repo(self.root / "uninit")
            missing_marker = self.run_cli("ls", cwd=other)
            self.assertNotEqual(missing_marker.returncode, 0)
            self.assertIn("agentbus.json", missing_marker.stderr)
        finally:
            for src, dst in moved:
                dst.rename(src)

        # 2) DB unreachable (sandbox-like): done degrades to a local receipt file.
        d = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--from", "codex:tr", "--prompt-file", str(prompt), cwd=repo
            ).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        blocked = self.root / "blocked-home"
        blocked.write_text("not a directory", encoding="utf-8")
        fallback = self.run_cli(
            "done", "--token", c["attempt_token"], "--run", d["run_id"], "--status", "succeeded",
            "--summary", "sandboxed done", cwd=repo, env_extra={"AGENTBUS_HOME": str(blocked / "home")},
        )
        self.assertEqual(fallback.returncode, 0, fallback.stderr)
        fj = json.loads(fallback.stdout)
        self.assertTrue(fj["ok"])
        self.assertTrue(fj["receipt_fallback"])
        self.assertEqual((fj["project_id"], fj["run_id"], fj["status"]), ("rcpt", d["run_id"], "receipt_written"))
        receipt_path = Path(fj["receipt_path"])
        self.assertEqual(receipt_path.parent, (repo / ".git" / "agentbus" / "receipts").resolve())
        self.assertEqual(receipt_path.name, f"{c['attempt_token']}.json")
        self.assertEqual(receipt_path.stat().st_mode & 0o777, 0o600)
        rdata = json.loads(receipt_path.read_text(encoding="utf-8"))
        self.assertEqual(
            (rdata["project_id"], rdata["token"], rdata["run_id"], rdata["status"]),
            ("rcpt", c["attempt_token"], d["run_id"], "succeeded"),
        )
        # Done again in fallback mode must not clobber the receipt.
        fallback2 = self.run_cli(
            "done", "--token", c["attempt_token"], "--run", d["run_id"], "--status", "failed",
            "--summary", "overwrite attempt", cwd=repo, env_extra={"AGENTBUS_HOME": str(blocked / "home")},
        )
        self.assertEqual(fallback2.returncode, 0, fallback2.stderr)
        self.assertEqual(json.loads(receipt_path.read_text(encoding="utf-8"))["status"], "succeeded")
        # Until the reaper runs, the bus attempt is still running.
        why_pre = self._why(d["run_id"], repo)
        self.assertEqual(why_pre["active_attempt"]["status"], "running")

        # 3) Reaper settles the receipt into the bus DB exactly like direct done.
        rs = reap_project(proj)
        self.assertEqual(rs["receipts_settled"], 1)
        self.assertFalse(receipt_path.exists())
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        why1 = self._why(d["run_id"], repo)
        self.assertEqual(why1["run"]["state"], "succeeded")
        self.assertEqual(why1["active_attempt"]["status"], "succeeded")
        self.assertEqual(why1["active_attempt"]["summary"], "sandboxed done")
        kinds1 = [e["kind"] for e in why1["timeline"]]
        self.assertIn("receipt_settled", kinds1)
        self.assertEqual(kinds1.count("attempt_finished"), 1)
        settled_ev = [e for e in why1["timeline"] if e["kind"] == "receipt_settled"][-1]
        self.assertEqual(settled_ev["data"]["receipt_path"], str(receipt_path))
        self.assertIn("wake_dispatched", kinds1)

        # 4) Replaying an already-settled receipt is idempotent (duplicate, no second wake).
        write_done_receipt(
            repo / ".git",
            project_id="rcpt",
            token=c["attempt_token"],
            run_id=d["run_id"],
            status="succeeded",
            summary="sandboxed done",
            commit=None,
            evidence=None,
        )
        rs_dup = reap_project(proj)
        self.assertEqual(rs_dup["receipts_settled"], 0)
        self.assertFalse(receipt_path.exists())
        why_dup = self._why(d["run_id"], repo)
        self.assertEqual([e["kind"] for e in why_dup["timeline"]].count("attempt_finished"), 1)

        # 5) Malformed / mismatched receipts are quarantined, never applied.
        rdir = receipt_dir(repo / ".git")
        bad_json = rdir / "garbage.json"
        bad_json.write_text("{not json", encoding="utf-8")
        bad_proj = rdir / "otherproj.json"
        bad_proj.write_text(
            json.dumps({"version": 1, "project_id": "elsewhere", "token": c["attempt_token"], "status": "failed"}),
            encoding="utf-8",
        )
        bad_status = rdir / "badstatus.json"
        bad_status.write_text(
            json.dumps({"version": 1, "project_id": "rcpt", "token": c["attempt_token"], "status": "exploded"}),
            encoding="utf-8",
        )
        rs_bad = reap_project(proj)
        self.assertEqual(rs_bad["receipts_settled"], 0)
        self.assertTrue((rdir / "garbage.json.invalid").exists())
        self.assertTrue((rdir / "otherproj.json.rejected").exists())
        self.assertTrue((rdir / "badstatus.json.rejected").exists())
        self.assertEqual(self._why(d["run_id"], repo)["active_attempt"]["status"], "succeeded")

        # 6) Receipt + run with async verify: reaper settles to verifying, then verify wakes the planner.
        d2 = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--from", "codex:tr", "--verify", "exit 7", "--prompt-file", str(prompt), cwd=repo
            ).stdout
        )
        c2 = json.loads(self.run_cli("claim", "--run", d2["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        fb2 = self.run_cli(
            "done", "--token", c2["attempt_token"], "--run", d2["run_id"], "--status", "succeeded",
            "--summary", "needs verify", cwd=repo, env_extra={"AGENTBUS_HOME": str(blocked / "home")},
        )
        self.assertEqual(fb2.returncode, 0, fb2.stderr)
        rs2 = reap_project(proj)
        self.assertEqual(rs2["receipts_settled"], 1)
        why_v1 = self._why(d2["run_id"], repo)
        self.assertIn(why_v1["active_attempt"]["status"], ("verifying", "gate_failed"))
        kinds_v1 = [e["kind"] for e in why_v1["timeline"]]
        self.assertIn("receipt_settled", kinds_v1)
        self.assertIn("verification_requested", kinds_v1)
        reap_project(proj)
        self.wait_for(lambda: len(self.read_wakes()) == 2, timeout=10.0)
        self.assertIn("status=GATE_FAILED", self.read_wakes()[1]["message"])

    def test_registry_journal_mode_delete_and_legacy_wal_conversion(self) -> None:
        """The registry stays in DELETE (rollback journal) mode so sandboxed sessions
        (readable but not writable ~/.agentbus) can read it without SQLite creating
        -shm/-wal index files; a legacy WAL registry is normalized in place."""
        repo = _init_git_repo(self.root / "regmode")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        db = self.home / "registry.sqlite"
        conn = sqlite3.connect(db)
        try:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        finally:
            conn.close()

        # Simulate a legacy WAL registry: switch the header to WAL, then close cleanly
        # (checkpointed; -wal/-shm removed; the header stays WAL).
        conn = sqlite3.connect(db)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("CREATE TABLE IF NOT EXISTS legacy_probe(x)")
        finally:
            conn.close()
        conn = sqlite3.connect(db)
        try:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        finally:
            conn.close()

        proj = get_project("regmode")
        self.assertIsNotNone(proj)
        conn2 = sqlite3.connect(db)
        try:
            self.assertEqual(conn2.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            # Conversion must not lose data.
            self.assertEqual(conn2.execute("SELECT count(*) FROM legacy_probe").fetchone()[0], 0)
        finally:
            conn2.close()
        self.assertFalse(Path(str(db) + "-wal").exists())
        self.assertFalse(Path(str(db) + "-shm").exists())

    def test_done_receipt_fallback_when_bus_unreachable_from_outside_repo(self) -> None:
        """dshx worker layout: the task cwd is a non-git parent dir while the
        registered project repo lives deeper, and the bus DB is unreachable
        (workspace-write sandbox). done resolves the project via the registry and
        lands the receipt where the reaper scans instead of failing closed."""
        from unittest import mock

        repo = _init_git_repo(self.root / "srcrepo")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode,  0)
        prompt = self.root / "srcrepo.md"
        prompt.write_text("Receipt from outside the repo\n", encoding="utf-8")
        d = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--from", "codex:tr", "--prompt-file", str(prompt), cwd=repo
            ).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)

        work_dir = self.root / "workdir-outside"
        work_dir.mkdir()
        with mock.patch(
            "agentbus.commands.done.connect_bus",
            side_effect=sqlite3.OperationalError("unable to open database file (14)"),
        ):
            fb = self.invoke_main(
                "done", "--project", "srcrepo", "--run", d["run_id"], "--token", c["attempt_token"],
                "--status", "succeeded", "--summary", "sandboxed done from parent dir",
                cwd=work_dir,
            )
        self.assertEqual(fb.returncode, 0, fb.stderr)
        fbj = json.loads(fb.stdout)
        self.assertTrue(fbj["ok"])
        self.assertTrue(fbj["receipt_fallback"])
        self.assertEqual(fbj["project_id"], "srcrepo")
        fb_path = Path(fbj["receipt_path"])
        self.assertEqual(fb_path.parent, (repo / ".git" / "agentbus" / "receipts").resolve())
        rdata = json.loads(fb_path.read_text(encoding="utf-8"))
        self.assertEqual(
            (rdata["project_id"], rdata["token"], rdata["run_id"], rdata["status"]),
            ("srcrepo", c["attempt_token"], d["run_id"], "succeeded"),
        )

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

        # DSH model defaults and per-dispatch overrides are accepted in dry-run.
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:t1",
            "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        mj = json.loads(r.stdout)
        self.assertEqual((mj["target_model"], mj["target_reasoning_effort"]), ("opencode-go/deepseek-v4.1-flash", "high"))
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--model", "qwen-server/qwen4-iq3xxs",
            "--reasoning-effort", "xhigh", "--from", "codex:t1", "--prompt-file", str(prompt),
            "--dry-run", cwd=repo,
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        mj2 = json.loads(r.stdout)
        self.assertEqual((mj2["target_model"], mj2["target_reasoning_effort"]), ("qwen-server/qwen4-iq3xxs", "xhigh"))
        bad_eff = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--reasoning-effort", "ultra",
            "--from", "codex:t1", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(bad_eff.returncode, 2)
        self.assertEqual(json.loads(bad_eff.stderr)["error_code"], "invalid_reasoning_effort")
        bad_model = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--model", "bad model",
            "--from", "codex:t1", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(bad_model.returncode, 2)
        self.assertEqual(json.loads(bad_model.stderr)["error_code"], "invalid_model")

        # desktop profile forbidden!
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--profile", "desktop",
            "--from", "codex:t1", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(r.returncode, 2)
        self.assertEqual(json.loads(r.stderr)["error_code"], "profile_forbidden")

        # unpinned profile rejected!
        r = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--profile", "custom",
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

        # 1. Resume warning is a raw diagnostic only; exit 0 stays WAITING_CONSUME until measured.
        self.codex_mode_file.write_text("resume_warn", encoding="utf-8")
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:to", "--prompt-file", str(prompt), cwd=repo)
        c1 = json.loads(self.run_cli("claim", "--json", cwd=repo).stdout)
        done1 = self.run_cli("done", "--token", c1["attempt_token"], "--status", "succeeded", cwd=repo)
        self.assertEqual(done1.returncode, 0, done1.stderr)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        ls1 = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        self.assertEqual(ls1["runs"][0]["flags"], ["WAITING_CONSUME"])
        why1 = self._why(c1["run_id"], repo)
        self.assertEqual(why1["outbox"][0]["status"], "dispatched")
        self.assertIn("could not resume thread", why1["outbox"][0]["last_error"] or "")
        dispatch_ev = [e for e in why1["timeline"] if e["kind"] == "wake_dispatched"][-1]
        self.assertIn("could not resume thread", dispatch_ev["data"]["resume_warning"] or "")
        self.assertFalse(any(f.startswith("RESUME_") for f in why1["derived"]["flags"]))
        self.consume_queued_wakes()
        why1c = self._why(c1["run_id"], repo)
        self.assertEqual(why1c["derived"]["flags"], ["WAITING_PLANNER"])
        self.assertEqual(why1c["outbox"][0]["status"], "consumed")
        consumed_ev = [e for e in why1c["timeline"] if e["kind"] == "wake_consumed"][-1]
        self.assertEqual(consumed_ev["data"]["evidence"], "rollout_advanced")
        self.assertEqual(consumed_ev["data"]["strength"], "strong")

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

    def _why(self, run_id: str, cwd: Path) -> dict:
        r = self.run_cli("why", run_id, "--json", cwd=cwd)
        self.assertEqual(r.returncode, 0, r.stderr)
        return json.loads(r.stdout)

    def _insert_queued_spawn_run(self, project_id: str, run_id: str, queued_until: int, prompt_path: Path, root: Path) -> None:
        now = int(time.time())
        conn = connect_bus(project_id)
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            INSERT INTO runs(run_id, project_id, caller_agent, caller_session_id, caller_cwd, target_agent,
              prompt_path, state, active_attempt_id, created_at, updated_at)
            VALUES (?, ?, 'codex', ?, ?, 'dsh', ?, 'queued', ?, ?, ?)
            """,
            (run_id, project_id, f"thread-{run_id}", str(root), str(prompt_path), f"{run_id}-a1", now, now),
        )
        conn.execute(
            """
            INSERT INTO attempts(attempt_id, attempt_token, run_id, attempt_no, dispatch_mode,
              worker_agent, status, queued_until)
            VALUES (?, ?, ?, 1, 'spawn', 'dsh', 'queued', ?)
            """,
            (f"{run_id}-a1", f"{run_id}-tok", run_id, queued_until),
        )
        conn.execute("COMMIT")
        conn.close()

    def test_v0_db_migration_backfills_events_and_clears_denormalized(self) -> None:
        repo = _init_git_repo(self.root / "legacy")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        db_path = self.home / "projects" / "legacy" / "bus.sqlite"
        db_path.unlink()
        t0 = 1_700_000_000
        v0 = sqlite3.connect(str(db_path))
        v0.executescript(V0_BUS_SCHEMA)
        v0.execute("INSERT INTO counters(name, value) VALUES('run_seq', 2)")
        v0.execute(
            """
            INSERT INTO runs(run_id, project_id, caller_agent, caller_session_id, target_agent, prompt_path,
              state, active_attempt_id, waiting_planner, planner_due_at, planner_notified, created_at, updated_at)
            VALUES ('legacy-0001', 'legacy', 'codex', 'old-thread', 'pull', '/tmp/p1.md',
              'succeeded', 'legacy-0001-a1', 1, ?, 1, ?, ?)
            """,
            (t0 + 610, t0, t0 + 10),
        )
        v0.execute(
            """
            INSERT INTO runs(run_id, project_id, caller_agent, caller_session_id, target_agent, prompt_path,
              state, active_attempt_id, created_at, updated_at)
            VALUES ('legacy-0002', 'legacy', 'codex', 'other-thread', 'pull', '/tmp/p2.md',
              'queued', 'legacy-0002-a1', ?, ?)
            """,
            (t0 + 20, t0 + 20),
        )
        v0.execute(
            """
            INSERT INTO attempts(attempt_id, attempt_token, run_id, attempt_no, dispatch_mode, worker_agent,
              status, started_at, finished_at, wake_enqueued, summary)
            VALUES ('legacy-0001-a1', 'legacy-tok-1', 'legacy-0001', 1, 'pull', 'dsh', 'succeeded', ?, ?, 1, 'old done')
            """,
            (t0 + 5, t0 + 8),
        )
        v0.execute(
            """
            INSERT INTO attempts(attempt_id, attempt_token, run_id, attempt_no, dispatch_mode, worker_agent,
              status, wake_enqueued)
            VALUES ('legacy-0002-a1', 'legacy-tok-2', 'legacy-0002', 1, 'pull', 'pull', 'queued', 0)
            """
        )
        v0.execute(
            """
            INSERT INTO outbox(wake_id, run_id, attempt_id, event_type, target_agent, target_session_id,
              payload_json, status, attempts, max_attempts, next_retry_at, created_at, sent_at)
            VALUES ('wake-legacy1', 'legacy-0001', 'legacy-0001-a1', 'wake_planner', 'codex', 'old-thread',
              ?, 'sent', 1, 5, ?, ?, ?)
            """,
            (json.dumps({"run_id": "legacy-0001", "status": "SUCCEEDED"}), t0, t0 + 8, t0 + 9),
        )
        v0.commit()
        v0.close()

        proj = get_project("legacy")
        assert proj is not None

        # Opening the bus lazily migrates the v0 schema and backfills causal events.
        ls = self.run_cli("ls", "--json", cwd=repo)
        self.assertEqual(ls.returncode, 0, ls.stderr)
        rows = {r["run_id"]: r for r in json.loads(ls.stdout)["runs"]}
        self.assertIn("STALLED", rows["legacy-0001"]["flags"])
        self.assertTrue(rows["legacy-0001"]["stalled"])
        self.assertIn("QUEUE_EXPIRED", rows["legacy-0002"]["flags"])

        conn = connect_bus("legacy")
        cols_runs = {r[1] for r in conn.execute("PRAGMA table_info(runs)").fetchall()}
        cols_att = {r[1] for r in conn.execute("PRAGMA table_info(attempts)").fetchall()}
        self.assertIn("queue_timeout_s", cols_runs)
        self.assertIn("last_wake_info", cols_runs)
        self.assertTrue({"queued_until", "claimed_at_ns", "start_porcelain"} <= cols_att)
        self.assertTrue(
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_attempts_status_queue'"
            ).fetchone()
        )
        r1 = conn.execute("SELECT * FROM runs WHERE run_id='legacy-0001'").fetchone()
        self.assertEqual(r1["queue_timeout_s"], 3600)
        self.assertEqual((r1["waiting_planner"], r1["planner_due_at"], r1["planner_notified"]), (0, None, 0))
        a2 = conn.execute("SELECT * FROM attempts WHERE attempt_id='legacy-0002-a1'").fetchone()
        self.assertEqual(a2["queued_until"], t0 + 20 + 3600)
        kinds1 = [r["kind"] for r in conn.execute("SELECT kind FROM events WHERE run_id='legacy-0001' ORDER BY id")]
        for kind in (
            "run_dispatched",
            "planner_activity",
            "attempt_queued",
            "attempt_started",
            "attempt_finished",
            "outbox_enqueued",
            "outbox_sent",
            "stalled_alert",
        ):
            self.assertIn(kind, kinds1)
        ob_legacy = conn.execute("SELECT * FROM outbox WHERE wake_id='wake-legacy1'").fetchone()
        self.assertEqual(ob_legacy["status"], "consumed_legacy_unknown")
        self.assertEqual(ob_legacy["wake_dispatched_at"], t0 + 9)
        self.assertEqual(ob_legacy["consume_due_at"], t0 + 9 + 90)
        self.assertIsNone(ob_legacy["consumed_at"])
        self.assertEqual(ob_legacy["wake_evidence"], "legacy_sent_unmeasured")
        self.assertEqual(ob_legacy["wake_evidence_strength"], "unknown")
        events_before = conn.execute("SELECT COUNT(*) AS c FROM events").fetchone()["c"]
        conn.close()

        # Re-running the migration via another connection is idempotent.
        why1 = self._why("legacy-0001", repo)
        conn = connect_bus("legacy")
        self.assertEqual(conn.execute("SELECT COUNT(*) AS c FROM events").fetchone()["c"], events_before)
        conn.close()
        self.assertTrue(why1["derived"]["waiting_planner"])
        self.assertTrue(why1["derived"]["stalled"])
        self.assertTrue(why1["derived"]["stalled_alerted"])
        self.assertEqual(why1["derived"]["wake_id"], "wake-legacy1")
        self.assertTrue(why1["derived"]["wake_evidence_unknown"])
        self.assertEqual(why1["derived"]["wake_evidence"], "legacy_sent_unmeasured")
        self.assertEqual(why1["derived"]["wake_evidence_strength"], "unknown")
        self.assertIsNone(why1["derived"]["consumed_at"])
        self.assertTrue(any("pre-migration consumption was never measured" in r for r in why1["diagnosis"]["reasons"]))
        why_legacy_text = self.run_cli("why", "legacy-0001", cwd=repo)
        self.assertIn("pre-migration consumption was never measured", why_legacy_text.stdout)

        # The pre-upgrade queued run got a concrete deadline, so the reaper still expires and wakes it.
        stats = reap_project(proj, now=t0 + 20 + 3601)
        self.assertEqual(stats["queue_timeouts"], 1)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertIn("failure_class=queue_timeout", self.read_wakes()[0]["message"])
        why2 = self._why("legacy-0002", repo)
        self.assertEqual(why2["run"]["state"], "timeout")
        self.assertEqual(why2["active_attempt"]["failure_class"], "queue_timeout")
        self.assertIn("queue_expired", [e["kind"] for e in why2["timeline"]])

    def test_queued_timeout_pull_spawn_claim_and_reaper(self) -> None:
        repo = _init_git_repo(self.root / "qexp")
        self.assertEqual(self.run_cli("init", "--queue-timeout", "30s", cwd=repo).returncode, 0)
        init2 = json.loads(self.run_cli("init", "--queue-timeout", "45s", cwd=repo).stdout)
        self.assertEqual(init2["queue_timeout_s"], 45)
        proj = get_project("qexp")
        assert proj is not None
        prompt = self.root / "q.md"
        prompt.write_text("Queue timeout\n", encoding="utf-8")

        a = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:qa", "--queue-timeout", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        b = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:qb", "--prompt-file", str(prompt), cwd=repo).stdout)
        c = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:qc", "--queue-timeout", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        self.assertEqual(a["queue_timeout_s"], 1)
        self.assertEqual(b["queue_timeout_s"], 45)
        self.assertLessEqual(a["queued_until"], int(time.time()) + 2)
        conn = connect_bus("qexp")
        token_c = conn.execute("SELECT attempt_token FROM attempts WHERE attempt_id=?", (c["attempt_id"],)).fetchone()["attempt_token"]
        conn.close()
        time.sleep(1.2)

        ls = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        rowflags = {r["run_id"]: r["flags"] for r in ls["runs"]}
        self.assertIn("QUEUE_EXPIRED", rowflags[a["run_id"]])
        self.assertIn("QUEUE_EXPIRED", rowflags[c["run_id"]])
        self.assertNotIn("QUEUE_EXPIRED", rowflags[b["run_id"]])

        why_a = self._why(a["run_id"], repo)
        self.assertTrue(why_a["derived"]["queue_expired"])
        self.assertIn("QUEUE_EXPIRED", why_a["derived"]["flags"])
        self.assertTrue(any("queued_until" in reason for reason in why_a["diagnosis"]["reasons"]))

        # Explicit claim of an expired queued run records TIMEOUT and wakes its planner.
        late_c = self.run_cli("claim", "--run", c["run_id"], "--agent", "w1", "--json", cwd=repo)
        self.assertEqual(late_c.returncode, 1)
        self.assertEqual(json.loads(late_c.stderr)["error_code"], "queue_expired")
        why_c = self._why(c["run_id"], repo)
        self.assertEqual(why_c["run"]["state"], "timeout")
        self.assertEqual(why_c["active_attempt"]["status"], "timeout")
        self.assertEqual(why_c["active_attempt"]["failure_class"], "queue_timeout")
        self.assertFalse(why_c["active_attempt"]["retryable"])
        self.assertIn("queue_expired", [e["kind"] for e in why_c["timeline"]])
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertIn("status=TIMEOUT", self.read_wakes()[0]["message"])
        self.assertIn("failure_class=queue_timeout", self.read_wakes()[0]["message"])
        self.assertEqual(self.read_wakes()[0]["thread"], "qc")
        # The never-claimed token can never write a receipt.
        late_done = self.run_cli("done", "--token", token_c, "--status", "succeeded", cwd=repo)
        self.assertEqual(late_done.returncode, 1)
        self.assertEqual(json.loads(late_done.stderr)["error_code"], "attempt_already_closed")

        # Auto claim skips the expired head (expiring it) and claims the next valid task.
        claim = self.run_cli("claim", "--agent", "w2", "--json", cwd=repo)
        self.assertEqual(claim.returncode, 0, claim.stderr)
        self.assertEqual(json.loads(claim.stdout)["run_id"], b["run_id"])
        why_a2 = self._why(a["run_id"], repo)
        self.assertEqual(why_a2["run"]["state"], "timeout")
        self.assertEqual(why_a2["active_attempt"]["failure_class"], "queue_timeout")
        self.wait_for(lambda: len(self.read_wakes()) == 2)
        self.assertEqual(self.read_wakes()[1]["thread"], "qa")
        empty = self.run_cli("claim", "--agent", "w3", "--json", cwd=repo)
        self.assertEqual(empty.returncode, 1)
        self.assertEqual(json.loads(empty.stderr)["error_code"], "no_pull_task")

        # Reaper sweep expires queued pull + queued spawn attempts (wrapper never launched).
        d = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:qd", "--prompt-file", str(prompt), cwd=repo).stdout)
        now = int(time.time())
        conn = connect_bus("qexp")
        conn.execute("UPDATE attempts SET queued_until = ? WHERE attempt_id = ?", (now - 10, d["attempt_id"]))
        conn.close()
        self._insert_queued_spawn_run("qexp", "qexp-spawnq", now - 5, prompt, repo)
        stats = reap_project(proj, now=now)
        self.assertEqual(stats["queue_timeouts"], 2)
        self.wait_for(lambda: len(self.read_wakes()) == 4)
        by_thread = {w["thread"]: w["message"] for w in self.read_wakes()}
        self.assertEqual(self.read_wakes()[2]["thread"], "qd")
        self.assertIn("pull attempt was not claimed", by_thread["qd"])
        self.assertIn("spawn attempt did not start", by_thread["thread-qexp-spawnq"])
        for thr in ("qd", "thread-qexp-spawnq"):
            self.assertIn("failure_class=queue_timeout", by_thread[thr])
            self.assertIn("status=TIMEOUT", by_thread[thr])
        why_d = self._why(d["run_id"], repo)
        self.assertEqual(why_d["run"]["state"], "timeout")
        self.assertEqual(why_d["active_attempt"]["failure_class"], "queue_timeout")
        self.assertIn("queue_expired", [e["kind"] for e in why_d["timeline"]])
        why_s = self._why("qexp-spawnq", repo)
        self.assertEqual(why_s["run"]["state"], "timeout")
        self.assertEqual(why_s["active_attempt"]["dispatch_mode"], "spawn")
        qexp = next(e for e in why_s["timeline"] if e["kind"] == "queue_expired")
        self.assertEqual(qexp["data"]["dispatch_mode"], "spawn")
        # Idempotent: a second sweep does not expire/notify again.
        self.assertEqual(reap_project(proj, now=now + 1)["queue_timeouts"], 0)
        time.sleep(0.2)
        self.assertEqual(len(self.read_wakes()), 4)

        # A queued spawn attempt is owned by its wrapper; manual claim needs --force.
        self._insert_queued_spawn_run("qexp", "qexp-spawnq2", now + 600, prompt, repo)
        no_force = self.run_cli("claim", "--run", "qexp-spawnq2", "--agent", "w4", "--json", cwd=repo)
        self.assertEqual(no_force.returncode, 1)
        self.assertEqual(json.loads(no_force.stderr)["error_code"], "attempt_not_claimable")
        forced = self.run_cli("claim", "--run", "qexp-spawnq2", "--agent", "w4", "--force", "--json", cwd=repo)
        self.assertEqual(forced.returncode, 0, forced.stderr)
        self.assertEqual(json.loads(forced.stdout)["attempt_no"], 2)
        why_s2 = self._why("qexp-spawnq2", repo)
        self.assertEqual(why_s2["run"]["state"], "running")
        self.assertEqual([a["status"] for a in why_s2["attempts"]], ["superseded", "running"])
        self.assertIn("attempt_superseded", [e["kind"] for e in why_s2["timeline"]])

    def test_concurrent_claim_single_winner_and_force_preemption(self) -> None:
        repo = _init_git_repo(self.root / "conc")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "c.md"
        prompt.write_text("Concurrent\n", encoding="utf-8")

        d = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cc", "--prompt-file", str(prompt), cwd=repo).stdout)
        procs = [self.popen_cli("claim", "--agent", f"w{i}", "--json", cwd=repo) for i in range(6)]
        results = []
        for p in procs:
            out, err = p.communicate(timeout=20)
            results.append((p.returncode, out, err))
        winners = [(rc, out) for rc, out, _ in results if rc == 0]
        losers = [(rc, err) for rc, _, err in results if rc != 0]
        self.assertEqual(len(winners), 1)
        self.assertEqual(json.loads(winners[0][1])["run_id"], d["run_id"])
        self.assertEqual(json.loads(winners[0][1])["attempt_no"], 1)
        self.assertEqual(len(losers), 5)
        for rc, err in losers:
            self.assertEqual(rc, 1)
            self.assertEqual(json.loads(err)["error_code"], "no_pull_task")
        conn = connect_bus("conc")
        atts = conn.execute("SELECT * FROM attempts WHERE run_id=?", (d["run_id"],)).fetchall()
        self.assertEqual([a["status"] for a in atts], ["running"])
        started = conn.execute("SELECT COUNT(*) AS c FROM events WHERE run_id=? AND kind='attempt_started'", (d["run_id"],)).fetchone()["c"]
        conn.close()
        self.assertEqual(started, 1)

        # --force without a concurrent claim supersedes the running attempt.
        f = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cf", "--prompt-file", str(prompt), cwd=repo).stdout)
        f1 = json.loads(self.run_cli("claim", "--run", f["run_id"], "--agent", "w0", "--json", cwd=repo).stdout)
        no_force = self.run_cli("claim", "--run", f["run_id"], "--agent", "w1", "--json", cwd=repo)
        self.assertEqual(no_force.returncode, 1)
        self.assertEqual(json.loads(no_force.stderr)["error_code"], "attempt_still_active")

        # Deterministic concurrent --force: both commands begin before the winner writes claimed_at_ns.
        import threading
        import agentbus.cli as cli_mod
        import agentbus.commands.claim as claim_cmd

        orig_print = claim_cmd._print_json
        orig_time_ns = time.time_ns
        barrier = threading.Barrier(2)
        lock = threading.Lock()
        call_count = {"n": 0}
        base_ns = time.time_ns()

        def fake_time_ns() -> int:
            with lock:
                call_count["n"] += 1
                n = call_count["n"]
            if n <= 2:
                barrier.wait(timeout=10)
                return base_ns
            return base_ns + 10_000_000

        printed: list[tuple[dict, bool]] = []

        def fake_print(data: dict, *, err: bool = False) -> None:
            printed.append((data, err))

        rcs: list[int] = []

        def worker(agent: str) -> None:
            rcs.append(cli_mod.main(["claim", "--project", "conc", "--run", f["run_id"], "--agent", agent, "--force", "--json"]))

        try:
            time.time_ns = fake_time_ns
            claim_cmd._print_json = fake_print
            threads = [threading.Thread(target=worker, args=(f"fw{i}",)) for i in range(2)]
            for th in threads:
                th.start()
            for th in threads:
                th.join(timeout=20)
                self.assertFalse(th.is_alive())
        finally:
            time.time_ns = orig_time_ns
            claim_cmd._print_json = orig_print

        self.assertEqual(sorted(rcs), [0, 1])
        ok_payload = next(p for p, err in printed if p.get("ok") is True and not err)
        err_payload = next(p for p, err in printed if p.get("ok") is False and err)
        self.assertEqual(ok_payload["attempt_no"], 2)
        self.assertEqual(err_payload["error_code"], "concurrent_claim")
        why = self._why(f["run_id"], repo)
        self.assertEqual([a["status"] for a in why["attempts"]], ["superseded", "running"])
        self.assertEqual(why["run"]["active_attempt_id"], f"{f['run_id']}-a2")
        superseded = [e for e in why["timeline"] if e["kind"] == "attempt_superseded"]
        self.assertEqual(len(superseded), 1)
        self.assertEqual(superseded[0]["attempt_id"], f1["attempt_id"])
        self.assertEqual(why["timeline"][-1]["kind"], "attempt_started")
        self.assertEqual(why["timeline"][-1]["attempt_id"], f"{f['run_id']}-a2")

        # The superseded attempt's token can never write a late receipt.
        late = self.run_cli("done", "--token", f1["attempt_token"], "--status", "succeeded", cwd=repo)
        self.assertEqual(late.returncode, 1)
        self.assertEqual(json.loads(late.stderr)["error_code"], "attempt_already_closed")
        # Sequential --force afterwards works and supersedes a2.
        f3 = self.run_cli("claim", "--run", f["run_id"], "--agent", "w9", "--force", "--json", cwd=repo)
        self.assertEqual(f3.returncode, 0, f3.stderr)
        self.assertEqual(json.loads(f3.stdout)["attempt_no"], 3)

    def test_accept_reject_clears_waiting_and_ls_shows_verdict(self) -> None:
        repo = _init_git_repo(self.root / "ack")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("ack")
        assert proj is not None
        prompt = self.root / "ack.md"
        prompt.write_text("Ack test\n", encoding="utf-8")

        # run1: completed wake shifted past planner grace -> STALLED; accept clears it.
        r1 = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tack1", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c1 = json.loads(self.run_cli("claim", "--run", r1["run_id"], "--agent", "w1", "--json", cwd=repo).stdout)
        self.assertEqual(
            self.run_cli(
                "done", "--token", c1["attempt_token"], "--status", "succeeded", "--summary", "r1 ok", cwd=repo
            ).returncode,
            0,
        )
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertEqual(self._why(r1["run_id"], repo)["derived"]["flags"], ["WAITING_CONSUME"])
        self.consume_queued_wakes()
        why_wait = self._why(r1["run_id"], repo)
        self.assertEqual(why_wait["derived"]["flags"], ["WAITING_PLANNER"])
        self.assertEqual(why_wait["derived"]["acceptance"], "unaccepted")
        self.assertIsNone(why_wait["derived"]["acceptance_reason"])
        self.assertIsNone(why_wait["derived"]["acceptance_at"])

        conn = connect_bus("ack")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE outbox SET sent_at = sent_at - 700, consumed_at = consumed_at - 700 WHERE run_id = ?", (r1["run_id"],))
        conn.execute("UPDATE events SET ts = ts - 700 WHERE run_id = ? AND kind = 'wake_consumed'", (r1["run_id"],))
        conn.execute("COMMIT")
        conn.close()
        self.assertEqual(self._why(r1["run_id"], repo)["derived"]["flags"], ["STALLED"])

        acc = self.run_cli("accept", "--run", r1["run_id"], cwd=repo)
        self.assertEqual(acc.returncode, 0, acc.stderr)
        ao = json.loads(acc.stdout)
        self.assertTrue(ao["ok"])
        self.assertTrue(ao["accepted"])
        self.assertEqual(ao["acceptance"], "accepted")
        self.assertEqual(ao["previous_acceptance"], "unaccepted")
        why_acc = self._why(r1["run_id"], repo)
        self.assertEqual(why_acc["derived"]["flags"], [])
        self.assertFalse(why_acc["derived"]["waiting_planner"])
        self.assertFalse(why_acc["derived"]["stalled"])
        self.assertEqual(why_acc["derived"]["acceptance"], "accepted")
        self.assertIsNotNone(why_acc["derived"]["acceptance_at"])
        self.assertEqual(why_acc["timeline"][-1]["kind"], "run_accepted")
        self.assertEqual(why_acc["timeline"][-1]["data"]["reason"], None)
        # Accepted run never triggers a stalled alert, even far in the future.
        self.assertEqual(reap_project(proj, now=int(time.time()) + 100000)["stalled_alerts"], 0)

        ls_acc = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        row1 = [r for r in ls_acc["runs"] if r["run_id"] == r1["run_id"]][0]
        self.assertEqual(row1["acceptance"], "accepted")
        self.assertEqual(row1["flags"], [])
        ls_text = self.run_cli("ls", cwd=repo)
        self.assertIn("ACCEPT", ls_text.stdout)
        self.assertRegex(ls_text.stdout, r"ack\s+ack-0001\s+\S+\s+pull\s+succeeded\s+-\s+accepted")
        why_text = self.run_cli("why", r1["run_id"], cwd=repo)
        self.assertIn("acceptance: accepted", why_text.stdout)

        # run2: reject requires a non-empty reason, writes an event, clears waiting, shows in ls/why.
        r2 = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tack2", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c2 = json.loads(self.run_cli("claim", "--run", r2["run_id"], "--agent", "w2", "--json", cwd=repo).stdout)
        self.assertEqual(
            self.run_cli(
                "done", "--token", c2["attempt_token"], "--status", "succeeded", "--summary", "r2 maybe", cwd=repo
            ).returncode,
            0,
        )
        self.wait_for(lambda: len(self.read_wakes()) == 2)
        self.assertEqual(self._why(r2["run_id"], repo)["derived"]["flags"], ["WAITING_CONSUME"])
        self.consume_queued_wakes()
        self.assertEqual(self._why(r2["run_id"], repo)["derived"]["flags"], ["WAITING_PLANNER"])
        no_reason = self.run_cli("reject", "--run", r2["run_id"], cwd=repo)
        self.assertNotEqual(no_reason.returncode, 0)
        empty_reason = self.run_cli("reject", "--run", r2["run_id"], "--reason", "   ", cwd=repo)
        self.assertEqual(empty_reason.returncode, 1)
        self.assertEqual(json.loads(empty_reason.stderr)["error_code"], "reason_required")
        rej = self.run_cli("reject", "--run", r2["run_id"], "--reason", "tests missing", cwd=repo)
        self.assertEqual(rej.returncode, 0, rej.stderr)
        ro = json.loads(rej.stdout)
        self.assertTrue(ro["rejected"])
        self.assertEqual(ro["acceptance"], "rejected")
        self.assertEqual(ro["reason"], "tests missing")
        self.assertEqual(ro["previous_acceptance"], "unaccepted")
        why_rej = self._why(r2["run_id"], repo)
        self.assertEqual(why_rej["derived"]["flags"], [])
        self.assertEqual(why_rej["derived"]["acceptance"], "rejected")
        self.assertEqual(why_rej["derived"]["acceptance_reason"], "tests missing")
        ev = why_rej["timeline"][-1]
        self.assertEqual(ev["kind"], "run_rejected")
        self.assertEqual(ev["data"]["reason"], "tests missing")
        self.assertTrue(any("rejected by the planner: tests missing" in x for x in why_rej["diagnosis"]["reasons"]))
        self.assertTrue(any("--retry-of ack-0002" in x for x in why_rej["diagnosis"]["next_actions"]))
        ls_rej = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        row2 = [r for r in ls_rej["runs"] if r["run_id"] == r2["run_id"]][0]
        self.assertEqual(row2["acceptance"], "rejected")
        self.assertEqual(row2["acceptance_reason"], "tests missing")
        self.assertRegex(self.run_cli("ls", cwd=repo).stdout, r"ack\s+ack-0002\s+\S+\s+pull\s+succeeded\s+-\s+rejected")
        why_rej_text = self.run_cli("why", r2["run_id"], cwd=repo)
        self.assertIn("acceptance: rejected (reason: tests missing)", why_rej_text.stdout)

        # run3: non-terminal shows no acceptance and cannot be reviewed; cancelled cannot be reviewed.
        r3 = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tack3", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        queued_accept = self.run_cli("accept", "--run", r3["run_id"], cwd=repo)
        self.assertEqual(queued_accept.returncode, 1)
        self.assertEqual(json.loads(queued_accept.stderr)["error_code"], "run_not_terminal")
        ls_pre = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        row3 = [r for r in ls_pre["runs"] if r["run_id"] == r3["run_id"]][0]
        self.assertIsNone(row3["acceptance"])
        self.assertEqual(self.run_cli("cancel", "--run", r3["run_id"], cwd=repo).returncode, 0)
        cancelled_accept = self.run_cli("accept", "--run", r3["run_id"], cwd=repo)
        self.assertEqual(cancelled_accept.returncode, 1)
        self.assertEqual(json.loads(cancelled_accept.stderr)["error_code"], "run_cancelled")
        missing = self.run_cli("reject", "--run", "ack-9999", "--reason", "x", cwd=repo)
        self.assertEqual(missing.returncode, 1)
        self.assertEqual(json.loads(missing.stderr)["error_code"], "run_not_found")

    def test_wake_consumption_clocks_unconsumed_and_evidence(self) -> None:
        repo = _init_git_repo(self.root / "wakeclock")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("wakeclock")
        assert proj is not None
        prompt = self.root / "wc.md"
        prompt.write_text("Wake clock test\n", encoding="utf-8")
        self.codex_mode_file.write_text("ok", encoding="utf-8")

        d = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tclk", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        done = self.run_cli("done", "--token", c["attempt_token"], "--status", "succeeded", "--summary", "clock case", cwd=repo)
        self.assertEqual(done.returncode, 0, done.stderr)
        flushed = json.loads(done.stdout)["outbox_flushed"]
        self.assertEqual((flushed["dispatched"], flushed["consumed"], flushed["unconsumed"]), (1, 0, 0))
        self.wait_for(lambda: len(self.read_wakes()) == 1)

        why1 = self._why(d["run_id"], repo)
        ob1 = why1["outbox"][0]
        self.assertEqual(ob1["status"], "dispatched")
        self.assertEqual(why1["derived"]["flags"], ["WAITING_CONSUME"])
        self.assertTrue(why1["derived"]["waiting_consume"])
        self.assertFalse(why1["derived"]["waiting_planner"])
        self.assertFalse(why1["derived"]["wake_unconsumed"])
        dispatched_at = ob1["wake_dispatched_at"]
        self.assertIsInstance(dispatched_at, int)
        self.assertEqual(ob1["consume_due_at"], dispatched_at + 90)
        self.assertIsNone(ob1["consumed_at"])
        self.assertIsNone(why1["derived"]["planner_due_at"])
        kinds1 = [e["kind"] for e in why1["timeline"]]
        self.assertIn("wake_dispatched", kinds1)
        self.assertNotIn("wake_consumed", kinds1)
        self.assertNotIn("outbox_sent", kinds1)
        dispatch_ev = [e for e in why1["timeline"] if e["kind"] == "wake_dispatched"][-1]
        self.assertEqual(dispatch_ev["data"]["thread_id"], "tclk")
        qdb = self.codex_home / "queue_1.sqlite"
        con = sqlite3.connect(str(qdb))
        self.assertEqual(con.execute("SELECT COUNT(*) FROM queued_items WHERE thread_id='tclk'").fetchone()[0], 1)
        con.close()

        # Before consume_due_at: no unconsumed transition yet.
        before = reap_project(proj, now=dispatched_at + 89)
        self.assertEqual(before["wake_unconsumed"], 0)
        self.assertEqual(self._why(d["run_id"], repo)["derived"]["flags"], ["WAITING_CONSUME"])

        # At consume_due_at with no evidence: WAKE_UNCONSUMED + notification + retryable outbox.
        due_ts = dispatched_at + 90
        rs = reap_project(proj, now=due_ts)
        self.assertEqual(rs["wake_unconsumed"], 1)
        why2 = self._why(d["run_id"], repo)
        ob2 = why2["outbox"][0]
        self.assertEqual(ob2["status"], "unconsumed")
        self.assertEqual(why2["derived"]["flags"], ["WAKE_UNCONSUMED"])
        self.assertTrue(why2["derived"]["wake_unconsumed"])
        self.assertFalse(why2["derived"]["waiting_planner"])
        self.assertIsNone(why2["derived"]["planner_due_at"])
        self.assertIsNone(ob2["consumed_at"])
        self.assertEqual(ob2["next_retry_at"], due_ts + 300)
        kinds2 = [e["kind"] for e in why2["timeline"]]
        self.assertEqual(kinds2.count("wake_unconsumed"), 1)
        unev = [e for e in why2["timeline"] if e["kind"] == "wake_unconsumed"][-1]
        self.assertEqual(unev["data"]["thread_id"], "tclk")
        self.assertEqual(unev["data"]["evidence"], "queue_row_present")
        self.assertTrue(any("WAKE_UNCONSUMED" in r and "tclk" in r for r in why2["diagnosis"]["reasons"]))
        self.assertTrue(any("open codex thread tclk" in a for a in why2["diagnosis"]["next_actions"]))
        why2_text = self.run_cli("why", d["run_id"], cwd=repo)
        self.assertIn("WAKE_UNCONSUMED", why2_text.stdout)
        self.assertIn("wake_clocks:", why2_text.stdout)
        ls2 = {r["run_id"]: r for r in json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"]}
        self.assertIn("WAKE_UNCONSUMED", ls2[d["run_id"]]["flags"])
        self.assertTrue(ls2[d["run_id"]]["wake_unconsumed"])
        # Repeated reaper before retry_at does not duplicate event/notification state.
        rs_again = reap_project(proj, now=due_ts + 30)
        self.assertEqual((rs_again["wake_unconsumed"], rs_again["wake_dispatched"]), (0, 0))
        self.assertEqual([e["kind"] for e in self._why(d["run_id"], repo)["timeline"]].count("wake_unconsumed"), 1)

        # Outbox stays re-deliverable: retry at next_retry_at dispatches again (attempts=2, new clock).
        retry_at = due_ts + 300
        rs_retry = reap_project(proj, now=retry_at)
        self.assertEqual(rs_retry["wake_dispatched"], 1)
        why_retry = self._why(d["run_id"], repo)
        ob_retry = why_retry["outbox"][0]
        self.assertEqual(ob_retry["status"], "dispatched")
        self.assertEqual(ob_retry["attempts"], 2)
        self.assertEqual(ob_retry["wake_dispatched_at"], retry_at)
        self.assertEqual(ob_retry["consume_due_at"], retry_at + 90)
        self.assertEqual(why_retry["derived"]["flags"], ["WAITING_CONSUME"])
        con = sqlite3.connect(str(qdb))
        self.assertEqual(con.execute("SELECT COUNT(*) FROM queued_items WHERE thread_id='tclk'").fetchone()[0], 2)
        con.close()

        # Weak evidence: queued row disappears but rollout did NOT advance -> consumed_weak only.
        self.consume_queued_wakes(advance_rollout=False)
        why_weak = self._why(d["run_id"], repo)
        ob_w = why_weak["outbox"][0]
        self.assertEqual(ob_w["status"], "consumed_weak")
        self.assertEqual(ob_w["wake_evidence"], "queue_row_gone")
        self.assertEqual(ob_w["wake_evidence_strength"], "weak")
        self.assertIsNone(ob_w["consumed_at"])
        self.assertEqual(why_weak["derived"]["flags"], ["WAKE_CONSUMED_WEAK"])
        self.assertTrue(why_weak["derived"]["consumed_weak"])
        self.assertEqual(why_weak["derived"]["wake_evidence_strength"], "weak")
        self.assertFalse(why_weak["derived"]["waiting_planner"])
        self.assertIsNone(why_weak["derived"]["planner_due_at"])
        weak_ev = [e for e in why_weak["timeline"] if e["kind"] == "wake_consumed_weak"][-1]
        self.assertEqual((weak_ev["data"]["evidence"], weak_ev["data"]["strength"]), ("queue_row_gone", "weak"))
        self.assertTrue(any("consumed_weak" in r for r in why_weak["diagnosis"]["reasons"]))
        # Weak rows are not retried by the outbox drain.
        reap_project(proj, now=retry_at + 400)
        self.assertEqual(len(self.read_wakes()), 2)

        # Strong evidence (primary): rollout mtime/size advances -> consumed (upgraded); clock starts at consumed_at.
        self.advance_rollout_for("tclk")
        why_consumed = self._why(d["run_id"], repo)
        ob_c = why_consumed["outbox"][0]
        consumed_at = ob_c["consumed_at"]
        self.assertEqual(ob_c["status"], "consumed")
        self.assertEqual(ob_c["wake_evidence"], "rollout_advanced")
        self.assertEqual(ob_c["wake_evidence_strength"], "strong")
        self.assertIsInstance(consumed_at, int)
        self.assertEqual(why_consumed["derived"]["flags"], ["WAITING_PLANNER"])
        self.assertEqual(why_consumed["derived"]["planner_due_at"], consumed_at + 600)
        kinds_c = [e["kind"] for e in why_consumed["timeline"]]
        self.assertEqual(kinds_c.count("wake_consumed"), 1)
        self.assertEqual(kinds_c.count("wake_consumed_weak"), 1)
        cev = [e for e in why_consumed["timeline"] if e["kind"] == "wake_consumed"][-1]
        self.assertEqual(cev["data"]["evidence"], "rollout_advanced")
        self.assertEqual(cev["data"]["strength"], "strong")
        self.assertEqual(cev["data"]["previous_status"], "consumed_weak")
        self.assertEqual(cev["data"]["thread_id"], "tclk")

        # STALLED only counts from consumed_at (not from dispatch time).
        conn = connect_bus("wakeclock")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE outbox SET sent_at = sent_at - 700, consumed_at = consumed_at - 700 WHERE run_id = ?", (d["run_id"],))
        conn.execute("UPDATE events SET ts = ts - 700 WHERE run_id = ? AND kind = 'wake_consumed'", (d["run_id"],))
        conn.execute("COMMIT")
        conn.close()
        why_stall_pre = self._why(d["run_id"], repo)
        self.assertEqual(why_stall_pre["derived"]["flags"], ["STALLED"])
        self.assertEqual(why_stall_pre["derived"]["planner_due_at"], consumed_at - 700 + 600)
        rs_stall = reap_project(proj)
        self.assertEqual(rs_stall["stalled_alerts"], 1)
        why_stall = self._why(d["run_id"], repo)
        self.assertEqual(why_stall["derived"]["flags"], ["STALLED"])
        self.assertTrue(why_stall["derived"]["stalled_alerted"])
        self.assertFalse(any("RESUME_" in f for f in why_stall["derived"]["flags"]))

        # Evidence 2: rollout mtime/size advances (no queued row involved).
        self.codex_mode_file.write_text("no_queue_row", encoding="utf-8")
        roll_dir = self.codex_home / "sessions" / "2026" / "12" / "21"
        roll_dir.mkdir(parents=True, exist_ok=True)
        tclip = "tclip"
        rollout = roll_dir / f"rollout-2026-12-21T00-00-00-{tclip}.jsonl"
        rollout.write_text('{"type":"seed"}\n', encoding="utf-8")
        d2 = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", f"codex:{tclip}", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c2 = json.loads(self.run_cli("claim", "--run", d2["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        self.assertEqual(
            self.run_cli(
                "done", "--token", c2["attempt_token"], "--status", "succeeded", "--summary", "rollout case", cwd=repo
            ).returncode,
            0,
        )
        why_r1 = self._why(d2["run_id"], repo)
        self.assertEqual(why_r1["derived"]["flags"], ["WAITING_CONSUME"])
        with rollout.open("a", encoding="utf-8") as fh:
            fh.write('{"type":"user_message","text":"wake consumed"}\n')
        why_r2 = self._why(d2["run_id"], repo)
        self.assertEqual(why_r2["outbox"][0]["status"], "consumed")
        self.assertEqual(why_r2["derived"]["flags"], ["WAITING_PLANNER"])
        rev = [e for e in why_r2["timeline"] if e["kind"] == "wake_consumed"][-1]
        self.assertEqual(rev["data"]["evidence"], "rollout_advanced")
        self.assertEqual(rev["data"]["strength"], "strong")
        self.assertEqual(rev["data"]["thread_id"], tclip)

    def test_spawn_timeout_auto_retries_on_dirty_repo_when_snapshot_unchanged(self) -> None:
        repo = _init_git_repo(self.root / "dirtyretry")
        (repo / "pre_existing_dirty.txt").write_text("user work in progress\n", encoding="utf-8")
        self.assertEqual(self.run_cli("init", "--max-retries", "1", cwd=repo).returncode, 0)
        proj = get_project("dirtyretry")
        assert proj is not None
        prompt = self.root / "dr.md"
        prompt.write_text("Dirty retry\n", encoding="utf-8")
        self.dsh_mode_file.write_text("sleep_clean", encoding="utf-8")
        d = json.loads(
            self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:tdirty",
                "--lease", "1s", "--prompt-file", str(prompt), cwd=repo,
            ).stdout
        )
        conn = connect_bus("dirtyretry")
        self.wait_for(
            lambda: (conn.execute("SELECT status FROM attempts WHERE attempt_id=?", (d["attempt_id"],)).fetchone() or {})["status"]
            == "running"
        )
        row = conn.execute("SELECT * FROM attempts WHERE attempt_id=?", (d["attempt_id"],)).fetchone()
        self.assertGreaterEqual(row["start_dirty_count"], 1)
        self.assertIn("pre_existing_dirty.txt", row["start_porcelain"] or "")
        conn.close()
        rs = reap_project(proj, now=int(time.time()) + 10)
        self.assertEqual(rs["auto_retries"], 1)
        self.assertEqual(rs["timeouts"], 1)
        why = self._why(d["run_id"], repo)
        self.assertEqual(why["attempts"][0]["status"], "timeout")
        self.assertEqual(why["attempts"][0]["failure_class"], "spawn_timeout")
        self.assertTrue(why["attempts"][0]["retryable"])
        self.assertIn("unchanged workspace snapshot", why["attempts"][0]["summary"] or "")
        self.assertEqual(why["attempts"][1]["attempt_no"], 2)
        # Cancel retry so the test leaves no sleeping fake worker behind.
        self.assertEqual(self.run_cli("cancel", "--run", d["run_id"], cwd=repo).returncode, 0)
        time.sleep(0.3)

    def test_cancel_three_semantics_and_reopen(self) -> None:
        repo = _init_git_repo(self.root / "cancelp")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("cancelp")
        assert proj is not None
        prompt = self.root / "x.md"
        prompt.write_text("Cancel\n", encoding="utf-8")

        # 1) Queued: immediate cancel, never claimable, no planner wake.
        r1 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cx1", "--prompt-file", str(prompt), cwd=repo).stdout)
        conn = connect_bus("cancelp")
        tok1_a1 = conn.execute("SELECT attempt_token FROM attempts WHERE attempt_id=?", (r1["attempt_id"],)).fetchone()["attempt_token"]
        conn.close()
        c1 = self.run_cli("cancel", "--run", r1["run_id"], "--reason", "no longer needed", cwd=repo)
        self.assertEqual(c1.returncode, 0, c1.stderr)
        o1 = json.loads(c1.stdout)
        self.assertEqual(o1["outcome"], "cancelled_queued")
        self.assertFalse(o1["already_cancelled"])
        self.assertEqual(o1["killed_pids"], [])
        why1 = self._why(r1["run_id"], repo)
        self.assertEqual(why1["run"]["state"], "cancelled")
        self.assertEqual(why1["active_attempt"]["status"], "cancelled")
        self.assertEqual(why1["outbox"], [])
        self.assertTrue(any("run was cancelled" in reason for reason in why1["diagnosis"]["reasons"]))
        cancelled_ev = [e for e in why1["timeline"] if e["kind"] == "run_cancelled"]
        self.assertEqual(len(cancelled_ev), 1)
        self.assertEqual(cancelled_ev[0]["data"]["outcome"], "cancelled_queued")
        self.assertEqual(cancelled_ev[0]["data"]["reason"], "no longer needed")
        claim_any = self.run_cli("claim", "--json", cwd=repo)
        self.assertEqual(claim_any.returncode, 1)
        self.assertEqual(json.loads(claim_any.stderr)["error_code"], "no_pull_task")
        claim_r1 = self.run_cli("claim", "--run", r1["run_id"], "--json", cwd=repo)
        self.assertEqual(claim_r1.returncode, 1)
        self.assertEqual(json.loads(claim_r1.stderr)["error_code"], "run_cancelled")
        c1_again = json.loads(self.run_cli("cancel", "--run", r1["run_id"], cwd=repo).stdout)
        self.assertEqual(c1_again["outcome"], "already_cancelled")
        self.assertTrue(c1_again["already_cancelled"])
        # Old queued token rejected.
        d1 = self.run_cli("done", "--token", tok1_a1, "--status", "succeeded", cwd=repo)
        self.assertEqual(d1.returncode, 1)
        self.assertEqual(json.loads(d1.stderr)["error_code"], "attempt_already_closed")

        # 2a) Running pull: invalidate token, cancel, late done rejected, no wake.
        r2 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cx2", "--prompt-file", str(prompt), cwd=repo).stdout)
        c2 = json.loads(self.run_cli("claim", "--run", r2["run_id"], "--agent", "wpull", "--json", cwd=repo).stdout)
        c1 = self.run_cli("cancel", "--run", r2["run_id"], cwd=repo)
        self.assertEqual(c1.returncode, 0, c1.stderr)
        self.assertEqual(json.loads(c1.stdout)["outcome"], "cancelled_active")
        late2 = self.run_cli("done", "--token", c2["attempt_token"], "--status", "succeeded", "--summary", "too late", cwd=repo)
        self.assertEqual(late2.returncode, 1)
        self.assertEqual(json.loads(late2.stderr)["error_code"], "attempt_already_closed")
        why2 = self._why(r2["run_id"], repo)
        self.assertEqual(why2["run"]["state"], "cancelled")
        self.assertEqual(why2["active_attempt"]["status"], "cancelled")
        self.assertEqual(why2["outbox"], [])
        self.assertEqual(reap_project(proj)["timeouts"], 0)
        time.sleep(0.2)
        self.assertEqual(self.read_wakes(), [])

        # 2b) Running spawn: local process group is actually killed and wrapper cannot overwrite state.
        self.dsh_mode_file.write_text("sleep_clean", encoding="utf-8")
        r3 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:cx3", "--prompt-file", str(prompt), cwd=repo).stdout)
        conn = connect_bus("cancelp")
        self.wait_for(
            lambda: (conn.execute("SELECT status, worker_pid FROM attempts WHERE attempt_id=?", (r3["attempt_id"],)).fetchone() or {})["status"] == "running"
            and conn.execute("SELECT worker_pid FROM attempts WHERE attempt_id=?", (r3["attempt_id"],)).fetchone()["worker_pid"] is not None
            and is_pid_alive(conn.execute("SELECT worker_pid FROM attempts WHERE attempt_id=?", (r3["attempt_id"],)).fetchone()["worker_pid"])
        )
        spawn_pid = int(conn.execute("SELECT worker_pid FROM attempts WHERE attempt_id=?", (r3["attempt_id"],)).fetchone()["worker_pid"])
        conn.close()
        c3 = self.run_cli("cancel", "--run", r3["run_id"], cwd=repo)
        self.assertEqual(c3.returncode, 0, c3.stderr)
        o3 = json.loads(c3.stdout)
        self.assertEqual(o3["outcome"], "cancelled_active")
        self.assertIn(spawn_pid, o3["killed_pids"])
        self.wait_for(lambda: not is_pid_alive(spawn_pid))
        time.sleep(0.6)
        why3 = self._why(r3["run_id"], repo)
        self.assertEqual(why3["run"]["state"], "cancelled")
        self.assertEqual(why3["active_attempt"]["status"], "cancelled")
        self.assertEqual(why3["active_attempt"]["wake_enqueued"], 1)
        self.assertEqual(why3["outbox"], [])
        self.assertEqual(reap_project(proj)["timeouts"], 0)
        time.sleep(0.2)
        self.assertEqual(self.read_wakes(), [])

        # 2c) Verifying: verify process is killed, token invalid, late done rejected.
        r4 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cx4", "--verify", "sleep 20", "--prompt-file", str(prompt), cwd=repo).stdout)
        c4 = json.loads(self.run_cli("claim", "--run", r4["run_id"], "--agent", "wv", "--json", cwd=repo).stdout)
        done4 = self.run_cli("done", "--token", c4["attempt_token"], "--status", "succeeded", "--summary", "claim done", cwd=repo)
        self.assertEqual(done4.returncode, 0, done4.stderr)
        self.assertEqual(json.loads(done4.stdout)["status"], "verifying")
        dummy = subprocess.Popen(["sleep", "30"], start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            conn = connect_bus("cancelp")
            conn.execute("UPDATE attempts SET verify_pid = ?, verify_started = 1 WHERE attempt_id = ?", (dummy.pid, c4["attempt_id"]))
            conn.close()
            c4c = self.run_cli("cancel", "--run", r4["run_id"], cwd=repo)
            self.assertEqual(c4c.returncode, 0, c4c.stderr)
            o4 = json.loads(c4c.stdout)
            self.assertEqual(o4["outcome"], "cancelled_active")
            self.assertIn(dummy.pid, o4["killed_pids"])
            # Reap the child: killpg terminates sleep, and poll() clears the zombie state.
            self.wait_for(lambda: dummy.poll() is not None)
            self.assertLess(dummy.returncode, 0)
            late4 = self.run_cli("done", "--token", c4["attempt_token"], "--status", "failed", cwd=repo)
            self.assertEqual(late4.returncode, 1)
            self.assertEqual(json.loads(late4.stderr)["error_code"], "attempt_already_closed")
        finally:
            if dummy.poll() is None:
                dummy.kill()
                dummy.wait(timeout=5)
        rs4 = reap_project(proj)
        self.assertEqual((rs4["verify_started"], rs4["verify_failed"]), (0, 0))
        why4 = self._why(r4["run_id"], repo)
        self.assertEqual(why4["active_attempt"]["status"], "cancelled")
        self.assertEqual(why4["outbox"], [])

        # 3) Terminal runs: only cancelled is idempotent; succeeded/failed refuse rewrite.
        r5 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:cx5", "--prompt-file", str(prompt), cwd=repo).stdout)
        c5 = json.loads(self.run_cli("claim", "--run", r5["run_id"], "--agent", "w5", "--json", cwd=repo).stdout)
        done5 = self.run_cli("done", "--token", c5["attempt_token"], "--status", "succeeded", "--summary", "finished", cwd=repo)
        self.assertEqual(done5.returncode, 0)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        why5_before = self._why(r5["run_id"], repo)
        c5c = self.run_cli("cancel", "--run", r5["run_id"], cwd=repo)
        self.assertEqual(c5c.returncode, 1)
        self.assertEqual(json.loads(c5c.stderr)["error_code"], "run_not_cancellable")
        why5_after = self._why(r5["run_id"], repo)
        self.assertEqual(why5_after["run"]["state"], "succeeded")
        self.assertEqual(why5_after["active_attempt"]["status"], "succeeded")
        self.assertEqual(
            [e["kind"] for e in why5_after["timeline"]],
            [e["kind"] for e in why5_before["timeline"]],
        )

        # Cancelled runs can only be reopened explicitly with --force.
        reopen = self.run_cli("claim", "--run", r1["run_id"], "--agent", "wr", "--json", "--force", cwd=repo)
        self.assertEqual(reopen.returncode, 0, reopen.stderr)
        ro = json.loads(reopen.stdout)
        self.assertEqual(ro["attempt_no"], 2)
        self.assertNotEqual(ro["attempt_token"], tok1_a1)
        why1b = self._why(r1["run_id"], repo)
        self.assertEqual(why1b["run"]["state"], "running")
        self.assertEqual([a["status"] for a in why1b["attempts"]], ["cancelled", "running"])
        kinds = [e["kind"] for e in why1b["timeline"]]
        self.assertIn("run_reopened", kinds)
        started_ev = [e for e in why1b["timeline"] if e["kind"] == "attempt_started"]
        self.assertEqual(started_ev[-1]["data"]["via"], "claim_force_reopen")
        # Late done from the reopened attempt is rejected once it is cancelled again.
        cancel_ro = json.loads(self.run_cli("cancel", "--run", r1["run_id"], cwd=repo).stdout)
        self.assertEqual(cancel_ro["outcome"], "cancelled_active")
        late_ro = self.run_cli("done", "--token", ro["attempt_token"], "--status", "succeeded", cwd=repo)
        self.assertEqual(late_ro.returncode, 1)
        self.assertEqual(json.loads(late_ro.stderr)["error_code"], "attempt_already_closed")
        kinds_final = [e["kind"] for e in self._why(r1["run_id"], repo)["timeline"]]
        self.assertEqual(kinds_final.count("run_cancelled"), 2)

    def test_events_why_derived_flags_outbox_and_verify_timeline(self) -> None:
        repo = _init_git_repo(self.root / "whyproj")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("whyproj")
        assert proj is not None
        prompt = self.root / "w.md"
        prompt.write_text("Why\n", encoding="utf-8")

        # Happy path timeline is complete and ordered.
        r1 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tw", "--prompt-file", str(prompt), cwd=repo).stdout)
        c1 = json.loads(self.run_cli("claim", "--run", r1["run_id"], "--agent", "w1", "--session", "s1", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c1["attempt_token"], "--status", "succeeded", "--summary", "first pass", cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        why_pre = self._why(r1["run_id"], repo)
        self.assertEqual(why_pre["derived"]["flags"], ["WAITING_CONSUME"])
        self.assertEqual([e["kind"] for e in why_pre["timeline"]][-1], "wake_dispatched")
        self.consume_queued_wakes()
        why1 = self._why(r1["run_id"], repo)
        self.assertEqual(
            [e["kind"] for e in why1["timeline"]],
            [
                "run_dispatched",
                "attempt_queued",
                "planner_activity",
                "attempt_started",
                "attempt_finished",
                "outbox_enqueued",
                "wake_dispatched",
                "wake_consumed",
            ],
        )
        self.assertEqual(why1["timeline"][0]["data"]["dispatch_mode"], "pull")
        self.assertEqual(why1["timeline"][3]["data"]["via"], "claim")
        self.assertEqual(why1["timeline"][3]["actor"], "w1:s1")
        self.assertEqual(why1["timeline"][6]["data"]["wake_id"], why1["outbox"][0]["wake_id"])
        self.assertEqual(why1["timeline"][7]["data"]["wake_id"], why1["outbox"][0]["wake_id"])
        self.assertEqual(why1["timeline"][7]["data"]["evidence"], "rollout_advanced")
        self.assertEqual(why1["timeline"][7]["data"]["strength"], "strong")
        self.assertEqual(why1["derived"]["flags"], ["WAITING_PLANNER"])
        self.assertTrue(why1["derived"]["waiting_planner"])
        self.assertFalse(why1["derived"]["stalled"])
        self.assertFalse(why1["derived"]["stalled_alerted"])
        self.assertEqual(why1["derived"]["wake_id"], why1["outbox"][0]["wake_id"])
        diag1 = why1["diagnosis"]
        self.assertTrue(any("waiting for planner codex:tw" in x for x in diag1["reasons"]))
        joined = "\n".join(diag1["next_actions"])
        self.assertIn("--retry-of", joined)
        self.assertIn("claim --project whyproj --run whyproj-0001", joined)
        self.assertIn("agentbus cancel --project whyproj --run whyproj-0001", joined)

        ls1 = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        row1 = [r for r in ls1["runs"] if r["run_id"] == r1["run_id"]][0]
        self.assertEqual(row1["flags"], ["WAITING_PLANNER"])
        self.assertTrue(row1["waiting_planner"])
        self.assertFalse(row1["stalled"])

        text = self.run_cli("why", r1["run_id"], cwd=repo)
        self.assertEqual(text.returncode, 0, text.stderr)
        for needle in ("TIMELINE (8 events)", "OUTBOX", "DIAGNOSIS", "NEXT", "flags: WAITING_PLANNER", "run_dispatched", "wake_consumed", "wake_clocks:"):
            self.assertIn(needle, text.stdout)

        # Move the consumption into the past -> STALLED derives from clocks, reaper alerts once.
        conn = connect_bus("whyproj")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE outbox SET sent_at = sent_at - 700, consumed_at = consumed_at - 700 WHERE run_id = ?", (r1["run_id"],))
        conn.execute("UPDATE events SET ts = ts - 700 WHERE run_id = ? AND kind = 'wake_consumed'", (r1["run_id"],))
        conn.execute("COMMIT")
        conn.close()
        why1s = self._why(r1["run_id"], repo)
        self.assertEqual(why1s["derived"]["flags"], ["STALLED"])
        self.assertTrue(why1s["derived"]["stalled"])
        self.assertFalse(why1s["derived"]["stalled_alerted"])
        self.assertTrue(any("planner_grace_s=600 elapsed" in x and "not yet recorded" in x for x in why1s["diagnosis"]["reasons"]))
        rs = reap_project(proj)
        self.assertEqual(rs["stalled_alerts"], 1)
        self.assertEqual(reap_project(proj)["stalled_alerts"], 0)
        why1a = self._why(r1["run_id"], repo)
        self.assertTrue(why1a["derived"]["stalled_alerted"])
        self.assertEqual(why1a["derived"]["flags"], ["STALLED"])
        self.assertTrue(any("STALLED alert recorded" in x for x in why1a["diagnosis"]["reasons"]))
        self.assertIn("stalled_alert", [e["kind"] for e in why1a["timeline"]])
        ls1a = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        self.assertIn("STALLED", [r for r in ls1a["runs"] if r["run_id"] == r1["run_id"]][0]["flags"])

        # A new dispatch by the same caller clears WAITING_PLANNER/STALLED via planner_activity.
        r2 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tw", "--prompt-file", str(prompt), cwd=repo).stdout)
        why1c = self._why(r1["run_id"], repo)
        self.assertFalse(why1c["derived"]["waiting_planner"])
        self.assertFalse(why1c["derived"]["stalled"])
        self.assertEqual(why1c["derived"]["flags"], [])
        cleared = [e for e in why1c["timeline"] if e["kind"] == "planner_wait_cleared"]
        self.assertEqual(len(cleared), 1)
        self.assertEqual(cleared[0]["data"]["by_run_id"], r2["run_id"])
        why2 = self._why(r2["run_id"], repo)
        self.assertEqual(why2["run"]["state"], "queued")
        self.assertEqual(why2["derived"]["flags"], [])

        # OUTBOX_PENDING -> DEAD_OUTBOX, with why explaining the delivery failure.
        self.codex_mode_file.write_text("fail", encoding="utf-8")
        r3 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tw3", "--prompt-file", str(prompt), cwd=repo).stdout)
        c3 = json.loads(self.run_cli("claim", "--run", r3["run_id"], "--agent", "w3", "--json", cwd=repo).stdout)
        done3 = self.run_cli("done", "--token", c3["attempt_token"], "--status", "failed", "--summary", "oops", cwd=repo)
        self.assertEqual(done3.returncode, 0)
        why3p = self._why(r3["run_id"], repo)
        self.assertEqual(why3p["derived"]["flags"], ["OUTBOX_PENDING"])
        self.assertEqual(why3p["derived"]["pending_outbox"], 1)
        self.assertEqual(why3p["outbox"][0]["status"], "pending")
        self.assertEqual(why3p["outbox"][0]["attempts"], 1)
        self.assertTrue(any("is pending" in x and "simulated queue error" in x for x in why3p["diagnosis"]["reasons"]))
        base_t = int(time.time()) + 20
        dead_total = 0
        for i in range(4):
            dead_total += reap_project(proj, now=base_t + i * 600)["outbox_dead"]
        self.assertEqual(dead_total, 1)
        why3d = self._why(r3["run_id"], repo)
        self.assertEqual(why3d["derived"]["flags"], ["DEAD_OUTBOX"])
        self.assertEqual(why3d["derived"]["dead_outbox"], 1)
        self.assertEqual(why3d["outbox"][0]["status"], "dead")
        self.assertTrue(any("DEAD after 5/5" in x for x in why3d["diagnosis"]["reasons"]))
        kinds3 = [e["kind"] for e in why3d["timeline"]]
        for kind in ("attempt_finished", "outbox_enqueued", "outbox_retry", "outbox_dead"):
            self.assertIn(kind, kinds3)
        self.assertNotIn("outbox_sent", kinds3)

        # Verify lifecycle events are recorded without losing the wake reasoning.
        self.codex_mode_file.write_text("ok", encoding="utf-8")
        r4 = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tw4", "--verify", "true", "--prompt-file", str(prompt), cwd=repo).stdout)
        c4 = json.loads(self.run_cli("claim", "--run", r4["run_id"], "--agent", "w4", "--json", cwd=repo).stdout)
        done4 = self.run_cli("done", "--token", c4["attempt_token"], "--status", "succeeded", "--summary", "coded", cwd=repo)
        self.assertEqual(json.loads(done4.stdout)["status"], "verifying")
        why4a = self._why(r4["run_id"], repo)
        self.assertIn("verification_requested", [e["kind"] for e in why4a["timeline"]])
        self.assertEqual(why4a["active_attempt"]["status"], "verifying")
        self.assertTrue(any("async verify is in progress" in x for x in why4a["diagnosis"]["reasons"]))
        rs4v = reap_project(proj)
        self.assertEqual(rs4v["verify_started"], 1)
        self.wait_for(lambda: any(w["thread"] == "tw4" for w in self.read_wakes()))
        self.consume_queued_wakes()
        why4b = self._why(r4["run_id"], repo)
        kinds4 = [e["kind"] for e in why4b["timeline"]]
        for kind in (
            "verification_requested",
            "verification_dispatched",
            "verification_command_started",
            "verification_finished",
            "attempt_finished",
            "outbox_enqueued",
            "wake_dispatched",
            "wake_consumed",
        ):
            self.assertIn(kind, kinds4)
        self.assertEqual(why4b["run"]["state"], "succeeded")
        self.assertEqual(why4b["active_attempt"]["failure_class"], None)
        self.assertIn("WAITING_PLANNER", why4b["derived"]["flags"])

        # Unknown runs and unknown cancel/why project scoping fail closed.
        missing = self.run_cli("why", "whyproj-9999", "--json", cwd=repo)
        self.assertEqual(missing.returncode, 1)
        self.assertEqual(json.loads(missing.stderr)["error_code"], "run_not_found")

    def test_reaper_recovers_stuck_timing_out_attempt(self) -> None:
        repo = _init_git_repo(self.root / "tmo")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("tmo")
        assert proj is not None
        prompt = self.root / "t.md"
        prompt.write_text("Timing out\n", encoding="utf-8")
        d = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tmo", "--prompt-file", str(prompt), cwd=repo).stdout)
        c = json.loads(self.run_cli("claim", "--agent", "w", "--json", cwd=repo).stdout)

        # Simulate a reaper crash right after it CAS-marked the attempt `timing_out`.
        conn = connect_bus("tmo")
        conn.execute("UPDATE attempts SET status = 'timing_out' WHERE attempt_id = ?", (c["attempt_id"],))
        conn.close()
        # timing_out is owned by the reaper: done cannot overwrite it.
        late = self.run_cli("done", "--token", c["attempt_token"], "--status", "succeeded", cwd=repo)
        self.assertEqual(late.returncode, 1)
        self.assertEqual(json.loads(late.stderr)["error_code"], "attempt_already_closed")

        stats = reap_project(proj)
        self.assertEqual(stats["timeouts"], 1)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertIn("status=TIMEOUT", self.read_wakes()[0]["message"])
        self.assertIn("failure_class=pull_timeout", self.read_wakes()[0]["message"])
        why = self._why(d["run_id"], repo)
        self.assertEqual(why["run"]["state"], "timeout")
        self.assertEqual(why["active_attempt"]["status"], "timeout")
        # Next sweep is a no-op: nothing remains stuck and no duplicate wake is sent.
        self.assertEqual(reap_project(proj)["timeouts"], 0)
        time.sleep(0.2)
        self.assertEqual(len(self.read_wakes()), 1)

    def test_outbox_crash_injection_recovery_and_delivery_dedupe(self) -> None:
        repo = _init_git_repo(self.root / "crashp")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("crashp")
        assert proj is not None
        prompt = self.root / "cr.md"
        prompt.write_text("Crash\n", encoding="utf-8")

        d = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:tc", "--prompt-file", str(prompt), cwd=repo).stdout)
        c = json.loads(self.run_cli("claim", "--agent", "w", "--json", cwd=repo).stdout)
        dedupe_key = f"dedupe_key={d['run_id']}/{c['attempt_id']}"
        self.codex_mode_file.write_text("kill_after_log", encoding="utf-8")
        crashed = self.run_cli("done", "--token", c["attempt_token"], "--status", "succeeded", "--summary", "crash me", cwd=repo)
        self.assertEqual(crashed.returncode, -9)
        # Delivery happened, but the sender died before marking the outbox row sent.
        self.assertEqual(len(self.read_wakes()), 1)
        conn = connect_bus("crashp")
        ob = conn.execute("SELECT * FROM outbox WHERE run_id=?", (d["run_id"],)).fetchone()
        self.assertEqual((ob["status"], ob["attempts"]), ("sending", 1))
        kinds = [r["kind"] for r in conn.execute("SELECT kind FROM events WHERE run_id=? ORDER BY id", (d["run_id"],))]
        conn.close()
        self.assertIn("outbox_enqueued", kinds)
        self.assertNotIn("outbox_sent", kinds)
        self.assertNotIn("wake_dispatched", kinds)
        why_mid = self._why(d["run_id"], repo)
        self.assertEqual(why_mid["derived"]["flags"], ["OUTBOX_PENDING"])
        self.assertTrue(any("is sending" in x for x in why_mid["diagnosis"]["reasons"]))

        # Before the stale-sending cutoff, no resend and no recovery event.
        self.codex_mode_file.write_text("ok", encoding="utf-8")
        self.assertEqual(self.run_cli("ls", "--json", cwd=repo).returncode, 0)
        self.assertEqual(len(self.read_wakes()), 1)
        self.assertEqual(reap_project(proj, now=int(time.time()) + 5)["wake_dispatched"], 0)
        self.assertEqual(len(self.read_wakes()), 1)

        # After STALE_SENDING_S the reaper recovers the stuck row and dispatches again:
        # at-least-once means the planner may see the same wake twice, with the same dedupe_key.
        now = int(time.time())
        rs = reap_project(proj, now=now + 61)
        self.assertEqual(rs["wake_dispatched"], 1)
        wakes = self.read_wakes()
        self.assertEqual(len(wakes), 2)
        self.assertEqual(wakes[0]["message"], wakes[1]["message"])
        self.assertIn(dedupe_key, wakes[1]["message"])
        self.assertIn("delivery=at-least-once", wakes[1]["message"])
        why_wait = self._why(d["run_id"], repo)
        kinds2 = [e["kind"] for e in why_wait["timeline"]]
        self.assertIn("outbox_recovered", kinds2)
        self.assertEqual(kinds2.count("wake_dispatched"), 1)
        self.assertEqual(why_wait["outbox"][0]["status"], "dispatched")
        self.assertEqual(why_wait["outbox"][0]["attempts"], 2)
        self.assertIn("WAITING_CONSUME", why_wait["derived"]["flags"])
        # Consumption evidence by queued row disappearance: consumed and never delivered again.
        self.consume_queued_wakes()
        why_done = self._why(d["run_id"], repo)
        kinds_done = [e["kind"] for e in why_done["timeline"]]
        self.assertEqual(kinds_done.count("wake_consumed"), 1)
        self.assertEqual(why_done["outbox"][0]["status"], "consumed")
        self.assertIn("WAITING_PLANNER", why_done["derived"]["flags"])
        reap_project(proj, now=now + 300)
        time.sleep(0.2)
        self.assertEqual(len(self.read_wakes()), 2)
        self.assertEqual(kinds_done.count("attempt_finished"), 1)

    def test_waiting_planner_stalled_and_clear(self) -> None:
        repo = _init_git_repo(self.root / "stall")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("stall")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("Stall test\n", encoding="utf-8")

        d = json.loads(self.run_cli("dispatch", "--to", "pull", "--from", "codex:ts", "--prompt-file", str(prompt), cwd=repo).stdout)
        c = json.loads(self.run_cli("claim", "--json", cwd=repo).stdout)
        self.run_cli("done", "--token", c["attempt_token"], "--status", "succeeded", cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.consume_queued_wakes()
        self.assertEqual(self._why(d["run_id"], repo)["derived"]["flags"], ["WAITING_PLANNER"])

        # Move the consumption past planner_grace_s (600s default) deterministically.
        conn = connect_bus("stall")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE outbox SET sent_at = sent_at - 700, consumed_at = consumed_at - 700 WHERE run_id = ?", (d["run_id"],))
        conn.execute("UPDATE events SET ts = ts - 700 WHERE run_id = ? AND kind = 'wake_consumed'", (d["run_id"],))
        conn.execute("COMMIT")
        conn.close()
        why_stalled = self._why(d["run_id"], repo)
        self.assertEqual(why_stalled["derived"]["flags"], ["STALLED"])
        self.assertTrue(why_stalled["derived"]["stalled"])
        self.assertFalse(why_stalled["derived"]["stalled_alerted"])

        s1 = reap_project(proj)
        self.assertEqual(s1["stalled_alerts"], 1)
        # Idempotent: second reap does not re-alert.
        s2 = reap_project(proj)
        self.assertEqual(s2["stalled_alerts"], 0)
        why_alerted = self._why(d["run_id"], repo)
        self.assertTrue(why_alerted["derived"]["stalled_alerted"])

        # New dispatch from the same caller clears WAITING_PLANNER.
        self.run_cli("dispatch", "--to", "pull", "--from", "codex:ts", "--prompt-file", str(prompt), cwd=repo)
        why_after = self._why(d["run_id"], repo)
        self.assertFalse(why_after["derived"]["waiting_planner"])
        self.assertFalse(why_after["derived"]["stalled"])
        self.assertEqual(why_after["derived"]["flags"], [])
        self.assertIn("planner_wait_cleared", [e["kind"] for e in why_after["timeline"]])

    def test_caller_autodetect_codex_thread_id_and_explicit_override(self) -> None:
        repo = _init_git_repo(self.root / "caller")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "p.md"
        prompt.write_text("Caller\n", encoding="utf-8")

        auto = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
                env_extra={"CODEX_THREAD_ID": "019a-auto-thread"},
            ).stdout
        )
        self.assertEqual(auto["caller"], "codex:019a-auto-thread")

        explicit = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--from", "codex:explicit-thread", "--prompt-file", str(prompt),
                "--dry-run", cwd=repo, env_extra={"CODEX_THREAD_ID": "019a-auto-thread"},
            ).stdout
        )
        self.assertEqual(explicit["caller"], "codex:explicit-thread")

        via_env = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
                env_extra={"AGENTBUS_CALLER": "codex:env-thread", "CODEX_THREAD_ID": "019a-auto-thread"},
            ).stdout
        )
        self.assertEqual(via_env["caller"], "codex:env-thread")

        dispatched = json.loads(
            self.run_cli(
                "dispatch", "--to", "pull", "--prompt-file", str(prompt), cwd=repo,
                env_extra={"CODEX_THREAD_ID": "019a-real-thread"},
            ).stdout
        )
        self.assertEqual(dispatched["caller"], "codex:019a-real-thread")
        why = self._why(dispatched["run_id"], repo)
        self.assertEqual(why["run"]["caller_session_id"], "019a-real-thread")

        # Missing everywhere still fails closed; fix text explains the MCP caveat.
        none = self.run_cli("dispatch", "--to", "pull", "--prompt-file", str(prompt), cwd=repo)
        self.assertEqual(none.returncode, 2)
        err = json.loads(none.stderr)
        self.assertEqual(err["error_code"], "missing_caller")
        self.assertIn("MCP", err["fix_command"])

        conflict = self.run_cli(
            "dispatch", "--to", "pull", "--mode", "spawn", "--from", "codex:x",
            "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(conflict.returncode, 2)
        self.assertEqual(json.loads(conflict.stderr)["error_code"], "mode_conflict")

    def test_agents_toml_modes_degrade_dry_run_and_manual_wake(self) -> None:
        repo = _init_git_repo(self.root / "modes")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "m.md"
        prompt.write_text("Modes\n", encoding="utf-8")

        # Built-in agents.toml: DSH defaults to pull (pull is the default for every agent).
        dry_pull = self.run_cli(
            "dispatch", "--to", "dsh", "--from", "codex:tm", "--prompt-file", str(prompt), "--dry-run", cwd=repo
        )
        self.assertEqual(dry_pull.returncode, 0, dry_pull.stderr)
        dp = json.loads(dry_pull.stdout)
        self.assertTrue(dp["dry_run"])
        self.assertEqual(dp["requested_mode"], "pull")
        self.assertEqual(dp["dispatch_mode"], "pull")
        self.assertNotIn("spawn_command", dp)
        self.assertIn("claim --project modes", dp["claim_command"])
        self.assertEqual(dp["agents_source"], "builtin")
        # dry-run created neither a run nor a prompt copy.
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])
        prompts_dir = self.home / "projects" / "modes" / "prompts"
        self.assertEqual(list(prompts_dir.glob("*.md")) if prompts_dir.exists() else [], [])

        # Spawn dry-run prints the exact resolved argv (session id inserted before stdin sentinel).
        dry_spawn = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:tm",
            "--session-id", "sid-1", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(dry_spawn.returncode, 0, dry_spawn.stderr)
        ds = json.loads(dry_spawn.stdout)
        cmd = ds["spawn_command"]
        self.assertEqual(cmd[0], str(self.fake_dsh))
        self.assertEqual(cmd[-1], "-")
        self.assertEqual(cmd[cmd.index("--session-id") + 1], "sid-1")
        self.assertEqual(cmd[cmd.index("--add-dir") + 1], str(repo.resolve()))
        # State dir MUST be added so headless workers can run `agentbus done`/write logs unattended.
        add_dirs_in_cmd = [cmd[i + 1] for i, tok in enumerate(cmd) if tok == "--add-dir"]
        self.assertIn(str((self.home / "projects" / "modes").resolve()), add_dirs_in_cmd)
        # The state root holds registry.sqlite (one level above the project state dir).
        self.assertIn(str(self.home.resolve()), add_dirs_in_cmd)
        self.assertIn(str(self.fake_dsh), ds["spawn_command_shell"])
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # Runtime path discovery: with env overrides unset, PATH binaries are found.
        dry_path = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:tm",
            "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            env_extra={"AGENTBUS_DSH_BIN": None, "AGENTBUS_CODEX_BIN": None},
        )
        self.assertEqual(dry_path.returncode, 0, dry_path.stderr)
        self.assertEqual(json.loads(dry_path.stdout)["spawn_command"][0], str(self.bin_dir / "dsh"))

        # Default --to dsh is a manual pull task (claimable by the dsh worker window).
        d_dsh = json.loads(
            self.run_cli("dispatch", "--to", "dsh", "--from", "codex:tm", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        self.assertEqual(d_dsh["dispatch_mode"], "pull")
        self.assertEqual(d_dsh["target_agent"], "dsh")
        c_dsh = json.loads(
            self.run_cli(
                "claim", "--project", "modes", "--run", d_dsh["run_id"], "--agent", "dsh", "--json", cwd=repo
            ).stdout
        )
        self.assertEqual(c_dsh["run_id"], d_dsh["run_id"])
        self.assertEqual(
            self.run_cli(
                "done", "--project", "modes", "--token", c_dsh["attempt_token"],
                "--status", "succeeded", "--summary", "dsh pull ok", cwd=repo,
            ).returncode,
            0,
        )
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertEqual(self.read_wakes()[0]["thread"], "tm")

        # Custom agents.toml without spawn/send adapters -> degradation, never silent failure.
        degrade_toml = self.root / "agents-degrade.toml"
        degrade_toml.write_text(
            'version = 1\n\n[agents.codex]\nmode = "pull"\n\n[agents.dsh]\nmode = "pull"\n',
            encoding="utf-8",
        )
        env_deg = {"AGENTBUS_AGENTS_TOML": str(degrade_toml)}
        dd_out = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:deg",
            "--prompt-file", str(prompt), cwd=repo, env_extra=env_deg,
        )
        self.assertEqual(dd_out.returncode, 0, dd_out.stderr)
        dd = json.loads(dd_out.stdout)
        self.assertEqual(dd["requested_mode"], "spawn")
        self.assertEqual(dd["dispatch_mode"], "pull")
        self.assertIn("spawn adapter for 'dsh' is not configured", dd["degraded"])
        self.assertIn("spawn adapter for 'dsh' is not configured", dd["warnings"][0])
        self.assertNotIn("spawn_wrapper_pid", dd)
        conn = connect_bus("modes")
        row = conn.execute("SELECT dispatch_mode, status FROM attempts WHERE attempt_id = ?", (dd["attempt_id"],)).fetchone()
        conn.close()
        self.assertEqual((row["dispatch_mode"], row["status"]), ("pull", "queued"))

        # Spawn-only flags are rejected instead of silently ignored when spawn degrades to pull.
        bad_flag = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--profile", "headless", "--from", "codex:deg",
            "--prompt-file", str(prompt), cwd=repo, env_extra=env_deg,
        )
        self.assertEqual(bad_flag.returncode, 2)
        self.assertEqual(json.loads(bad_flag.stderr)["error_code"], "spawn_flag_unused")

        # Completing a run whose caller has no send adapter degrades to MANUAL_WAKE + pasteable text.
        c_man = json.loads(
            self.run_cli(
                "claim", "--project", "modes", "--run", dd["run_id"], "--agent", "w1", "--json",
                cwd=repo, env_extra=env_deg,
            ).stdout
        )
        done_man = self.run_cli(
            "done", "--project", "modes", "--token", c_man["attempt_token"], "--status", "succeeded",
            "--summary", "manual wake test", cwd=repo, env_extra=env_deg,
        )
        self.assertEqual(done_man.returncode, 0, done_man.stderr)
        self.assertEqual(json.loads(done_man.stdout)["outbox_flushed"]["manual"], 1)
        self.assertIn("manual wake required", done_man.stderr)
        self.assertIn("status=SUCCEEDED", done_man.stderr)
        self.assertIn(f"dedupe_key={dd['run_id']}/{c_man['attempt_id']}", done_man.stderr)

        why_m = self._why(dd["run_id"], repo)
        self.assertEqual(why_m["derived"]["flags"], ["MANUAL_WAKE"])
        self.assertEqual(why_m["derived"]["manual_outbox"], 1)
        self.assertEqual(why_m["outbox"][0]["status"], "manual")
        self.assertEqual(why_m["outbox"][0]["attempts"], 0)
        self.assertIn("status=SUCCEEDED", why_m["outbox"][0]["paste_text"])
        self.assertTrue(any("no send adapter" in x for x in why_m["diagnosis"]["reasons"]))
        self.assertIn("outbox_manual", [e["kind"] for e in why_m["timeline"]])
        why_text = self.run_cli("why", dd["run_id"], cwd=repo)
        self.assertEqual(why_text.returncode, 0, why_text.stderr)
        self.assertIn("WAKE TEXT (paste manually)", why_text.stdout)
        self.assertIn(f"[ACTION_REQUIRED] agentbus run={dd['run_id']}", why_text.stdout)
        self.assertIn("MANUAL_WAKE", why_text.stdout)
        ls_m = json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)
        self.assertIn("MANUAL_WAKE", [r for r in ls_m["runs"] if r["run_id"] == dd["run_id"]][0]["flags"])

        # Manual rows are terminal degradations: never retried to dead, never re-printed.
        ls_again = self.run_cli("ls", "--json", cwd=repo, env_extra=env_deg)
        self.assertEqual(ls_again.stderr.strip(), "")
        stats_manual = reap_project(get_project("modes"), now=int(time.time()) + 3600)
        self.assertEqual((stats_manual["outbox_dead"], stats_manual["wake_dispatched"], stats_manual["wake_consumed"]), (0, 0, 0))
        why_after = self._why(dd["run_id"], repo)
        self.assertEqual(why_after["outbox"][0]["status"], "manual")
        self.assertEqual(why_after["outbox"][0]["attempts"], 0)

        # Declarative per-agent mode + custom spawn argv template are honored.
        custom_toml = self.root / "agents-custom.toml"
        custom_toml.write_text(
            f"""version = 1

[agents.codex]
mode = "pull"

[agents.codex.send]
kind = "codex-queue"
bin = {json.dumps(str(self.fake_codex))}
args = ["queue", "--thread", "{{session_id}}", "--message", "{{message}}", "--resume"]
probe_args = ["queue", "--help"]
probe_require = ["--thread", "--resume"]

[agents.dsh]
mode = "spawn"

[agents.dsh.spawn]
kind = "dsh-headless"
bin = {json.dumps(str(self.fake_dsh))}
args = ["--profile", "{{profile}}", "--json", "--permission-mode", "{{permission_mode}}", "--approval-policy", "{{approval_policy}}", "--add-dir", "{{project_root}}", "--custom-flag", "{{profile}}", "-"]
""",
            encoding="utf-8",
        )
        dry_custom = json.loads(
            self.run_cli(
                "dispatch", "--to", "dsh", "--from", "codex:tm", "--prompt-file", str(prompt), "--dry-run",
                cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(custom_toml)},
            ).stdout
        )
        self.assertEqual(dry_custom["requested_mode"], "spawn")
        self.assertEqual(dry_custom["dispatch_mode"], "spawn")
        self.assertIn("--custom-flag", dry_custom["spawn_command"])
        self.assertEqual(
            dry_custom["spawn_command"][dry_custom["spawn_command"].index("--custom-flag") + 1], "headless"
        )

        # Invalid / missing / unsupported agent config fails closed with agents_config_invalid.
        bad_toml = self.root / "agents-bad.toml"
        bad_toml.write_text('[agents.dsh]\nmode = "bogus"\n', encoding="utf-8")
        r_bad = self.run_cli(
            "dispatch", "--to", "pull", "--from", "codex:tm", "--prompt-file", str(prompt), "--dry-run",
            cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(bad_toml)},
        )
        self.assertEqual(r_bad.returncode, 2)
        self.assertEqual(json.loads(r_bad.stderr)["error_code"], "agents_config_invalid")
        self.assertIn("not supported", json.loads(r_bad.stderr)["message"])
        r_missing = self.run_cli(
            "dispatch", "--to", "pull", "--from", "codex:tm", "--prompt-file", str(prompt), "--dry-run",
            cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(self.root / "nope.toml")},
        )
        self.assertEqual(r_missing.returncode, 2)
        self.assertEqual(json.loads(r_missing.stderr)["error_code"], "agents_config_invalid")

    def test_doctor_json_checks_and_failures(self) -> None:
        repo = _init_git_repo(self.root / "doc")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        res = self.run_cli("doctor", "--json", cwd=repo)
        self.assertEqual(res.returncode, 0, res.stderr)
        data = json.loads(res.stdout)
        self.assertTrue(data["ok"])
        self.assertEqual(data["agents_config_source"], "builtin")
        checks = {(c["area"], c["name"]): c for c in data["checks"]}
        self.assertEqual(checks[("runtime", "python")]["status"], "ok")
        self.assertEqual(checks[("agents", "config")]["status"], "ok")
        self.assertIn("codex", checks[("agents", "config")]["data"]["agents"])
        self.assertEqual(checks[("agents", "codex.send")]["status"], "ok")
        self.assertEqual(checks[("agents", "dsh.spawn")]["status"], "ok")
        # Built-in dsh now declares the optional best-effort dsh-host send adapter.
        self.assertEqual(checks[("agents", "dsh.send")]["status"], "ok")
        self.assertIn("dsh-host", checks[("agents", "dsh.send")]["detail"])
        reaper_checks = [c for c in data["checks"] if c["area"] == "reaper"]
        self.assertTrue(reaper_checks)
        self.assertTrue(all(c["status"] in ("ok", "warn") for c in reaper_checks))
        self.assertEqual(checks[("projects", "doc")]["status"], "ok")
        self.assertEqual(checks[("projects", "doc")]["data"]["runs"], 0)
        self.assertEqual(checks[("caller", "env")]["status"], "ok")
        self.assertEqual(data["summary"]["fail"], 0)

        text = self.run_cli("doctor", cwd=repo)
        self.assertEqual(text.returncode, 0, text.stderr)
        self.assertIn("agentbus doctor", text.stdout)
        self.assertIn("[OK", text.stdout)
        self.assertIn("summary: OK", text.stdout)

        # Broken explicit codex binary -> doctor fails (exit 1) with a fix command.
        broken = self.run_cli(
            "doctor", "--json", cwd=repo, env_extra={"AGENTBUS_CODEX_BIN": str(self.bad_codex)}
        )
        self.assertEqual(broken.returncode, 1)
        bdata = json.loads(broken.stdout)
        self.assertFalse(bdata["ok"])
        bchecks = {(c["area"], c["name"]): c for c in bdata["checks"]}
        self.assertEqual(bchecks[("agents", "codex.send")]["status"], "fail")
        self.assertIn("AGENTBUS_CODEX_BIN", bchecks[("agents", "codex.send")]["fix"])

        # Broken agents.toml -> fail check; doctor still renders the other areas.
        bad = self.root / "doc-bad.toml"
        bad.write_text("[agents.dsh]\nmode = 'bogus'\n", encoding="utf-8")
        bad_run = self.run_cli("doctor", "--json", cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(bad)})
        self.assertEqual(bad_run.returncode, 1)
        bc = {(c["area"], c["name"]): c for c in json.loads(bad_run.stdout)["checks"]}
        self.assertEqual(bc[("agents", "config")]["status"], "fail")

        unknown = self.run_cli("doctor", "--project", "nope", "--json", cwd=repo)
        self.assertEqual(unknown.returncode, 1)

    def test_demo_fake_planner_and_worker_loop(self) -> None:
        res = self.run_cli("demo")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn("demo OK", res.stdout)
        self.assertIn("[ACTION_REQUIRED] agentbus run=demo-0001", res.stdout)
        self.assertIn("thread=demo-thread", res.stdout)
        self.assertIn("RUN demo-0001  state=succeeded", res.stdout)
        self.assertIn("mode=spawn", res.stdout)
        self.assertIn("verification_finished", res.stdout)
        self.assertIn("wake_consumed", res.stdout)
        self.assertIn("wake_dispatched", res.stdout)
        self.assertNotIn("workspace kept", res.stdout)

    def test_dsh_host_adapter_recipe_and_protocol(self) -> None:
        import base64
        import hashlib
        import hmac
        from unittest import mock
        from agentbus.adapters import dsh_host

        authority = "127.0.0.1:45678"
        payloads = dsh_host.default_payloads(authority)
        self.assertGreaterEqual(len(payloads), 5)
        real = payloads[0]
        self.assertEqual(real["version"], 1)
        self.assertEqual(real["deviceKind"], "browser")
        self.assertEqual(real["authority"], authority)
        self.assertTrue(real["nonce"])
        self.assertIsInstance(real["issuedAt"], int)
        self.assertGreater(real["expiresAt"], real["issuedAt"])
        # Original candidate payloads are preserved as fallback.
        self.assertIn("iat", payloads[1])

        secret = bytes(range(32))
        cname = dsh_host.cookie_name(authority)
        expected_name = "dsh-auth-" + base64.urlsafe_b64encode(
            hashlib.sha256(authority.encode()).digest()
        ).decode().rstrip("=")
        self.assertEqual(cname, expected_name)
        cval = dsh_host.cookie_value(authority, secret, real)
        parts = cval.split(".")
        self.assertEqual(len(parts), 3)
        self.assertEqual(parts[0], "v1")
        expected_sig = base64.urlsafe_b64encode(
            hmac.new(secret, parts[1].encode(), hashlib.sha256).digest()
        ).decode().rstrip("=")
        self.assertEqual(parts[2], expected_sig)
        # Cookie value is never exposed via repr.
        self.assertNotIn(cval, repr(dsh_host.Conn(1, (cname, cval), 0, 0)))

        creds = self.root / "creds.yaml"
        browser_secret = base64.urlsafe_b64encode(bytes(range(1, 33))).decode().rstrip("=")
        other_hex = "ab" * 32
        creds.write_text(
            "version: 1\nrecords:\n  client-connection/browser-session:\n    kind: secret\n    payload:\n"
            f"      version: 1\n      secret: {browser_secret}\n  other/hex:\n    payload:\n      token: {other_hex}\n",
            encoding="utf-8",
        )
        cands = dsh_host.load_secret_candidates(creds)
        self.assertEqual(cands[0], bytes(range(1, 33)))
        self.assertIn(bytes.fromhex(other_hex), cands)

        fake_conn = dsh_host.Conn(port=12345, cookie=("dsh-auth-x", "v1.a.b"), payload_idx=0, secret_idx=0)
        calls: list[tuple] = []

        def fake_rpc(port, method, args, cookie, timeout=None):
            calls.append((port, method, args))
            return 200, {
                "type": "server-response",
                "rpcId": "r",
                "result": {"ok": True, "value": {"items": [{"sessionId": "s1", "cwd": "/p", "updatedAt": 1}]}},
            }

        with mock.patch.object(dsh_host, "connect", return_value=fake_conn), mock.patch.object(
            dsh_host, "rpc", side_effect=fake_rpc
        ):
            res = dsh_host.list_sessions()
        self.assertTrue(res.ok)
        self.assertEqual(res.diagnostics["items"][0]["sessionId"], "s1")
        self.assertEqual(calls, [(12345, "session/list", {"_request": {}})])

        prompts: list[tuple] = []

        def prompt_rpc(port, method, args, cookie, timeout=None):
            prompts.append((method, args))
            return 200, {
                "type": "server-response",
                "rpcId": "r",
                "result": {"ok": True, "value": {"accepted": True}},
            }

        with mock.patch.object(dsh_host, "connect", return_value=fake_conn), mock.patch.object(
            dsh_host, "rpc", side_effect=prompt_rpc
        ):
            sent = dsh_host.send_prompt("s1", "hello host")
        self.assertTrue(sent.ok)
        self.assertEqual(prompts[0][0], "session/prompt")
        req = prompts[0][1]["request"]
        self.assertEqual(req["sessionId"], "s1")
        self.assertEqual(req["mode"], "queue")
        self.assertEqual(req["content"], [{"type": "text", "text": "hello host"}])

        # Any failure returns structured fallback text and never raises.
        with mock.patch.object(dsh_host, "connect", side_effect=dsh_host.HostError("not_running", "no app")):
            failed = dsh_host.send_prompt("s1", "hello host")
        self.assertFalse(failed.ok)
        self.assertEqual(failed.kind, "not_running")
        self.assertIn("paste this manually", failed.fallback_text)
        self.assertIn("hello host", failed.fallback_text)

    def test_host_mode_dispatch_resolution_token_and_fallback(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        repo = _init_git_repo(self.root / "hostp")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "host.md"
        prompt.write_text("Implement host delivery\n", encoding="utf-8")
        repo_cwd = str(repo.resolve())

        fresh_ms = int(time.time() * 1000)

        def item(sid: str, cwd: str, title: str | None = None, updated: int | None = None) -> dict:
            projections = {"values": {"title": title}} if title else {}
            return {
                "sessionId": sid,
                "cwd": cwd,
                "updatedAt": fresh_ms if updated is None else updated,
                "running": False,
                "blank": False,
                "projections": projections,
            }

        ok_list = dsh_host.SendResult(
            True, "ok", "ok", diagnostics={"port": 12345, "items": [item("s-one", repo_cwd, "Host target", fresh_ms - 60_000)]}
        )

        # dry-run without --session resolves uniquely by cwd and never sends or creates a run.
        with mock.patch.object(dsh_host, "list_sessions", return_value=ok_list) as m_list, mock.patch.object(
            dsh_host, "send_prompt", side_effect=AssertionError("dry-run must not send")
        ):
            dry = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--match-cwd", "--from", "codex:th",
                "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        dj = json.loads(dry.stdout)
        self.assertEqual(dj["dispatch_mode"], "host")
        self.assertEqual(dj["host_session_id"], "s-one")
        self.assertEqual(dj["host_session_match"]["title"], "Host target")
        self.assertNotEqual(dj["host_session_match"]["updated_at_local"], "-")
        self.assertIn("title=Host target", dry.stderr)
        self.assertIn("updatedAt=", dry.stderr)
        self.assertNotIn("spawn_command", dj)
        self.assertTrue(m_list.called)
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # unique cwd match older than 24h -> treated as ambiguous; requires explicit --session.
        stale_list = dsh_host.SendResult(
            True,
            "ok",
            diagnostics={
                "port": 1,
                "items": [item("s-old", repo_cwd, "Old conversation", fresh_ms - 25 * 3600 * 1000)],
            },
        )
        with mock.patch.object(dsh_host, "list_sessions", return_value=stale_list):
            stale = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--match-cwd", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(stale.returncode, 2)
        serr = json.loads(stale.stderr)
        self.assertEqual(serr["error_code"], "host_session_ambiguous")
        self.assertIn("older than 24h", serr["message"])
        self.assertEqual(serr["details"]["reason"], "stale_over_24h")
        self.assertEqual(serr["details"]["candidates"][0]["title"], "Old conversation")
        self.assertNotEqual(serr["details"]["candidates"][0]["updated_at_local"], "-")
        self.assertIn("--session", serr["fix_command"])
        # explicit --session bypasses auto-match (stale or not) and never calls session/list.
        with mock.patch.object(
            dsh_host, "list_sessions", side_effect=AssertionError("explicit --session must not list")
        ), mock.patch.object(
            dsh_host, "send_prompt", side_effect=AssertionError("dry-run must not send")
        ):
            explicit_stale = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-old", "--from", "codex:th",
                "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
        self.assertEqual(explicit_stale.returncode, 0, explicit_stale.stderr)
        self.assertEqual(json.loads(explicit_stale.stdout)["host_session_id"], "s-old")

        # zero matches -> fail closed and list available candidates.
        zero_list = dsh_host.SendResult(
            True, "ok", diagnostics={"port": 1, "items": [item("s-other", "/somewhere/else", "Other", 5)]}
        )
        with mock.patch.object(dsh_host, "list_sessions", return_value=zero_list):
            zero = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--match-cwd", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(zero.returncode, 2)
        zerr = json.loads(zero.stderr)
        self.assertEqual(zerr["error_code"], "host_session_not_found")
        self.assertEqual(zerr["details"]["candidates"][0]["session_id"], "s-other")
        self.assertIn("--session", zerr["fix_command"])
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # multiple matches -> fail closed and list matching candidates (title + updatedAt).
        amb_list = dsh_host.SendResult(
            True,
            "ok",
            diagnostics={
                "port": 1,
                "items": [item("s-a", repo_cwd, "A", fresh_ms - 2000), item("s-b", repo_cwd, "B", fresh_ms - 1000)],
            },
        )
        with mock.patch.object(dsh_host, "list_sessions", return_value=amb_list):
            amb = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--match-cwd", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(amb.returncode, 2)
        aerr = json.loads(amb.stderr)
        self.assertEqual(aerr["error_code"], "host_session_ambiguous")
        self.assertEqual([c["session_id"] for c in aerr["details"]["candidates"]], ["s-a", "s-b"])
        self.assertEqual([c["title"] for c in aerr["details"]["candidates"]], ["A", "B"])
        self.assertTrue(all(c["updated_at_local"] != "-" for c in aerr["details"]["candidates"]))
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # host unreachable during lookup (no --session) -> degrade to pull (queued, manual claim).
        down_list = dsh_host.SendResult(False, "not_running", "no process matching 'DeepSeek Harness'")
        with mock.patch.object(dsh_host, "list_sessions", return_value=down_list):
            deg = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--match-cwd", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(deg.returncode, 0, deg.stderr)
        degj = json.loads(deg.stdout)
        self.assertEqual(degj["requested_mode"], "host")
        self.assertEqual(degj["dispatch_mode"], "pull")
        self.assertIn("host session lookup failed", degj["degraded"])
        self.assertIn("claim_command", degj)
        self.assertEqual(degj["state"], "queued")

        # Default host mode (no --session, no --match-cwd): dry-run announces dedicated session creation,
        # never calling list_sessions/create_session.
        with mock.patch.object(
            dsh_host, "list_sessions", side_effect=AssertionError("default host must not list sessions")
        ), mock.patch.object(
            dsh_host, "create_session", side_effect=AssertionError("dry-run must not create")
        ):
            dry_new = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--from", "codex:th",
                "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
        self.assertEqual(dry_new.returncode, 0, dry_new.stderr)
        dnj = json.loads(dry_new.stdout)
        self.assertEqual((dnj["dispatch_mode"], dnj["host_create_new"]), ("host", True))
        self.assertIsNone(dnj["host_session_id"])
        self.assertEqual(dnj["host_session_title"], "<run_id>")

        # Default host creates a dedicated session, renames title=run_id, injects token;
        # accept archives it best-effort (only for dedicated sessions).
        created_calls: list[str] = []
        renamed_calls: list[tuple[str, str]] = []
        archived_calls: list[str] = []
        dedicated_sent: list[tuple[str, str]] = []

        def fake_create(cwd, log=None):
            created_calls.append(cwd)
            return dsh_host.SendResult(True, "ok", "created", "s-dedicated", diagnostics={"port": 12345})

        def fake_rename(session_id, title, log=None):
            renamed_calls.append((session_id, title))
            return dsh_host.SendResult(True, "ok", "renamed", session_id, diagnostics={"port": 12345})

        def fake_archive(session_id, stop_activity=False, log=None):
            archived_calls.append(session_id)
            return dsh_host.SendResult(True, "ok", "archived", session_id, diagnostics={"port": 12345})

        def fake_send_dedicated(session_id, text, log=None):
            dedicated_sent.append((session_id, text))
            return dsh_host.SendResult(True, "ok", "accepted", session_id, diagnostics={"port": 12345})

        select_calls: list[tuple] = []

        def fake_select(session_id, provider, model, reasoning_effort=None, log=None):
            select_calls.append((session_id, provider, model, reasoning_effort))
            return dsh_host.SendResult(True, "ok", "selected", session_id, diagnostics={"selected": {"provider": provider, "model": model, "reasoningEffort": reasoning_effort}})

        with mock.patch.object(
            dsh_host, "list_sessions", side_effect=AssertionError("default host must not list sessions")
        ), mock.patch.object(dsh_host, "create_session", side_effect=fake_create), mock.patch.object(
            dsh_host, "select_model", side_effect=fake_select
        ), mock.patch.object(
            dsh_host, "rename_session", side_effect=fake_rename
        ), mock.patch.object(
            dsh_host, "archive_session", side_effect=fake_archive
        ), mock.patch.object(dsh_host, "send_prompt", side_effect=fake_send_dedicated):
            disp_new = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(disp_new.returncode, 0, disp_new.stderr)
        adj = json.loads(disp_new.stdout)
        self.assertEqual(adj["host_session_id"], "s-dedicated")
        self.assertTrue(adj["host_session_dedicated"])
        self.assertEqual(adj["host_session_title"], adj["run_id"])
        self.assertEqual(adj["host_session_rename"]["ok"], True)
        self.assertEqual(adj["target_model"], "opencode-go/deepseek-v4.1-flash")
        self.assertEqual(adj["target_reasoning_effort"], "high")
        self.assertTrue(adj["host_model_selected"])
        self.assertEqual(select_calls, [("s-dedicated", "opencode-go", "deepseek-v4.1-flash", "high")])
        self.assertEqual(created_calls, [repo_cwd])
        self.assertEqual(renamed_calls, [("s-dedicated", adj["run_id"])])
        self.assertEqual(dedicated_sent[0][0], "s-dedicated")
        why_new = self._why(adj["run_id"], repo)
        kinds_new = [e["kind"] for e in why_new["timeline"]]
        self.assertIn("host_session_renamed", kinds_new)
        self.assertIn("host_model_selected", kinds_new)
        rd_new = [e for e in why_new["timeline"] if e["kind"] == "run_dispatched"][-1]
        self.assertTrue(rd_new["data"]["host_session_dedicated"])
        # terminal + accept -> archive, note recorded.
        conn = connect_bus("hostp")
        att_new = conn.execute("SELECT * FROM attempts WHERE run_id = ?", (adj["run_id"],)).fetchone()
        conn.close()
        done_new = self.run_cli(
            "done", "--token", att_new["attempt_token"], "--status", "succeeded", "--summary", "dedicated done", cwd=repo
        )
        self.assertEqual(done_new.returncode, 0, done_new.stderr)
        with mock.patch.object(dsh_host, "archive_session", side_effect=fake_archive):
            acc_new = self.invoke_main("accept", "--run", adj["run_id"], "--note", "dedicated ok", cwd=repo)
        self.assertEqual(acc_new.returncode, 0, acc_new.stderr)
        accj = json.loads(acc_new.stdout)
        self.assertEqual(accj["note"], "dedicated ok")
        self.assertEqual(accj["host_session_archive"]["ok"], True)
        self.assertEqual(archived_calls, ["s-dedicated"])
        why_acc = self._why(adj["run_id"], repo)
        self.assertIn("host_session_archived", [e["kind"] for e in why_acc["timeline"]])
        self.assertEqual(why_acc["derived"]["acceptance_note"], "dedicated ok")

        # Session creation failure -> degrade to pull (claimable, no host events).
        with mock.patch.object(
            dsh_host, "create_session",
            return_value=dsh_host.SendResult(False, "not_running", "no app"),
        ), mock.patch.object(
            dsh_host, "list_sessions", side_effect=AssertionError("default host must not list sessions")
        ):
            deg_create = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--from", "codex:th",
                "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(deg_create.returncode, 0, deg_create.stderr)
        dcj = json.loads(deg_create.stdout)
        self.assertEqual((dcj["requested_mode"], dcj["dispatch_mode"], dcj["state"]), ("host", "pull", "queued"))
        self.assertIn("host session creation failed", dcj["degraded"])
        self.assertIn("claim_command", dcj)
        dc_conn = connect_bus("hostp")
        dc_run = dc_conn.execute("SELECT * FROM runs WHERE run_id = ?", (dcj["run_id"],)).fetchone()
        dc_att = dc_conn.execute("SELECT * FROM attempts WHERE run_id = ?", (dcj["run_id"],)).fetchone()
        dc_conn.close()
        self.assertEqual((dc_run["state"], dc_run["dsh_session_id"]), ("queued", None))
        self.assertEqual((dc_att["dispatch_mode"], dc_att["status"]), ("pull", "queued"))

        # explicit --session injects the prompt with embedded attempt token; worker need NOT claim.
        sent_calls: list[tuple[str, str]] = []

        def fake_send(session_id, text, log=None):
            sent_calls.append((session_id, text))
            return dsh_host.SendResult(True, "ok", "accepted", session_id, diagnostics={"port": 12345})

        explicit_selects: list[tuple] = []

        def fake_select_explicit(session_id, provider, model, reasoning_effort=None, log=None):
            explicit_selects.append((session_id, provider, model, reasoning_effort))
            return dsh_host.SendResult(True, "ok", "selected", session_id, diagnostics={"selected": {"provider": provider, "model": model, "reasoningEffort": reasoning_effort}})

        with mock.patch.object(
            dsh_host, "list_sessions", side_effect=AssertionError("explicit --session must not list")
        ), mock.patch.object(dsh_host, "select_model", side_effect=fake_select_explicit), mock.patch.object(
            dsh_host, "send_prompt", side_effect=fake_send
        ):
            disp = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-explicit",
                "--from", "codex:th", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(disp.returncode, 0, disp.stderr)
        dj2 = json.loads(disp.stdout)
        self.assertEqual(dj2["state"], "running")
        self.assertEqual(dj2["host_delivery"], "sent")
        self.assertEqual(dj2["host_session_id"], "s-explicit")
        self.assertEqual(explicit_selects, [("s-explicit", "opencode-go", "deepseek-v4.1-flash", "high")])
        self.assertEqual(len(sent_calls), 1)
        self.assertEqual(sent_calls[0][0], "s-explicit")
        injected = sent_calls[0][1]
        self.assertIn("Implement host delivery", injected)
        self.assertIn("[agentbus receipt contract]", injected)
        conn = connect_bus("hostp")
        att = conn.execute("SELECT * FROM attempts WHERE run_id = ?", (dj2["run_id"],)).fetchone()
        run = conn.execute("SELECT * FROM runs WHERE run_id = ?", (dj2["run_id"],)).fetchone()
        conn.close()
        self.assertEqual(
            (att["status"], att["dispatch_mode"], att["worker_session_id"]), ("running", "host", "s-explicit")
        )
        self.assertEqual((run["state"], run["dsh_session_id"]), ("running", "s-explicit"))
        self.assertIn(f"--token {att['attempt_token']}", injected)
        self.assertIn("--project hostp", injected)
        fb = Path(dj2["fallback_prompt_path"])
        self.assertTrue(fb.is_file())
        self.assertEqual(fb.stat().st_mode & 0o777, 0o600)
        self.assertIn(att["attempt_token"], fb.read_text(encoding="utf-8"))
        why_host = self._why(dj2["run_id"], repo)
        kinds_host = [e["kind"] for e in why_host["timeline"]]
        for kind in ("run_dispatched", "attempt_started", "host_prompt_sent"):
            self.assertIn(kind, kinds_host)
        started_ev = [e for e in why_host["timeline"] if e["kind"] == "attempt_started"][-1]
        self.assertEqual(started_ev["data"]["via"], "host")
        # Worker doesn't claim: done with the embedded token works immediately.
        token = att["attempt_token"]
        done_h = self.run_cli("done", "--token", token, "--status", "succeeded", "--summary", "host worker done", cwd=repo)
        self.assertEqual(done_h.returncode, 0, done_h.stderr)
        self.wait_for(lambda: len(self.read_wakes()) >= 2)
        self.assertEqual(self._why(dj2["run_id"], repo)["run"]["state"], "succeeded")
        # Accepted explicit-session run must NOT archive (not dedicated).
        with mock.patch.object(dsh_host, "archive_session", side_effect=fake_archive):
            acc_explicit = self.invoke_main("accept", "--run", dj2["run_id"], "--note", "explicit ok", cwd=repo)
        self.assertEqual(acc_explicit.returncode, 0, acc_explicit.stderr)
        self.assertNotIn("host_session_archive", json.loads(acc_explicit.stdout))
        self.assertEqual(archived_calls, ["s-dedicated"])

        # explicit --session + host send failure -> notification + printed pasteable text; run stays usable.
        def fake_fail(session_id, text, log=None):
            return dsh_host.SendResult(
                False, "not_running", "no app", session_id,
                fallback_text=f"[agentbus] DSH fallback for {session_id}:\n{text}",
            )

        with mock.patch.object(
            dsh_host, "select_model", return_value=dsh_host.SendResult(True, "ok", "selected", "s-offline")
        ), mock.patch.object(dsh_host, "send_prompt", side_effect=fake_fail):
            fb_disp = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-offline",
                "--from", "codex:th", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(fb_disp.returncode, 0, fb_disp.stderr)
        fbj = json.loads(fb_disp.stdout)
        self.assertEqual(fbj["state"], "running")
        self.assertEqual(fbj["host_delivery"], "fallback")
        self.assertEqual(fbj["host_failure_kind"], "not_running")
        self.assertIn("DSH host delivery failed", fb_disp.stderr)
        self.assertIn("s-offline", fb_disp.stderr)
        self.assertIn("[agentbus receipt contract]", fb_disp.stderr)
        fb_file = Path(fbj["fallback_prompt_path"])
        fb_text = fb_file.read_text(encoding="utf-8")
        self.assertIn("Implement host delivery", fb_text)
        conn = connect_bus("hostp")
        att2 = conn.execute("SELECT * FROM attempts WHERE run_id = ?", (fbj["run_id"],)).fetchone()
        conn.close()
        self.assertIn(f"--token {att2['attempt_token']}", fb_disp.stderr)
        why_fb = self._why(fbj["run_id"], repo)
        kinds_fb = [e["kind"] for e in why_fb["timeline"]]
        self.assertIn("host_prompt_failed", kinds_fb)
        self.assertNotIn("host_prompt_sent", kinds_fb)
        done_fb = self.run_cli(
            "done", "--token", att2["attempt_token"], "--status", "succeeded", "--summary", "fallback paste done", cwd=repo
        )
        self.assertEqual(done_fb.returncode, 0, done_fb.stderr)

        # host mode rejects spawn-only flags (profile/permission/approval), but accepts model/effort.
        bad_flag = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-x", "--profile", "headless",
            "--from", "codex:th", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(bad_flag.returncode, 2)
        self.assertEqual(json.loads(bad_flag.stderr)["error_code"], "spawn_flag_unused")
        host_model_dry = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--model", "opencode-go/deepseek-v4.1-flash-fast",
            "--reasoning-effort", "max", "--from", "codex:th", "--prompt-file", str(prompt),
            "--dry-run", cwd=repo,
        )
        self.assertEqual(host_model_dry.returncode, 0, host_model_dry.stderr)
        hmd = json.loads(host_model_dry.stdout)
        self.assertEqual((hmd["target_model"], hmd["target_reasoning_effort"]), ("opencode-go/deepseek-v4.1-flash-fast", "max"))
        self.assertEqual(hmd["host_model"], {"provider": "opencode-go", "model": "deepseek-v4.1-flash-fast", "reasoning_effort": "max"})

        # Declarative per-agent mode=host works; missing [agents.dsh.send] degrades host -> pull.
        host_toml = self.root / "agents-host.toml"
        host_toml.write_text(
            f"""version = 1

[agents.codex]
mode = "pull"

[agents.codex.send]
kind = "codex-queue"
bin = {json.dumps(str(self.fake_codex))}
args = ["queue", "--thread", "{{session_id}}", "--message", "{{message}}", "--resume"]
probe_args = ["queue", "--help"]
probe_require = ["--thread", "--resume"]

[agents.dsh]
mode = "host"

[agents.dsh.spawn]
kind = "dsh-headless"
bin = {json.dumps(str(self.fake_dsh))}
args = ["--profile", "{{profile}}", "--json", "--permission-mode", "{{permission_mode}}", "--approval-policy", "{{approval_policy}}", "--add-dir", "{{project_root}}", "-"]

[agents.dsh.send]
kind = "dsh-host"
""",
            encoding="utf-8",
        )
        with mock.patch.object(dsh_host, "list_sessions", return_value=ok_list), mock.patch.object(
            dsh_host, "send_prompt", side_effect=AssertionError("dry-run must not send")
        ):
            dry_mode = self.invoke_main(
                "dispatch", "--to", "dsh", "--match-cwd", "--from", "codex:th", "--prompt-file", str(prompt),
                "--dry-run", cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(host_toml)},
            )
        self.assertEqual(dry_mode.returncode, 0, dry_mode.stderr)
        dm = json.loads(dry_mode.stdout)
        self.assertEqual((dm["requested_mode"], dm["dispatch_mode"], dm["host_session_id"]), ("host", "host", "s-one"))

        no_host_send = self.root / "agents-nohost.toml"
        no_host_send.write_text('version = 1\n\n[agents.codex]\nmode = "pull"\n\n[agents.dsh]\nmode = "host"\n', encoding="utf-8")
        deg2 = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--from", "codex:th", "--prompt-file", str(prompt),
            "--dry-run", cwd=repo, env_extra={"AGENTBUS_AGENTS_TOML": str(no_host_send)},
        )
        self.assertEqual(deg2.returncode, 0, deg2.stderr)
        dg2 = json.loads(deg2.stdout)
        self.assertEqual((dg2["requested_mode"], dg2["dispatch_mode"]), ("host", "pull"))
        self.assertIn("host send adapter", dg2["degraded"])

    def test_wake_payload_next_actions_all_statuses_and_closing_rule(self) -> None:
        from agentbus.store import build_wake_payload
        from agentbus.wake import format_wake_message

        run_row = {"run_id": "proj-0007", "target_agent": "dsh", "auto_retries_used": 0, "max_auto_retries": 1}
        att_row = {
            "attempt_id": "proj-0007-a1",
            "attempt_no": 1,
            "start_head_sha": "abc",
            "end_head_sha": "def",
            "start_dirty_count": 0,
            "end_dirty_count": 1,
        }
        expected = [
            'agentbus accept --project proj --run proj-0007 --note "<what you verified>"',
            'agentbus reject --project proj --run proj-0007 --reason "<why it is rejected>"',
            "agentbus dispatch --project proj --retry-of proj-0007 --prompt-file <fix.md>",
        ]
        for status, fclass in (
            ("succeeded", None),
            ("failed", "task_failed"),
            ("blocked", "blocked"),
            ("gate_failed", "gate_failed"),
            ("timeout", "lease_expired"),
        ):
            payload = build_wake_payload(
                wake_id="wake-test1",
                project_id="proj",
                run_row=run_row,
                attempt_row=att_row,
                status=status,
                failure_class=fclass,
                retryable=False,
                summary="summary",
                commit_sha=None,
                evidence_path=None,
            )
            self.assertEqual(payload["next_actions"], expected, status)
            self.assertFalse(any("review commit/evidence" in a for a in payload["next_actions"]))
            msg = format_wake_message(payload)
            self.assertIn("RUN exactly one of these commands", msg)
            for cmd in expected:
                self.assertIn(cmd, msg)

    def test_planner_replied_event_and_why_self_proof(self) -> None:
        repo = _init_git_repo(self.root / "replied")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "r.md"
        prompt.write_text("Reply evidence\n", encoding="utf-8")
        d = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:trep", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        done = self.run_cli(
            "done", "--token", c["attempt_token"], "--run", d["run_id"], "--status", "succeeded",
            "--summary", "implemented", cwd=repo,
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.consume_queued_wakes()
        why_pre = self._why(d["run_id"], repo)
        self.assertEqual(why_pre["derived"]["flags"], ["WAITING_PLANNER"])

        # Empty summary / unknown run fail closed.
        bad = self.run_cli("planner-replied", "--run", d["run_id"], "--summary", "   ", cwd=repo)
        self.assertEqual(bad.returncode, 1)
        self.assertEqual(json.loads(bad.stderr)["error_code"], "summary_required")
        missing = self.run_cli("planner-replied", "--run", "nope-0001", "--summary", "x", cwd=repo)
        self.assertEqual(missing.returncode, 1)
        self.assertEqual(json.loads(missing.stderr)["error_code"], "run_not_found")

        reply = self.run_cli(
            "planner-replied", "--run", d["run_id"],
            "--summary", "Receipt 0003 rechecked and closed; HEAD is 8364f91, 12 pre-existing untracked entries unchanged.",
            cwd=repo,
        )
        self.assertEqual(reply.returncode, 0, reply.stderr)
        rj = json.loads(reply.stdout)
        self.assertEqual((rj["kind"], rj["source"]), ("planner_replied", "human_window_confirmation"))
        why = self._why(d["run_id"], repo)
        ev = [e for e in why["timeline"] if e["kind"] == "planner_replied"][-1]
        self.assertEqual(ev["data"]["source"], "human_window_confirmation")
        self.assertIn("Receipt 0003 rechecked", ev["data"]["summary"])
        # Reply evidence alone does not acknowledge; structured accept/reject/dispatch is still required.
        self.assertEqual(why["derived"]["flags"], ["WAITING_PLANNER"])
        self.assertTrue(any("planner reply observed" in r and "Receipt 0003 rechecked" in r for r in why["diagnosis"]["reasons"]))
        # Explicit --source override is recorded verbatim.
        reply2 = self.run_cli(
            "planner-replied", "--run", d["run_id"], "--summary", "follow-up", "--source", "operator_log", cwd=repo
        )
        self.assertEqual(reply2.returncode, 0, reply2.stderr)
        acc = self.run_cli("accept", "--run", d["run_id"], "--note", "closed", cwd=repo)
        self.assertEqual(acc.returncode, 0, acc.stderr)
        why_acc = self._why(d["run_id"], repo)
        self.assertEqual(why_acc["derived"]["flags"], [])
        self.assertEqual(why_acc["derived"]["acceptance"], "accepted")
        self.assertTrue(any("planner reply observed" in r and "follow-up" in r for r in why_acc["diagnosis"]["reasons"]))
        why_text = self.run_cli("why", d["run_id"], cwd=repo)
        self.assertIn("planner_replied", why_text.stdout)
        self.assertIn("planner reply observed", why_text.stdout)

    def test_dispatch_planner_may_be_closed_hint_recorded_not_blocking(self) -> None:
        from unittest import mock

        repo = _init_git_repo(self.root / "winchk")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "w.md"
        prompt.write_text("window check\n", encoding="utf-8")

        with mock.patch(
            "agentbus.commands.dispatch.codex_desktop_window_count", return_value=0
        ) as m_count:
            dry = self.invoke_main(
                "dispatch", "--to", "pull", "--from", "codex:tclosed", "--prompt-file", str(prompt),
                "--dry-run", cwd=repo, env_extra={"AGENTBUS_DISABLE_WINDOW_CHECK": None},
            )
            self.assertEqual(dry.returncode, 0, dry.stderr)
            dj = json.loads(dry.stdout)
            self.assertTrue(dj["planner_may_be_closed"])
            self.assertEqual(dj["planner_window_count"], 0)
            self.assertTrue(any("planner_may_be_closed" in w and "tclosed" in w for w in dj["warnings"]))
            self.assertIn("planner_may_be_closed", dry.stderr)
            self.assertIn("stay queued until you open thread tclosed", dry.stderr)
            self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

            disp = self.invoke_main(
                "dispatch", "--to", "pull", "--from", "codex:tclosed", "--prompt-file", str(prompt),
                cwd=repo, env_extra={"AGENTBUS_DISABLE_WINDOW_CHECK": None},
            )
            self.assertEqual(disp.returncode, 0, disp.stderr)
            o = json.loads(disp.stdout)
            self.assertTrue(o["planner_may_be_closed"])
            self.assertTrue(any("planner_may_be_closed" in w for w in o["warnings"]))
            why = self._why(o["run_id"], repo)
            rdev = [e for e in why["timeline"] if e["kind"] == "run_dispatched"][-1]
            self.assertTrue(rdev["data"]["planner_may_be_closed"])
            self.assertEqual(rdev["data"]["planner_thread_id"], "tclosed")
            self.assertTrue(why["derived"]["planner_may_be_closed"])
            self.assertTrue(m_count.called)

            # While the wake is pending, the flag + diagnosis tell the operator which thread to open.
            c = json.loads(self.run_cli("claim", "--run", o["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
            self.run_cli("done", "--token", c["attempt_token"], "--run", o["run_id"], "--status", "succeeded", cwd=repo)
            self.wait_for(lambda: len(self.read_wakes()) == 1)
            why_wait = self._why(o["run_id"], repo)
            self.assertEqual(why_wait["derived"]["flags"], ["WAITING_CONSUME", "PLANNER_MAY_BE_CLOSED"])
            self.assertTrue(any("planner_may_be_closed" in r and "tclosed" in r for r in why_wait["diagnosis"]["reasons"]))
            self.assertTrue(any("open codex thread tclosed" in a for a in why_wait["diagnosis"]["next_actions"]))

        # Open window (count > 0) -> no warning / false flag, dispatch still works.
        with mock.patch("agentbus.commands.dispatch.codex_desktop_window_count", return_value=2):
            disp_open = self.invoke_main(
                "dispatch", "--to", "pull", "--from", "codex:topen", "--prompt-file", str(prompt),
                "--dry-run", cwd=repo, env_extra={"AGENTBUS_DISABLE_WINDOW_CHECK": None},
            )
        self.assertEqual(disp_open.returncode, 0, disp_open.stderr)
        oj = json.loads(disp_open.stdout)
        self.assertFalse(oj["planner_may_be_closed"])
        self.assertEqual(oj["planner_window_count"], 2)
        self.assertNotIn("planner_may_be_closed", disp_open.stderr)

        # Detector parsing: integer stdout, process-not-found -> 0, non-macOS -> None.
        from agentbus.adapters import codex as codex_mod

        class _R:
            def __init__(self, rc, out="", err=""):
                self.returncode, self.stdout, self.stderr = rc, out, err

        with mock.patch.object(codex_mod.sys, "platform", "darwin"), mock.patch.object(
            codex_mod.subprocess, "run", return_value=_R(0, "3\n")
        ):
            self.assertEqual(codex_mod.codex_desktop_window_count(), 3)
        with mock.patch.object(codex_mod.sys, "platform", "darwin"), mock.patch.object(
            codex_mod.subprocess, "run", return_value=_R(1, "", "execution error: Can’t get process \"ChatGPT\". (-1728)")
        ):
            self.assertEqual(codex_mod.codex_desktop_window_count(), 0)
        with mock.patch.object(codex_mod.sys, "platform", "darwin"), mock.patch.object(
            codex_mod.subprocess, "run", return_value=_R(1, "", "other error")
        ):
            self.assertIsNone(codex_mod.codex_desktop_window_count())
        with mock.patch.object(codex_mod.sys, "platform", "linux"):
            self.assertIsNone(codex_mod.codex_desktop_window_count())

    def test_host_wake_accepted_is_dispatched_not_consumed_then_turn_started(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        repo = _init_git_repo(self.root / "hostwake")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("hostwake")
        assert proj is not None
        prompt = self.root / "hw.md"
        prompt.write_text("Host wake evidence\n", encoding="utf-8")
        state = {"turn_started": False}
        calls: dict[str, list] = {"baseline": [], "send": [], "check": []}

        def fake_baseline(sid, log=None):
            calls["baseline"].append(sid)
            return {"session_id": sid, "cursor": 10, "running": False, "active": True, "queue_len": 0, "captured_at": 1}

        def fake_send(sid, text, log=None):
            calls["send"].append((sid, text))
            return dsh_host.SendResult(True, "ok", "accepted", sid, diagnostics={"port": 12345})

        def fake_check(sid, baseline, log=None):
            calls["check"].append((sid, baseline))
            if state["turn_started"]:
                return {
                    "strong": True, "weak": False, "strength": "strong",
                    "evidence": "host_turn_started", "baseline_cursor": (baseline or {}).get("cursor"),
                    "cursor_now": 12, "running": True, "turn_start_seq": 12,
                }
            return {
                "strong": False, "weak": False, "strength": None,
                "evidence": "host_no_turn", "baseline_cursor": (baseline or {}).get("cursor"),
                "cursor_now": 10, "running": False, "turn_start_seq": None,
            }

        from agentbus import preflight as preflight_mod

        with mock.patch.object(preflight_mod, "SUPPORTED_CALLERS", ("codex", "dsh")), mock.patch.object(
            dsh_host, "capture_baseline", side_effect=fake_baseline
        ), mock.patch.object(
            dsh_host, "send_prompt", side_effect=fake_send
        ), mock.patch.object(dsh_host, "check_turn_started", side_effect=fake_check):
            disp = self.invoke_main(
                "dispatch", "--to", "pull", "--from", "dsh:session-hw", "--prompt-file", str(prompt), cwd=repo
            )
            self.assertEqual(disp.returncode, 0, disp.stderr)
            run_id = json.loads(disp.stdout)["run_id"]
            claim = self.invoke_main("claim", "--run", run_id, "--agent", "w", "--json", cwd=repo)
            self.assertEqual(claim.returncode, 0, claim.stderr)
            done = self.invoke_main(
                "done", "--token", json.loads(claim.stdout)["attempt_token"], "--run", run_id,
                "--status", "succeeded", "--summary", "host wake done", cwd=repo,
            )
            self.assertEqual(done.returncode, 0, done.stderr)
            dj = json.loads(done.stdout)
            flushed = dj["outbox_flushed"]
            self.assertEqual((flushed["dispatched"], flushed["consumed"], flushed["consumed_weak"]), (1, 0, 0))
            self.assertEqual(calls["baseline"], ["session-hw"])
            self.assertEqual(len(calls["send"]), 1)
            self.assertEqual(calls["send"][0][0], "session-hw")

            def why_json():
                res = self.invoke_main("why", run_id, "--json", cwd=repo)
                self.assertEqual(res.returncode, 0, res.stderr)
                return json.loads(res.stdout)

            # host accepted:true is only dispatched, NOT consumed.
            why1 = why_json()
            ob1 = why1["outbox"][0]
            self.assertEqual(ob1["status"], "dispatched")
            self.assertIsNone(ob1["consumed_at"])
            self.assertIsNone(ob1["wake_evidence"])
            self.assertEqual(why1["derived"]["flags"], ["WAITING_CONSUME"])
            self.assertIn("wake_dispatched", [e["kind"] for e in why1["timeline"]])
            self.assertNotIn("wake_consumed", [e["kind"] for e in why1["timeline"]])
            wd = [e for e in why1["timeline"] if e["kind"] == "wake_dispatched"][-1]
            self.assertEqual(wd["data"]["adapter_kind"], "dsh-host")
            self.assertTrue(wd["data"]["host_accepted"])
            self.assertEqual(wd["data"]["dispatch_evidence"], "host_accepted_not_consumed")
            self.assertEqual(wd["data"]["host_baseline"]["cursor"], 10)
            self.assertEqual(calls["check"][-1][1]["cursor"], 10)

            # Due with no new turn record -> WAKE_UNCONSUMED (retryable), still not consumed.
            due_at = ob1["consume_due_at"]
            rs = reap_project(proj, now=due_at + 1)
            self.assertEqual((rs["wake_unconsumed"], rs["wake_consumed"]), (1, 0))
            why2 = why_json()
            self.assertEqual(why2["outbox"][0]["status"], "unconsumed")
            self.assertEqual(why2["derived"]["flags"], ["WAKE_UNCONSUMED"])
            self.assertEqual(len(calls["send"]), 1)

            # Strong evidence: new turn/start record observed after baseline cursor -> consumed.
            state["turn_started"] = True
            why3 = why_json()
            ob3 = why3["outbox"][0]
            self.assertEqual(ob3["status"], "consumed")
            self.assertEqual(ob3["wake_evidence"], "host_turn_started")
            self.assertEqual(ob3["wake_evidence_strength"], "strong")
            self.assertIsInstance(ob3["consumed_at"], int)
            self.assertEqual(why3["derived"]["flags"], ["WAITING_PLANNER"])
            self.assertEqual(why3["derived"]["planner_due_at"], ob3["consumed_at"] + 600)
            cev = [e for e in why3["timeline"] if e["kind"] == "wake_consumed"][-1]
            self.assertEqual(cev["data"]["evidence"], "host_turn_started")
            self.assertEqual(cev["data"]["strength"], "strong")
            self.assertEqual(cev["data"]["adapter_kind"], "dsh-host")
            self.assertEqual(cev["data"]["previous_status"], "unconsumed")
            self.assertEqual(calls["check"][-1][1]["cursor"], 10)

    def test_dsh_host_turn_started_evidence_protocol(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        def ok(value):
            return dsh_host.SendResult(True, "ok", "ok", diagnostics={"port": 1, "value": value})

        # Baseline captures cursor from session/state.
        with mock.patch.object(dsh_host, "_call_rpc", return_value=ok({"cursor": 10, "running": False, "active": True, "queue": []})):
            b = dsh_host.capture_baseline("s1")
        self.assertEqual((b["cursor"], b["queue_len"], b["running"]), (10, 0, False))
        with mock.patch.object(dsh_host, "_call_rpc", return_value=dsh_host.SendResult(False, "not_running", "no app")):
            self.assertIsNone(dsh_host.capture_baseline("s1"))

        # No baseline / cursor not advanced -> no evidence.
        self.assertEqual(dsh_host.check_turn_started("s1", None)["evidence"], "host_baseline_missing")
        with mock.patch.object(
            dsh_host, "_call_rpc", return_value=ok({"cursor": 10, "running": True, "queue": []})
        ) as m_rpc:
            ev = dsh_host.check_turn_started("s1", {"cursor": 10})
        self.assertFalse(ev["strong"])
        self.assertEqual(ev["evidence"], "host_no_turn")
        self.assertEqual(m_rpc.call_count, 1)

        # Cursor advanced and durable turn/start after baseline -> strong host_turn_started.
        state = ok({"cursor": 14, "running": True, "queue": []})
        events_page = ok(
            {
                "cursor": 14,
                "hasMore": False,
                "records": [
                    {"type": "event", "event": {"type": "user/message", "seq": 9}},
                    {"type": "event", "event": {"type": "turn/start", "seq": 10}},
                    {"type": "event", "event": {"type": "agent/inbox/spliced", "seq": 11}},
                    {"type": "event", "event": {"type": "turn/start", "seq": 13}},
                    {"type": "event", "event": {"type": "assistant/message", "seq": 14}},
                ],
            }
        )
        with mock.patch.object(dsh_host, "_call_rpc", side_effect=[state, events_page]) as m_rpc:
            ev2 = dsh_host.check_turn_started("s1", {"cursor": 10})
        self.assertTrue(ev2["strong"])
        self.assertEqual(ev2["evidence"], "host_turn_started")
        self.assertEqual(ev2["strength"], "strong")
        self.assertEqual(ev2["turn_start_seq"], 13)
        self.assertEqual(m_rpc.call_args_list[0][0][0], "session/state")
        self.assertEqual(m_rpc.call_args_list[1][0][0], "session/events")
        self.assertEqual(m_rpc.call_args_list[1][0][1]["request"]["throughSeq"], 14)

        # Cursor advanced but only an older turn/start (<= baseline) -> NOT evidence.
        old_page = ok(
            {
                "cursor": 14,
                "hasMore": False,
                "records": [{"type": "event", "event": {"type": "turn/start", "seq": 7}}],
            }
        )
        with mock.patch.object(dsh_host, "_call_rpc", side_effect=[state, old_page]):
            ev3 = dsh_host.check_turn_started("s1", {"cursor": 10})
        self.assertFalse(ev3["strong"])
        self.assertEqual(ev3["evidence"], "host_no_turn_start")

    def test_migration_repairs_unlabeled_consumed_rows(self) -> None:
        repo = _init_git_repo(self.root / "repair")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        db_path = self.home / "projects" / "repair" / "bus.sqlite"
        con = sqlite3.connect(str(db_path))
        rows = [
            ("wake-w1", "legacy-sent-event", "consumed", 1_700_000_010, 1_700_000_010, 90),
            ("wake-w2", "weak-evidence", "consumed", 1_700_000_020, 1_700_000_020, 90),
            ("wake-w3", "host-accepted", "consumed", 1_700_000_030, 1_700_000_030, 90),
            ("wake-w4", "strong-evidence", "consumed", 1_700_000_040, 1_700_000_040, 90),
            ("wake-w5", "still-sent", "sent", 1_700_000_050, 1_700_000_050, 40),
        ]
        for wake_id, label, status, dispatched_at, consumed_at, due_off in rows:
            con.execute(
                """
                INSERT INTO outbox(wake_id, run_id, attempt_id, event_type, target_agent, target_session_id,
                  payload_json, status, attempts, max_attempts, next_retry_at, created_at, sent_at,
                  wake_dispatched_at, consume_due_at, consumed_at)
                VALUES (?, ?, ?, 'wake_planner', 'codex', 't', '{}', ?, 1, 5, ?, ?, ?, ?, ?, ?)
                """,
                (
                    wake_id, f"run-{label}", f"att-{label}", status, dispatched_at, dispatched_at,
                    dispatched_at, dispatched_at, dispatched_at + due_off, consumed_at,
                ),
            )
            if label == "legacy-sent-event":
                con.execute(
                    "INSERT INTO events(run_id, attempt_id, ts, actor, kind, data_json) VALUES (?,?,?,?,?,?)",
                    (f"run-{label}", f"att-{label}", dispatched_at, "wake", "outbox_sent", json.dumps({"wake_id": wake_id})),
                )
            elif label == "weak-evidence":
                con.execute(
                    "INSERT INTO events(run_id, attempt_id, ts, actor, kind, data_json) VALUES (?,?,?,?,?,?)",
                    (f"run-{label}", f"att-{label}", dispatched_at, "wake", "wake_consumed",
                     json.dumps({"wake_id": wake_id, "evidence": "queue_row_gone"})),
                )
            elif label == "host-accepted":
                con.execute(
                    "INSERT INTO events(run_id, attempt_id, ts, actor, kind, data_json) VALUES (?,?,?,?,?,?)",
                    (f"run-{label}", f"att-{label}", dispatched_at, "wake", "wake_consumed",
                     json.dumps({"wake_id": wake_id, "evidence": "host_accepted"})),
                )
            elif label == "strong-evidence":
                con.execute(
                    "INSERT INTO events(run_id, attempt_id, ts, actor, kind, data_json) VALUES (?,?,?,?,?,?)",
                    (f"run-{label}", f"att-{label}", dispatched_at, "wake", "wake_consumed",
                     json.dumps({"wake_id": wake_id, "evidence": "rollout_advanced"})),
                )
        con.commit()
        con.close()

        conn = connect_bus("repair")
        got = {r["wake_id"]: dict(r) for r in conn.execute("SELECT * FROM outbox").fetchall()}
        conn.close()
        self.assertEqual(got["wake-w1"]["status"], "consumed_legacy_unknown")
        self.assertEqual(got["wake-w1"]["wake_evidence"], "legacy_sent_unmeasured")
        self.assertEqual(got["wake-w1"]["wake_evidence_strength"], "unknown")
        self.assertIsNone(got["wake-w1"]["consumed_at"])
        self.assertEqual(got["wake-w2"]["status"], "consumed_weak")
        self.assertEqual(got["wake-w2"]["wake_evidence"], "queue_row_gone")
        self.assertEqual(got["wake-w2"]["wake_evidence_strength"], "weak")
        self.assertIsNone(got["wake-w2"]["consumed_at"])
        self.assertEqual(got["wake-w3"]["status"], "dispatched")
        self.assertIsNone(got["wake-w3"]["consumed_at"])
        self.assertIsNone(got["wake-w3"]["wake_evidence"])
        self.assertEqual(got["wake-w3"]["next_retry_at"], 1_700_000_030 + 90)
        self.assertEqual(got["wake-w4"]["status"], "consumed")
        self.assertEqual(got["wake-w4"]["wake_evidence"], "rollout_advanced")
        self.assertEqual(got["wake-w4"]["wake_evidence_strength"], "strong")
        self.assertEqual(got["wake-w4"]["wake_evidence_at"], 1_700_000_040)
        self.assertEqual(got["wake-w5"]["status"], "consumed_legacy_unknown")
        self.assertEqual(got["wake-w5"]["wake_evidence"], "legacy_sent_unmeasured")
        self.assertIsNone(got["wake-w5"]["consumed_at"])

        # Idempotent on re-open.
        conn = connect_bus("repair")
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM outbox WHERE status='consumed_legacy_unknown'").fetchone()[0], 2)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM outbox WHERE status='consumed' AND wake_evidence='rollout_advanced'").fetchone()[0], 1)
        conn.close()

    def test_init_install_agent_rules_idempotent_update_and_doctor_check(self) -> None:
        from agentbus.agent_rules import BLOCK, BEGIN_MARK, END_MARK, install_agent_rules

        repo = _init_git_repo(self.root / "rules")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        rules_path = repo / "AGENTS.md"
        self.assertFalse(rules_path.exists())
        doc = json.loads(self.run_cli("doctor", "--json", cwd=repo).stdout)
        checks = {(c["area"], c["name"]): c for c in doc["checks"]}
        self.assertEqual(checks[("agents", "rules")]["status"], "warn")
        self.assertIn("agentbus init --install-agent-rules", checks[("agents", "rules")]["fix"])
        self.assertFalse(checks[("agents", "rules")]["data"]["present"])

        # Content budget: <= 8 lines, marker block, no --from in the template.
        self.assertLessEqual(len(BLOCK.splitlines()), 8)
        self.assertNotIn("--from", BLOCK)
        self.assertTrue(BLOCK.startswith(BEGIN_MARK) and BLOCK.endswith(END_MARK))

        first = self.run_cli("init", "--install-agent-rules", cwd=repo)
        self.assertEqual(first.returncode, 0, first.stderr)
        rj = json.loads(first.stdout)["agent_rules"]
        self.assertEqual((rj["status"], Path(rj["path"]), rj["lines"]), ("created", rules_path.resolve(), len(BLOCK.splitlines())))
        text1 = rules_path.read_text(encoding="utf-8")
        self.assertEqual(text1.count(BEGIN_MARK), 1)
        self.assertEqual(text1.count(END_MARK), 1)
        self.assertIn("agentbus dispatch --to <agent> --prompt-file task.md", text1)
        self.assertIn("agentbus dsh-options --json", text1)
        self.assertIn("Never run `agentbus ls --watch`", text1)
        self.assertNotIn("--from", text1)

        # Second run is a no-op; block is not duplicated.
        second = self.run_cli("init", "--install-agent-rules", cwd=repo)
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(json.loads(second.stdout)["agent_rules"]["status"], "unchanged")
        self.assertEqual(rules_path.read_text(encoding="utf-8"), text1)

        # Existing surrounding content is preserved; a stale block updates in place.
        stale = text1.replace("Never run `agentbus ls --watch` from an agent (it blocks your turn); humans only.", "stale rule")
        rules_path.write_text("# Project rules\n\n" + stale.rstrip() + "\n\n## After\nkeep me\n", encoding="utf-8")
        updated = self.run_cli("init", "--install-agent-rules", cwd=repo)
        self.assertEqual(updated.returncode, 0, updated.stderr)
        self.assertEqual(json.loads(updated.stdout)["agent_rules"]["status"], "updated")
        text2 = rules_path.read_text(encoding="utf-8")
        self.assertTrue(text2.startswith("# Project rules\n\n" + BEGIN_MARK))
        self.assertTrue(text2.endswith("## After\nkeep me\n"))
        self.assertEqual(text2.count(BEGIN_MARK), 1)
        self.assertEqual(text2.count(END_MARK), 1)
        self.assertNotIn("stale rule", text2)
        self.assertIn("Never run `agentbus ls --watch`", text2)

        # Appends to an existing AGENTS.md without a block; preserves original content.
        other = _init_git_repo(self.root / "rules2")
        self.assertEqual(self.run_cli("init", "--install-agent-rules", cwd=other).returncode, 0)
        other_rules = other / "AGENTS.md"
        other_rules.write_text("# Existing\n\n- keep this\n", encoding="utf-8")
        res = self.run_cli("init", "--install-agent-rules", cwd=other)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(json.loads(res.stdout)["agent_rules"]["status"], "updated")
        out = other_rules.read_text(encoding="utf-8")
        self.assertTrue(out.startswith("# Existing\n\n- keep this\n\n" + BEGIN_MARK))
        self.assertEqual(out.count(BEGIN_MARK), 1)

        # Doctor sees the block and returns OK with no fix.
        doc2 = json.loads(self.run_cli("doctor", "--json", cwd=repo).stdout)
        checks2 = {(c["area"], c["name"]): c for c in doc2["checks"]}
        self.assertEqual(checks2[("agents", "rules")]["status"], "ok")
        self.assertIsNone(checks2[("agents", "rules")]["fix"])
        self.assertTrue(checks2[("agents", "rules")]["data"]["present"])
        self.assertEqual(doc2["summary"]["fail"], 0)

        # Malformed partial markers fail closed instead of duplicating.
        bad = self.root / "rules-bad"
        bad.mkdir()
        (bad / "AGENTS.md").write_text(f"x\n{BEGIN_MARK}\nx\n", encoding="utf-8")
        with self.assertRaises(ValueError):
            install_agent_rules(bad)

    def test_ls_watch_interval_renderer_highlights_and_snapshot_no_redraw(self) -> None:
        from types import SimpleNamespace
        from unittest import mock
        import io
        from agentbus.commands import ls as ls_mod

        self.assertEqual(ls_mod._parse_interval("3"), 3.0)
        self.assertEqual(ls_mod._parse_interval("3s"), 3.0)
        self.assertEqual(ls_mod._parse_interval("500ms"), 0.5)
        self.assertEqual(ls_mod._parse_interval("0.25"), 0.25)
        for bad in ("0", "-1", "abc", "nan", "inf", ""):
            with self.assertRaises(ValueError):
                ls_mod._parse_interval(bad)

        def item(flags: list[str]) -> dict:
            return {
                "project_id": "p", "run_id": "p-0001", "attempt_id": "p-0001-a1",
                "target": "dsh", "state": "succeeded", "flags": flags, "summary": "ok", "acceptance": "unaccepted",
            }

        urgent = ["WAKE_UNCONSUMED", "STALLED", "DEAD_OUTBOX", "MANUAL_WAKE", "PLANNER_MAY_BE_CLOSED"]
        for flag in urgent:
            rendered = ls_mod._render_ls_rows([item([flag])], color=True)
            self.assertIn(f"\x1b[31m{flag}\x1b[0m", rendered)
            self.assertNotIn("\x1b[", ls_mod._render_ls_rows([item([flag])], color=False))
        for flag in ("WAITING_PLANNER", "WAITING_CONSUME", "OUTBOX_PENDING", "WAKE_CONSUMED_WEAK"):
            rendered = ls_mod._render_ls_rows([item(["WAKE_UNCONSUMED", flag])], color=True)
            self.assertIn(f"\x1b[31mWAKE_UNCONSUMED\x1b[0m", rendered)
            self.assertNotIn(f"\x1b[31m{flag}\x1b[0m", rendered)
        self.assertEqual(ls_mod._render_ls_rows([]), "(no runs)")
        frame = ls_mod._watch_frame([item(["WAITING_PLANNER"])], now=0, interval=3.0, all_projects=False)
        self.assertTrue(frame.startswith("\x1b[2J\x1b[H"))
        self.assertIn("interval=3s", frame)
        self.assertIn("current project", frame)
        self.assertIn("read-only, Ctrl-C to quit", frame)
        self.assertNotIn("\x1b[31m", frame)
        self.assertIn("all projects", ls_mod._watch_frame([], now=0, interval=0.5, all_projects=True))

        # Same snapshot on consecutive ticks -> only the first frame is emitted (hash dedup).
        out = io.StringIO()
        args = SimpleNamespace(watch=True, json=False, all=False, interval=3.0, force=False, project=None)
        dummy_db = self.home / "projects" / "p" / "bus.sqlite"
        dummy_db.parent.mkdir(parents=True, exist_ok=True)
        dummy_db.write_bytes(b"")
        fake_conn = mock.MagicMock()
        with mock.patch.object(ls_mod, "_readonly_projects", return_value=["p"]), mock.patch.object(
            ls_mod, "_connect_watch", return_value=fake_conn
        ), mock.patch.object(
            ls_mod, "_collect_project_rows", return_value=[item(["WAITING_PLANNER"])]
        ), mock.patch.object(ls_mod.time, "time", return_value=1_700_000_000), mock.patch.object(
            ls_mod.time, "sleep", side_effect=[None, KeyboardInterrupt]
        ), mock.patch.object(ls_mod.sys, "stdout", out):
            rc = ls_mod._run_ls_watch(args, 3.0)
        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue().count("\x1b[2J\x1b[H"), 1)
        self.assertIn("read-only, Ctrl-C to quit", out.getvalue())
        fake_conn.close.assert_called_once()

    def test_ls_watch_cli_refusals_ndjson_readonly_and_ctrl_c(self) -> None:
        import signal
        from unittest import mock
        from agentbus.commands import ls as ls_mod

        repo = _init_git_repo(self.root / "watch")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        proj = get_project("watch")
        assert proj is not None
        prompt = self.root / "watch.md"
        prompt.write_text("Watch test\n", encoding="utf-8")
        d = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:twatch", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        done = self.run_cli("done", "--token", c["attempt_token"], "--run", d["run_id"], "--status", "succeeded", "--summary", "watch done", cwd=repo)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        # Force the outbox row to be due with the queue row still present: a normal ls/drain
        # would now reconcile it to unconsumed + notify. Watch must not touch anything.
        conn = connect_bus("watch")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("UPDATE outbox SET consume_due_at = ? WHERE run_id = ?", (int(time.time()) - 5, d["run_id"]))
        conn.execute("COMMIT")
        before_outbox = [dict(r) for r in conn.execute("SELECT * FROM outbox ORDER BY id").fetchall()]
        before_events = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        conn.close()

        # Non-TTY without --json refuses and points at plain ls.
        non_tty = self.run_cli("ls", "--watch", cwd=repo)
        self.assertEqual(non_tty.returncode, 2)
        self.assertIn("requires a TTY", non_tty.stderr)
        self.assertIn("plain `agentbus ls`", non_tty.stderr)
        # Non-TTY with --json is allowed; invalid interval still fails cleanly.
        bad_int = self.run_cli("ls", "--watch", "--json", "--interval", "nope", cwd=repo)
        self.assertEqual(bad_int.returncode, 2)
        self.assertIn("invalid --interval", bad_int.stderr)

        # Agent environment refuses even with --json; both CODEX_THREAD_ID and CODEX_SESSION_ID.
        for key in ("CODEX_THREAD_ID", "CODEX_SESSION_ID"):
            refused = self.run_cli("ls", "--watch", "--json", cwd=repo, env_extra={key: "agent-session"})
            self.assertEqual(refused.returncode, 2)
            self.assertIn("for humans", refused.stderr)
            self.assertIn("plain `agentbus ls`", refused.stderr)

        # Fake osascript logger proves no notification is sent by watch.
        notify_log = self.root / "notify_calls.log"
        fake_osascript = self.bin_dir / "osascript"
        fake_osascript.write_text(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> " + json.dumps(str(notify_log)) + "\n",
            encoding="utf-8",
        )
        fake_osascript.chmod(0o755)

        db_path = self.home / "projects" / "watch" / "bus.sqlite"

        def logical_state() -> dict[str, list[dict]]:
            c = ls_mod._connect_watch(db_path)
            try:
                return {
                    t: [dict(r) for r in c.execute(f"SELECT * FROM {t} ORDER BY 1").fetchall()]
                    for t in ("runs", "attempts", "events", "outbox")
                }
            finally:
                c.close()

        state_before = logical_state()
        env = dict(self.env)
        env["AGENTBUS_NO_NOTIFY"] = "0"
        p = subprocess.Popen(
            [sys.executable, "-m", "agentbus", "ls", "--watch", "--json", "--interval", "100ms"],
            cwd=str(repo), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        )
        lines: list[str] = []
        try:
            first = p.stdout.readline()
            second = p.stdout.readline()
            lines = [first, second]
            self.assertTrue(first.strip() and second.strip(), "watch --json produced no NDJSON ticks")
            p.send_signal(signal.SIGINT)
            out_rest, err = p.communicate(timeout=8)
            lines.extend([ln for ln in out_rest.splitlines() if ln.strip()])
        finally:
            if p.poll() is None:
                p.kill(); p.wait()
        self.assertEqual(p.returncode, 0, err)
        self.assertEqual(err.strip(), "")
        parsed = [json.loads(ln) for ln in lines]
        self.assertGreaterEqual(len(parsed), 2)
        for obj in parsed:
            self.assertTrue(obj["ok"])
            self.assertTrue(obj["read_only"])
            self.assertEqual(obj["interval_s"], 0.1)
            self.assertIn("WAKE_UNCONSUMED", obj["runs"][0]["flags"])
        # Read-only proof: logical state unchanged (file bytes may change via WAL checkpoints).
        self.assertEqual(logical_state(), state_before)
        conn = connect_bus("watch")
        self.assertEqual([dict(r) for r in conn.execute("SELECT * FROM outbox ORDER BY id").fetchall()], before_outbox)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM events").fetchone()[0], before_events)
        self.assertEqual(conn.execute("SELECT status FROM outbox").fetchone()["status"], "dispatched")
        conn.close()
        self.assertFalse(notify_log.exists(), "watch must not trigger notifications")

        # --all works in NDJSON mode across projects.
        p_all = subprocess.Popen(
            [sys.executable, "-m", "agentbus", "ls", "--watch", "--json", "--all", "--interval", "100ms"],
            cwd=str(repo), env=self.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        )
        try:
            line = p_all.stdout.readline()
            self.assertTrue(line.strip())
            p_all.send_signal(signal.SIGINT)
            p_all.communicate(timeout=8)
        finally:
            if p_all.poll() is None:
                p_all.kill(); p_all.wait()
        self.assertEqual(p_all.returncode, 0)
        all_obj = json.loads(line)
        self.assertTrue(all_obj["all"])
        self.assertEqual([r["run_id"] for r in all_obj["runs"]], [d["run_id"]])

        # Interactive TTY frame + Ctrl-C: exit 0, cursor restored, no traceback / leftover ANSI state.
        import pty
        master, slave = pty.openpty()
        pty_proc = subprocess.Popen(
            [sys.executable, "-m", "agentbus", "ls", "--watch", "--interval", "200ms"],
            cwd=str(repo), env=self.env, stdin=slave, stdout=slave, stderr=slave, close_fds=True,
        )
        os.close(slave)
        data = b""
        try:
            deadline = time.time() + 5
            while b"read-only, Ctrl-C to quit" not in data and time.time() < deadline:
                import select
                r, _, _ = select.select([master], [], [], 0.2)
                if r:
                    data += os.read(master, 4096)
            pty_proc.send_signal(signal.SIGINT)
            deadline = time.time() + 5
            while time.time() < deadline:
                r, _, _ = select.select([master], [], [], 0.05)
                if r:
                    try:
                        chunk = os.read(master, 4096)
                    except OSError:
                        break
                    if not chunk:
                        break
                    data += chunk
                elif pty_proc.poll() is not None:
                    break
            pty_proc.wait(timeout=5)
        finally:
            os.close(master)
            if pty_proc.poll() is None:
                pty_proc.kill(); pty_proc.wait()
        text = data.decode("utf-8", errors="replace")
        self.assertEqual(pty_proc.returncode, 0)
        self.assertIn("\x1b[2J\x1b[H", text)
        self.assertIn("agentbus ls --watch", text)
        self.assertIn("interval=0.2s", text)
        self.assertIn("read-only, Ctrl-C to quit", text)
        self.assertIn("\x1b[?25h", text)  # cursor restored
        self.assertNotIn("Traceback", text)
        self.assertIn("\x1b[31mWAKE_UNCONSUMED\x1b[0m", text)  # urgent flag highlighted

    def test_ls_watch_connection_query_only_and_source_has_no_immutable(self) -> None:
        from agentbus.commands import ls as ls_mod

        repo = _init_git_repo(self.root / "watchconn")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        db_path = self.home / "projects" / "watchconn" / "bus.sqlite"
        conn = ls_mod._connect_watch(db_path)
        try:
            self.assertIsNone(conn.isolation_level)  # autocommit
            self.assertEqual(conn.execute("PRAGMA query_only").fetchone()[0], 1)
            self.assertEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 500)
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("INSERT INTO counters(name, value) VALUES ('x', 1)")
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("CREATE TABLE nope(x)")
        finally:
            conn.close()

        # Source-level guard (the literal is assembled so this test itself does not trip the gate).
        needle = ("immut" + "able" + "=").encode()
        hits = []
        for p in REPO_ROOT.rglob("*"):
            if not p.is_file() or any(part in (".git", "__pycache__", "build", ".venv") for part in p.parts):
                continue
            try:
                raw = p.read_bytes()
            except OSError:
                continue
            if b"\x00" in raw:
                continue
            if needle in raw:
                hits.append(str(p.relative_to(REPO_ROOT)))
        self.assertEqual(hits, [])

    def test_ls_watch_busy_tick_skipped_and_next_tick_recovers(self) -> None:
        from types import SimpleNamespace
        from unittest import mock
        import io
        from agentbus.commands import ls as ls_mod

        repo = _init_git_repo(self.root / "watchbusy")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "wb.md"
        prompt.write_text("busy\n", encoding="utf-8")
        d = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tb", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        db_path = self.home / "projects" / "watchbusy" / "bus.sqlite"
        setup = sqlite3.connect(str(db_path))
        setup.execute("PRAGMA journal_mode=DELETE")
        setup.close()
        # In rollback-journal mode an EXCLUSIVE write transaction blocks readers after busy_timeout.
        blocker = sqlite3.connect(str(db_path), isolation_level=None, timeout=0.5)
        out = io.StringIO()
        calls = {"n": 0}
        args = SimpleNamespace(watch=True, json=False, all=False, interval=3.0, force=False, project=None)

        def fake_sleep(_interval: float) -> None:
            calls["n"] += 1
            if calls["n"] == 1:
                blocker.execute("BEGIN EXCLUSIVE")
                blocker.execute("UPDATE runs SET state = 'failed' WHERE run_id = ?", (d["run_id"],))
            elif calls["n"] == 2:
                blocker.execute("ROLLBACK")
                writer = sqlite3.connect(str(db_path), timeout=5.0)
                try:
                    writer.execute("UPDATE runs SET state = 'failed' WHERE run_id = ?", (d["run_id"],))
                    writer.commit()
                finally:
                    writer.close()
            else:
                raise KeyboardInterrupt

        t0 = time.time()
        try:
            with mock.patch.object(ls_mod, "_readonly_projects", return_value=["watchbusy"]), mock.patch.object(
                ls_mod.time, "sleep", side_effect=fake_sleep
            ), mock.patch.object(ls_mod.sys, "stdout", out):
                rc = ls_mod._run_ls_watch(args, 3.0)
        finally:
            try:
                blocker.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            blocker.close()
        self.assertEqual(rc, 0)
        self.assertEqual(calls["n"], 3)
        self.assertLess(time.time() - t0, 3.0)  # ~500ms busy wait, not 5s
        text = out.getvalue()
        frames = text.split("\x1b[2J\x1b[H")[1:]
        # Tick 1 drew "queued"; tick 2 was locked and skipped (previous frame kept); tick 3 redrew "failed".
        self.assertEqual(len(frames), 2)
        self.assertIn("queued", frames[0])
        self.assertIn("failed", frames[1])
        self.assertNotIn("database is locked", text)
        self.assertNotIn("Traceback", text)

    def test_ls_watch_concurrent_writes_visible_without_corruption(self) -> None:
        import signal
        import threading

        repo = _init_git_repo(self.root / "watchconc")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "wc.md"
        prompt.write_text("concurrent\n", encoding="utf-8")
        d1 = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tc1", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        db_path = self.home / "projects" / "watchconc" / "bus.sqlite"
        p = subprocess.Popen(
            [sys.executable, "-m", "agentbus", "ls", "--watch", "--json", "--interval", "50ms"],
            cwd=str(repo), env=self.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True,
        )
        lines: list[str] = []
        stop = threading.Event()
        writer_errors: list[str] = []

        def read_obj() -> dict:
            line = p.stdout.readline()
            if not line.strip():
                self.fail(f"watch exited early rc={p.poll()} stderr={p.stderr.read()!r}")
            lines.append(line)
            return json.loads(line)

        th: threading.Thread | None = None
        try:
            first = read_obj()
            self.assertIn(d1["run_id"], [r["run_id"] for r in first["runs"]])

            def writer() -> None:
                con = sqlite3.connect(str(db_path), timeout=5.0)
                try:
                    for _ in range(200):
                        con.execute("BEGIN IMMEDIATE")
                        con.execute(
                            "UPDATE runs SET updated_at = updated_at + 1 WHERE run_id = ?", (d1["run_id"],)
                        )
                        con.commit()
                        if stop.is_set():
                            break
                        time.sleep(0.005)
                except Exception as exc:  # pragma: no cover - assertion below reports it
                    writer_errors.append(repr(exc))
                finally:
                    con.close()

            th = threading.Thread(target=writer, daemon=True)
            th.start()
            for _ in range(2):
                read_obj()
            d2 = self.run_cli(
                "dispatch", "--to", "pull", "--from", "codex:tc2", "--prompt-file", str(prompt), cwd=repo
            )
            self.assertEqual(d2.returncode, 0, d2.stderr)
            new_run = json.loads(d2.stdout)["run_id"]
            seen = False
            for _ in range(60):
                obj = read_obj()
                if new_run in [r["run_id"] for r in obj["runs"]]:
                    seen = True
                    break
            self.assertTrue(seen, "new run was not visible within finite watch ticks")
            stop.set()
            th.join(timeout=5)
            self.assertEqual(writer_errors, [])
            p.send_signal(signal.SIGINT)
            rest, err = p.communicate(timeout=8)
            lines.extend(ln for ln in rest.splitlines() if ln.strip())
        finally:
            stop.set()
            if th is not None:
                th.join(timeout=2)
            if p.poll() is None:
                p.kill()
                p.wait()
        self.assertEqual(p.returncode, 0, err)
        blob = "\n".join(lines) + "\n" + err
        self.assertNotIn("malformed", blob.lower())
        self.assertNotIn("corrupt", blob.lower())
        self.assertNotIn("Traceback", blob)
        objs = [json.loads(ln) for ln in lines]
        self.assertTrue(all(o["ok"] and o["read_only"] for o in objs))
        self.assertTrue(any(new_run in [r["run_id"] for r in o["runs"]] for o in objs))
        con = sqlite3.connect(str(db_path))
        try:
            self.assertEqual(con.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        finally:
            con.close()
        print(f"concurrent watch test: ticks={len(objs)} new_run={new_run} saw_new=True stale=False corrupt_scan=clean integrity=ok stderr_empty={err == ''!r}")

    def test_i18n_table_defaults_fallback_and_static_messages(self) -> None:
        from agentbus import i18n
        from agentbus.commands import ls as ls_mod

        self.assertTrue(i18n.STRINGS)
        import string as _string

        for key, entry in i18n.STRINGS.items():
            self.assertEqual(set(entry), {"en", "zh"}, key)
            self.assertTrue(entry["en"], key)
            self.assertTrue(entry["zh"], key)
            fields = {}
            for lang_code in ("en", "zh"):
                fields[lang_code] = {
                    f.split(".", 1)[0].split("[", 1)[0]
                    for _, f, _, _ in _string.Formatter().parse(entry[lang_code])
                    if f is not None
                }
            self.assertEqual(fields["en"], fields["zh"], key)
        saved = os.environ.pop("AGENTBUS_LANG", None)
        try:
            self.assertEqual(i18n.current_lang(), "en")
            en_title = i18n.t("notify.wake_unconsumed.title", project="demo")
            self.assertEqual(en_title, "agentbus [demo] WAKE_UNCONSUMED")
            os.environ["AGENTBUS_LANG"] = "zh"
            self.assertEqual(i18n.current_lang(), "zh")
            zh_title = i18n.t("notify.wake_unconsumed.title", project="demo")
            self.assertIn("唤醒", zh_title)
            self.assertNotEqual(en_title, zh_title)
            frame_zh = ls_mod._watch_frame([], now=0, interval=3.0, all_projects=True)
            self.assertIn("只读，按 Ctrl-C 退出", frame_zh)
            self.assertIn("所有项目", frame_zh)
            os.environ["AGENTBUS_LANG"] = "fr"
            self.assertEqual(i18n.current_lang(), "en")
            self.assertEqual(i18n.t("notify.wake_unconsumed.title", project="demo"), en_title)
            self.assertEqual(i18n.t("notify.wake_unconsumed.title", lang="xx", project="demo"), en_title)
        finally:
            os.environ.pop("AGENTBUS_LANG", None)
            if saved is not None:
                os.environ["AGENTBUS_LANG"] = saved

    def test_i18n_zh_why_and_notifications_but_json_and_wake_payload_unchanged(self) -> None:
        from unittest import mock
        from agentbus.store import build_wake_payload
        from agentbus.wake import format_wake_message

        repo = _init_git_repo(self.root / "langproj")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "lang.md"
        prompt.write_text("Language test\n", encoding="utf-8")
        d = json.loads(
            self.run_cli("dispatch", "--to", "pull", "--from", "codex:tlang", "--prompt-file", str(prompt), cwd=repo).stdout
        )
        c = json.loads(self.run_cli("claim", "--run", d["run_id"], "--agent", "w", "--json", cwd=repo).stdout)
        done = self.run_cli(
            "done", "--token", c["attempt_token"], "--run", d["run_id"], "--status", "succeeded",
            "--summary", "lang done", cwd=repo,
        )
        self.assertEqual(done.returncode, 0, done.stderr)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.consume_queued_wakes()
        self.assertEqual(self.run_cli("accept", "--run", d["run_id"], "--note", "ok", cwd=repo).returncode, 0)

        en_why = self.run_cli("why", d["run_id"], cwd=repo, env_extra={"AGENTBUS_LANG": "en"})
        zh_why = self.run_cli("why", d["run_id"], cwd=repo, env_extra={"AGENTBUS_LANG": "zh"})
        self.assertEqual(en_why.returncode, 0, en_why.stderr)
        self.assertEqual(zh_why.returncode, 0, zh_why.stderr)
        self.assertIn("was accepted by the planner", en_why.stdout)
        self.assertIn("结果已被规划者验收", zh_why.stdout)
        self.assertIn("已结束", zh_why.stdout)
        self.assertNotIn("结果已被规划者验收", en_why.stdout)

        def why_json(lang: str) -> str:
            with mock.patch.object(__import__("time"), "time", return_value=1_700_000_000):
                res = self.invoke_main(
                    "why", d["run_id"], "--json", cwd=repo,
                    env_extra={"AGENTBUS_LANG": lang, "AGENTBUS_NO_NOTIFY": "1"},
                )
            self.assertEqual(res.returncode, 0, res.stderr)
            return res.stdout

        js_en, js_zh = why_json("en"), why_json("zh")
        self.assertEqual(js_en, js_zh)
        parsed = json.loads(js_zh)
        self.assertTrue(any("was accepted by the planner" in r for r in parsed["diagnosis"]["reasons"]))
        self.assertFalse(any("结果已被规划者验收" in r for r in parsed["diagnosis"]["reasons"]))
        # ls --json is also independent of language.
        ls_en = self.run_cli("ls", "--json", cwd=repo, env_extra={"AGENTBUS_LANG": "en"}).stdout
        ls_zh = self.run_cli("ls", "--json", cwd=repo, env_extra={"AGENTBUS_LANG": "zh"}).stdout
        self.assertEqual(ls_en, ls_zh)

        # Wake payload + rendered wake message are byte-identical across languages.
        run_row = {"run_id": "p-0001", "target_agent": "dsh", "auto_retries_used": 0, "max_auto_retries": 1}
        att_row = {
            "attempt_id": "p-0001-a1", "attempt_no": 1, "start_head_sha": "abc", "end_head_sha": "def",
            "start_dirty_count": 0, "end_dirty_count": 1,
        }

        def wake_text(lang: str) -> tuple[str, str]:
            saved = os.environ.get("AGENTBUS_LANG")
            os.environ["AGENTBUS_LANG"] = lang
            try:
                payload = build_wake_payload(
                    wake_id="wake-fixed", project_id="p", run_row=run_row, attempt_row=att_row,
                    status="succeeded", failure_class=None, retryable=False, summary="s",
                    commit_sha=None, evidence_path=None,
                )
                return json.dumps(payload, sort_keys=True, ensure_ascii=False), format_wake_message(payload)
            finally:
                if saved is None:
                    os.environ.pop("AGENTBUS_LANG", None)
                else:
                    os.environ["AGENTBUS_LANG"] = saved

        self.assertEqual(wake_text("en"), wake_text("zh"))

        # Actual notification call path (pull dispatch) localizes title/body under zh.
        repo2 = _init_git_repo(self.root / "langnotif")
        self.assertEqual(self.run_cli("init", cwd=repo2).returncode, 0)
        with mock.patch("agentbus.commands.dispatch.notify") as m_notify:
            res = self.invoke_main(
                "dispatch", "--to", "pull", "--from", "codex:tn", "--prompt-file", str(prompt), cwd=repo2,
                env_extra={"AGENTBUS_LANG": "zh"},
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            m_notify.assert_called_once()
            title, body = m_notify.call_args[0]
            self.assertIn("新的 pull 任务", title)
            self.assertIn("已排队", body)
            self.assertIn("agentbus claim --project langnotif", body)

    def test_dsh_spawn_model_override_writes_per_attempt_patch(self) -> None:
        repo = _init_git_repo(self.root / "spawnmodel")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "sm.md"
        prompt.write_text("Model override test\n", encoding="utf-8")
        self.dsh_mode_file.write_text("missing_cred", encoding="utf-8")
        res = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--model", "qwen-server/qwen4-iq3xxs",
            "--reasoning-effort", "xhigh", "--from", "codex:tsm", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(res.returncode, 0, res.stderr)
        out = json.loads(res.stdout)
        self.assertEqual((out["target_model"], out["target_reasoning_effort"]), ("qwen-server/qwen4-iq3xxs", "xhigh"))
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        cmd_log = json.loads(
            (self.home / "projects" / "spawnmodel" / "logs" / f"{out['attempt_id']}.cmd.json").read_text()
        )
        self.assertEqual((cmd_log["target_model"], cmd_log["reasoning_effort"]), ("qwen-server/qwen4-iq3xxs", "xhigh"))
        patch_text = Path(cmd_log["model_patch"]).read_text(encoding="utf-8")
        self.assertIn('provider: "qwen-server"', patch_text)
        self.assertIn('model: "qwen4-iq3xxs"', patch_text)
        self.assertIn('reasoningEffort: "xhigh"', patch_text)
        self.assertEqual(cmd_log["cmd"][cmd_log["cmd"].index("--patch") + 1], cmd_log["model_patch"])

    def test_host_dispatch_invalid_session_and_model_fail_fast(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        repo = _init_git_repo(self.root / "hostmodel")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "hm.md"
        prompt.write_text("Host model test\n", encoding="utf-8")

        # Explicit dead session id (run 0010 case): selectModel returns session/not-found ->
        # dispatch fails immediately instead of creating a running run that sits until lease timeout.
        not_found = dsh_host.SendResult(
            False, "api", 'http=200 session/not-found: session "dead-session" not found', "dead-session"
        )
        with mock.patch.object(dsh_host, "select_model", return_value=not_found) as m_sel, mock.patch.object(
            dsh_host, "send_prompt", side_effect=AssertionError("must not send to missing session")
        ):
            bad = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "dead-session",
                "--from", "codex:thm", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(bad.returncode, 2)
        berr = json.loads(bad.stderr)
        self.assertEqual(berr["error_code"], "host_session_not_found")
        self.assertIn("dead-session", berr["message"])
        self.assertEqual(m_sel.call_count, 1)
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # Invalid model API error also fails fast with host_model_select_failed.
        bad_model = dsh_host.SendResult(
            False, "api", "http=200 session/model-unavailable: unknown model", "s-one"
        )
        with mock.patch.object(dsh_host, "select_model", return_value=bad_model), mock.patch.object(
            dsh_host, "send_prompt", side_effect=AssertionError("must not send with invalid model")
        ):
            res = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-one",
                "--model", "opencode-go/nope", "--reasoning-effort", "high",
                "--from", "codex:thm", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(res.returncode, 2)
        self.assertEqual(json.loads(res.stderr)["error_code"], "host_model_select_failed")
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # Host unavailable during pre-selection (not_running) keeps the old best-effort fallback path.
        offline = dsh_host.SendResult(False, "not_running", "no app", "s-later")
        sent: list[tuple[str, str]] = []

        def fail_send(session_id, text, log=None):
            return dsh_host.SendResult(False, "not_running", "no app", session_id, fallback_text="paste me")

        with mock.patch.object(dsh_host, "select_model", return_value=offline), mock.patch.object(
            dsh_host, "send_prompt", side_effect=fail_send
        ):
            ok_off = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-later",
                "--from", "codex:thm", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(ok_off.returncode, 0, ok_off.stderr)
        offj = json.loads(ok_off.stdout)
        self.assertEqual(offj["host_delivery"], "fallback")
        self.assertFalse(offj["host_model_selected"])

    def test_credential_audit_cookie_and_secret_never_leak(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        sentinel_cookie_name = "dsh-auth-SENTINELCOOKIENAME"
        sentinel_cookie_value = "v1.SENTINELCOOKIEPAYLOAD.SENTINELSIGNATURE"
        sentinel_secret = b"\x99" * 32
        fake_conn = dsh_host.Conn(
            port=59999, cookie=(sentinel_cookie_name, sentinel_cookie_value), payload_idx=0, secret_idx=0
        )
        self.assertNotIn(sentinel_cookie_name, repr(fake_conn))
        self.assertNotIn(sentinel_cookie_value, repr(fake_conn))

        # connect() probe logs and HostError must not contain cookie material.
        logs: list[str] = []
        err_text = ""
        with mock.patch.object(dsh_host, "host_pids", return_value=[1]), mock.patch.object(
            dsh_host, "listen_ports", return_value=[59999]
        ), mock.patch.object(
            dsh_host, "load_secret_candidates", return_value=[sentinel_secret]
        ), mock.patch.object(dsh_host, "rpc", return_value=(401, "unauthorized")):
            try:
                dsh_host.connect(force=True, log=logs.append)
            except dsh_host.HostError as exc:
                err_text = str(exc)
        blob = "\n".join(logs) + "\n" + err_text
        self.assertNotIn("v1.", blob)
        self.assertNotIn("dsh-auth", blob)
        self.assertNotIn(sentinel_secret.hex(), blob)

        repo = _init_git_repo(self.root / "audit")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "audit.md"
        prompt.write_text("Read-only audit task\n", encoding="utf-8")
        collected: list[str] = []

        dry = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-audit",
            "--from", "codex:ta", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(dry.returncode, 0, dry.stderr)
        collected += [dry.stdout, dry.stderr]

        def success_rpc(port, method, args, cookie, timeout=None):
            return 200, {
                "type": "server-response",
                "rpcId": "r",
                "result": {"ok": True, "value": {"accepted": True}},
            }

        with mock.patch.object(dsh_host, "connect", return_value=fake_conn), mock.patch.object(
            dsh_host, "rpc", side_effect=success_rpc
        ):
            disp = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-audit",
                "--from", "codex:ta", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(disp.returncode, 0, disp.stderr)
        dj = json.loads(disp.stdout)
        self.assertEqual(dj["host_delivery"], "sent")
        collected += [disp.stdout, disp.stderr]

        def fail_rpc(port, method, args, cookie, timeout=None):
            if method == "session/selectModel":
                return 200, {
                    "type": "server-response",
                    "rpcId": "r",
                    "result": {"ok": True, "value": {"selected": {"provider": "opencode-go", "model": "deepseek-v4.1-flash", "reasoningEffort": "high"}}},
                }
            return 200, {
                "type": "server-response",
                "rpcId": "r",
                "result": {"ok": False, "error": {"code": "gateway/internal", "message": "boom"}},
            }

        with mock.patch.object(dsh_host, "connect", return_value=fake_conn), mock.patch.object(
            dsh_host, "rpc", side_effect=fail_rpc
        ):
            disp_fb = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-sentinel",
                "--from", "codex:ta", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(disp_fb.returncode, 0, disp_fb.stderr)
        fbj = json.loads(disp_fb.stdout)
        self.assertEqual(fbj["host_delivery"], "fallback")
        collected += [disp_fb.stdout, disp_fb.stderr]
        fb_path = Path(fbj["fallback_prompt_path"])
        self.assertTrue(fb_path.is_file())
        collected.append(fb_path.read_text(encoding="utf-8"))

        for rid in (dj["run_id"], fbj["run_id"]):
            wj = self.run_cli("why", rid, "--json", cwd=repo)
            self.assertEqual(wj.returncode, 0, wj.stderr)
            collected += [wj.stdout, wj.stderr]
            wt = self.run_cli("why", rid, cwd=repo)
            collected += [wt.stdout, wt.stderr]
        for path in (self.home / "projects" / "audit").rglob("*"):
            if path.is_file() and path.suffix not in (".sqlite", ".sqlite-wal", ".sqlite-shm"):
                try:
                    collected.append(path.read_text(encoding="utf-8", errors="replace"))
                except OSError:
                    pass
        conn = connect_bus("audit")
        for table, cols in (
            ("runs", "caller_cwd, target_agent, target_profile, prompt_path, last_wake_warning, last_wake_info"),
            ("attempts", "summary, failure_class, evidence_path, cmd_path, stdout_path, stderr_path, verify_log_path"),
            ("events", "actor, kind, data_json"),
            ("outbox", "target_agent, target_session_id, payload_json, last_error"),
        ):
            for row in conn.execute(f"SELECT {cols} FROM {table}").fetchall():
                collected.append(" ".join("" if v is None else str(v) for v in row))
        conn.close()
        everything = "\n".join(collected)
        for needle in (sentinel_cookie_name, sentinel_cookie_value, sentinel_secret.hex(), "SENTINELCOOKIE"):
            self.assertNotIn(needle, everything)

        # SendResult / diagnostics never expose the cookie either.
        with mock.patch.object(dsh_host, "connect", return_value=fake_conn), mock.patch.object(
            dsh_host, "rpc", side_effect=fail_rpc
        ):
            res = dsh_host.send_prompt("s-audit", "hi")
        self.assertFalse(res.ok)
        for needle in (sentinel_cookie_name, sentinel_cookie_value):
            self.assertNotIn(needle, res.to_json())
            self.assertNotIn(needle, json.dumps(res.diagnostics, default=str))

    def test_spawn_preflight_agent_preset_one_way_gate(self) -> None:
        import shutil as _shutil

        repo = _init_git_repo(self.root / "preset")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "preset.md"
        prompt.write_text("Preset gate\n", encoding="utf-8")
        enc = self.dsh_home / "sessions" / "--encoded--"

        # Messaged from GUI/Host -> agent-preset/selected recorded -> spawn fails closed.
        gui_sid = "session-gui-1"
        (enc / gui_sid).mkdir(parents=True)
        (enc / gui_sid / "session.v4.jsonl").write_text(
            json.dumps({"type": "session/start", "seq": 1}) + "\n"
            + json.dumps({"type": "agent-preset/selected", "seq": 20, "time": 123, "data": {"agentPreset": "standard"}})
            + "\n",
            encoding="utf-8",
        )
        r_gui = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--session-id", gui_sid,
            "--from", "codex:tp", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(r_gui.returncode, 2)
        err = json.loads(r_gui.stderr)
        self.assertEqual(err["error_code"], "session_preset_locked")
        self.assertEqual(err["details"]["session_id"], gui_sid)
        self.assertEqual(err["details"]["preset_event"]["agentPreset"], "standard")
        self.assertIn("Do not retry", err["message"])
        self.assertIn("--mode pull", err["fix_command"])
        self.assertEqual(json.loads(self.run_cli("ls", "--json", cwd=repo).stdout)["runs"], [])

        # Opened-but-never-messaged session records nothing -> spawn preflight allows it.
        view_sid = "session-view-1"
        (enc / view_sid).mkdir(parents=True)
        (enc / view_sid / "session.v4.jsonl").write_text(json.dumps({"type": "session/start", "seq": 1}) + "\n", encoding="utf-8")
        r_view = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--session-id", view_sid,
            "--from", "codex:tp", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(r_view.returncode, 0, r_view.stderr)
        dv = json.loads(r_view.stdout)
        self.assertEqual(dv["dispatch_mode"], "spawn")
        self.assertIn(view_sid, dv["spawn_command"])

        if _shutil.which("zstd"):
            # Compressed real session log is inspected too.
            z_sid = "session-zstd-1"
            (enc / z_sid).mkdir(parents=True)
            raw = (
                json.dumps({"type": "session/start", "seq": 1})
                + "\n"
                + json.dumps({"type": "agent-preset/selected", "seq": 2, "data": {"agentPreset": "standard"}})
                + "\n"
            ).encode()
            subprocess.run(["zstd", "-q", "-o", str(enc / z_sid / "session.v4.jsonl.zstd")], input=raw, check=True)
            r_z = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--session-id", z_sid,
                "--from", "codex:tp", "--prompt-file", str(prompt), cwd=repo,
            )
            self.assertEqual(r_z.returncode, 2)
            self.assertEqual(json.loads(r_z.stderr)["error_code"], "session_preset_locked")

            # Corrupt log -> fail closed (no silent bypass).
            bad_sid = "session-corrupt-1"
            (enc / bad_sid).mkdir(parents=True)
            (enc / bad_sid / "session.v4.jsonl.zstd").write_bytes(b"not a zstd stream")
            r_bad = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--session-id", bad_sid,
                "--from", "codex:tp", "--prompt-file", str(prompt), cwd=repo,
            )
            self.assertEqual(r_bad.returncode, 2)
            self.assertEqual(json.loads(r_bad.stderr)["error_code"], "session_preset_check_failed")

        # Defense-in-depth: wrapper re-checks before launch (session pinned after dispatch).
        from agentbus.adapters.dsh import run_dsh_wrapper

        conn = connect_bus("preset")
        now = int(time.time())
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO runs(run_id, project_id, caller_agent, caller_session_id, target_agent, dsh_session_id, "
            "prompt_path, state, active_attempt_id, created_at, updated_at) "
            "VALUES ('preset-wrap', 'preset', 'codex', 'tp', 'dsh', ?, ?, 'queued', 'preset-wrap-a1', ?, ?)",
            (gui_sid, str(prompt), now, now),
        )
        conn.execute(
            "INSERT INTO attempts(attempt_id, attempt_token, run_id, attempt_no, dispatch_mode, worker_agent, "
            "status, queued_until) VALUES ('preset-wrap-a1', 'preset-wrap-tok', 'preset-wrap', 1, 'spawn', 'dsh', 'queued', ?)",
            (now + 600,),
        )
        conn.execute("COMMIT")
        conn.close()
        self.assertEqual(run_dsh_wrapper("preset", "preset-wrap-a1"), 1)
        conn = connect_bus("preset")
        att = conn.execute("SELECT * FROM attempts WHERE attempt_id='preset-wrap-a1'").fetchone()
        conn.close()
        self.assertEqual(att["status"], "failed")
        self.assertEqual(att["failure_class"], "session_preset_locked")
        self.assertEqual(att["retryable"], 0)
        why_wrap = self._why("preset-wrap", repo)
        self.assertIn("agent-preset/selected", why_wrap["active_attempt"]["summary"])
        self.assertEqual(reap_project(get_project("preset"), now=now + 10000)["auto_retries"], 0)

    def test_dsh_spawn_adapter_structured_only_and_retry_safety(self) -> None:
        repo = _init_git_repo(self.root / "dshproj")
        self.assertEqual(self.run_cli("init", "--max-retries", "1", cwd=repo).returncode, 0)
        proj = get_project("dshproj")
        assert proj is not None
        prompt = self.root / "p.md"
        prompt.write_text("DSH task\n", encoding="utf-8")

        # Mode A: MISSING_CREDENTIAL (with Electron stderr noise ignored).
        self.dsh_mode_file.write_text("missing_cred", encoding="utf-8")
        d1 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo).stdout)
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        m1 = self.read_wakes()[0]["message"]
        self.assertIn("status=FAILED", m1)
        self.assertIn("failure_class=credential_error", m1)
        self.assertIn("retryable=false", m1)
        cmd_log = json.loads((self.home / "projects" / "dshproj" / "logs" / f"{d1['attempt_id']}.cmd.json").read_text())
        self.assertIn("--add-dir", cmd_log["cmd"])
        self.assertIn(str((self.home / "projects" / "dshproj").resolve()), cmd_log["add_dirs"])
        self.assertEqual(cmd_log["permission_mode"], "workspace-write")
        self.assertEqual(cmd_log["approval_policy"], "ask")
        self.assertEqual(cmd_log["target_model"], "opencode-go/deepseek-v4.1-flash")
        self.assertEqual(cmd_log["reasoning_effort"], "high")
        self.assertIn("--patch", cmd_log["cmd"])
        patch_path = Path(cmd_log["model_patch"])
        self.assertEqual(cmd_log["cmd"][cmd_log["cmd"].index("--patch") + 1], str(patch_path))
        self.assertEqual(patch_path.stat().st_mode & 0o777, 0o600)
        patch_text = patch_path.read_text(encoding="utf-8")
        self.assertIn('provider: "opencode-go"', patch_text)
        self.assertIn('model: "deepseek-v4.1-flash"', patch_text)
        self.assertIn('reasoningEffort: "high"', patch_text)
        self.assertIn("- id: credentials", patch_text)
        run_row = connect_bus("dshproj").execute("SELECT * FROM runs WHERE run_id = ?", (d1["run_id"],)).fetchone()
        self.assertEqual((run_row["target_model"], run_row["target_reasoning_effort"]), ("opencode-go/deepseek-v4.1-flash", "high"))

        # Mode B: session.lock JSON error without code -> classified as `unknown`, never guessed retryable.
        self.dsh_mode_file.write_text("session_locked", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--session-id", "session-live", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 2)
        m2 = self.read_wakes()[1]["message"]
        self.assertIn("status=FAILED", m2)
        self.assertIn("failure_class=unknown", m2)
        self.assertIn("retryable=false", m2)

        # Mode C: commit + exit 0 without calling `agentbus done` -> ORPHANED (never SUCCEEDED!).
        self.dsh_mode_file.write_text("commit_no_done", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 3)
        m3 = self.read_wakes()[2]["message"]
        self.assertIn("status=ORPHANED", m3)
        self.assertIn("failure_class=no_done_receipt", m3)

        # Mode D: fake dsh calls `agentbus done --token` -> SUCCEEDED.
        self.dsh_mode_file.write_text("call_done", encoding="utf-8")
        self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:td", "--prompt-file", str(prompt), cwd=repo)
        self.wait_for(lambda: len(self.read_wakes()) == 4)
        self.assertIn("status=SUCCEEDED", self.read_wakes()[3]["message"])

        # Mode E1: spawn timeout on CLEAN repo -> auto-retries once!
        self.dsh_mode_file.write_text("sleep_clean", encoding="utf-8")
        d5 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:td", "--lease", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        conn = connect_bus("dshproj")
        self.wait_for(lambda: conn.execute("SELECT status FROM attempts WHERE attempt_id=?", (d5["attempt_id"],)).fetchone()["status"] == "running")
        conn.close()
        from unittest import mock

        with mock.patch("agentbus.reaper.spawn_dsh_wrapper_detached") as m_spawn:
            rs = reap_project(proj, now=int(time.time()) + 10)
        self.assertEqual(rs["auto_retries"], 1)
        self.assertEqual(m_spawn.call_count, 1)
        # Cancel retry so the run is closed cleanly (no real retry wrapper was launched).
        self.run_cli("cancel", "--run", d5["run_id"], cwd=repo)

        # Mode E2: spawn timeout on DIRTY repo -> skips auto-retry and wakes planner immediately!
        self.dsh_mode_file.write_text("sleep_dirty", encoding="utf-8")
        d6 = json.loads(self.run_cli("dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:td", "--lease", "1s", "--prompt-file", str(prompt), cwd=repo).stdout)
        marker = repo / f"partial-{d6['attempt_id']}.txt"
        conn = connect_bus("dshproj")
        def e2_started() -> bool:
            row = conn.execute(
                "SELECT status, worker_pid FROM attempts WHERE attempt_id = ?", (d6["attempt_id"],)
            ).fetchone()
            return bool(marker.exists() and row is not None and row["status"] == "running" and row["worker_pid"])
        self.wait_for(e2_started)
        conn.close()
        rs2 = reap_project(proj, now=int(time.time()) + 10)
        self.assertEqual(rs2["auto_retries"], 0)
        self.wait_for(lambda: len(self.read_wakes()) >= 5, timeout=25)
        self.assertIn("status=TIMEOUT", self.read_wakes()[-1]["message"])
        self.assertIn("skipped auto-retry because workspace changed", self.read_wakes()[-1]["message"])


    def test_dsh_options_models_workspaces_and_defaults(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        repo = _init_git_repo(self.root / "optproj")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)

        workspaces_dir = self.dsh_home / "storages"
        workspaces_dir.mkdir(parents=True, exist_ok=True)
        other_ws = self.root / "other_ws"
        other_ws.mkdir()
        (workspaces_dir / "workspace.json").write_text(
            json.dumps(
                {
                    "unit": {"name": "workspace", "version": 2},
                    "global": {"workspaceIds": ["w-other", "w-repo"]},
                    "tables": {
                        "workspaces": {
                            "w-repo": {
                                "path": str(repo),
                                "title": "optproj",
                                "sessionIds": ["s1", "s2"],
                                "updatedAt": "2026-12-21T00:00:00.000Z",
                            },
                            "w-other": {
                                "path": str(other_ws),
                                "title": "Other",
                                "sessionIds": [],
                                "updatedAt": "2026-12-20T00:00:00.000Z",
                            },
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        catalog = dsh_host.SendResult(
            True,
            "ok",
            "ok",
            diagnostics={
                "port": 1,
                "value": {
                    "default": {"provider": "opencode-go", "model": "deepseek-v4.1-flash"},
                    "routableProviders": ["opencode-go", "qwen-server"],
                    "groups": [
                        {
                            "id": "opencode-go",
                            "name": "OpenCode Go",
                            "models": [
                                {
                                    "id": "deepseek-v4.1-flash",
                                    "name": "DeepSeek V4.1 Flash 1214",
                                    "description": "default coding model",
                                    "badge": {"text": "1214", "tone": "info"},
                                    "reasoning": {
                                        "efforts": [
                                            {"id": "low", "name": "Low"},
                                            {"id": "high", "name": "High", "description": "balanced"},
                                            {"id": "max", "name": "Max"},
                                        ],
                                        "defaultEffort": "high",
                                    },
                                }
                            ],
                        },
                        {
                            "id": "qwen-server",
                            "name": "qwen-server",
                            "models": [
                                {
                                    "id": "qwen4-iq3xxs",
                                    "name": "qwen4-iq3xxs",
                                    "reasoning": {"efforts": [{"id": "xhigh", "name": "Xhigh"}]},
                                }
                            ],
                        },
                    ],
                },
            },
        )
        with mock.patch.object(dsh_host, "model_catalog", return_value=catalog) as m_cat:
            res = self.invoke_main("dsh-options", "--json", cwd=repo)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertEqual(m_cat.call_count, 1)
        data = json.loads(res.stdout)
        self.assertTrue(data["ok"])
        self.assertEqual(data["default_model"], "opencode-go/deepseek-v4.1-flash")
        self.assertEqual(data["default_reasoning_effort"], "high")
        self.assertIn("off", data["reasoning_effort_choices"])
        self.assertIn("max", data["reasoning_effort_choices"])
        self.assertEqual(data["default_cwd"], str(repo.resolve()))
        self.assertEqual([m["id"] for m in data["models"]], ["opencode-go/deepseek-v4.1-flash", "qwen-server/qwen4-iq3xxs"])
        flash = data["models"][0]
        self.assertEqual(flash["efforts"], ["low", "high", "max"])
        self.assertEqual(flash["reasoning_efforts"][1]["description"], "balanced")
        self.assertEqual(flash["default_effort"], "high")
        self.assertEqual(flash["badge"], {"text": "1214", "tone": "info"})
        self.assertTrue(data["host_available"])
        self.assertEqual(data["catalog_default"], {"provider": "opencode-go", "model": "deepseek-v4.1-flash"})
        self.assertEqual(data["routable_providers"], ["opencode-go", "qwen-server"])
        self.assertEqual(data["spawn_transport"], "dsh-headless")
        self.assertEqual(data["workspaces"][0]["workspace_id"], "w-other")
        self.assertEqual([w["title"] for w in data["workspaces"]], ["Other", "optproj"])
        default_ws = [w for w in data["workspaces"] if w["workspace_id"] == "w-repo"][0]
        self.assertTrue(default_ws["default"])
        self.assertEqual(default_ws["session_count"], 2)
        self.assertIn(str(other_ws), data["cwd_choices"])
        self.assertEqual(data["cwd_choices"][0], str(repo.resolve()))

        with mock.patch.object(dsh_host, "model_catalog", return_value=catalog):
            plain = self.invoke_main("dsh-options", cwd=repo)
        self.assertEqual(plain.returncode, 0, plain.stderr)
        self.assertIn("DSH default model: opencode-go/deepseek-v4.1-flash", plain.stdout)
        self.assertIn("opencode-go/deepseek-v4.1-flash", plain.stdout)
        self.assertIn("efforts=low,high,max", plain.stdout)
        self.assertIn("working directories to choose with --cwd:", plain.stdout)

        # Host unreachable: defaults still returned; models listed as unavailable.
        down = dsh_host.SendResult(False, "not_running", "no process matching")
        with mock.patch.object(dsh_host, "model_catalog", return_value=down):
            res_down = self.invoke_main("dsh-options", "--json", cwd=repo)
        self.assertEqual(res_down.returncode, 0, res_down.stderr)
        dd = json.loads(res_down.stdout)
        self.assertFalse(dd["host_available"])
        self.assertEqual(dd["models"], [])
        self.assertEqual(dd["default_model"], "opencode-go/deepseek-v4.1-flash")
        self.assertIn("catalog_error", dd)
        self.assertTrue(any("catalog unavailable" in w for w in dd["warnings"]))

    def test_dshx_preferred_with_cwd_model_and_fallback(self) -> None:
        import http.server
        import threading

        repo = _init_git_repo(self.root / "dshxproj")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "dshx.md"
        prompt.write_text("Implement dshx preference\n", encoding="utf-8")
        sub = repo / "sub"
        sub.mkdir()

        token = "test-bridge-token-0123456789abcdef"
        seen_auth: list[str] = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                if self.path != "/dsh-exec/status.json":
                    self.send_response(404)
                    self.end_headers()
                    return
                seen_auth.append(self.headers.get("Authorization", ""))
                if self.headers.get("Authorization") != f"Bearer {token}":
                    self.send_response(401)
                    self.end_headers()
                    return
                body = json.dumps({"ok": True, "plugin": "dsh-exec", "port": 1}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args) -> None:
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
        storages = self.dsh_home / "storages"
        storages.mkdir(parents=True, exist_ok=True)
        bridge_path = storages / "dsh-exec.json"
        bridge_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "plugin": "dsh-exec",
                    "pid": __import__("os").getpid(),
                    "port": port,
                    "token": token,
                    "base": f"http://127.0.0.1:{port}",
                    "startedAt": "2026-12-21T00:00:00.000Z",
                }
            ),
            encoding="utf-8",
        )
        bridge_path.chmod(0o600)

        dshx_mode = self.root / "dshx_mode.txt"
        dshx_mode.write_text("no_done", encoding="utf-8")
        dshx_log = self.root / "dshx_calls.jsonl"
        dshx_bin = self.dsh_home / "profiles" / "desktop" / "node_modules" / ".bin" / "dshx"
        dshx_bin.parent.mkdir(parents=True, exist_ok=True)
        _make_exec(
            dshx_bin,
            f"""
import json, os, pathlib, sys
args = sys.argv[1:]
mode = pathlib.Path({str(dshx_mode)!r}).read_text().strip()
task = sys.stdin.read()
cwd = args[args.index("--cwd") + 1] if "--cwd" in args else os.getcwd()
with open({str(dshx_log)!r}, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{"args": args, "task": task, "proc_cwd": os.getcwd()}}) + "\\n")
print(json.dumps({{"type": "session", "sessionId": "session-dshx-1", "cwd": cwd, "mode": "standard"}}))
if mode == "no_done":
    print(json.dumps({{"type": "final", "sessionId": "session-dshx-1", "runId": "run-x", "reason": {{"kind": "completed"}}, "text": "dshx ok without done"}}))
    raise SystemExit(0)
raise SystemExit(1)
""",
        )

        try:
            dry = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--cwd", "sub",
                "--from", "codex:tdx", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
            self.assertEqual(dry.returncode, 0, dry.stderr)
            dj = json.loads(dry.stdout)
            self.assertEqual(dj["spawn_transport"], "dshx")
            self.assertEqual(dj["spawn_transport_reason"], "preferred")
            self.assertEqual(dj["cwd"], str(sub.resolve()))
            self.assertEqual(dj["target_model"], "opencode-go/deepseek-v4.1-flash")
            self.assertEqual(dj["target_reasoning_effort"], "high")
            dcmd = dj["spawn_command"]
            self.assertEqual(dcmd[0], str(dshx_bin))
            self.assertEqual(dcmd[dcmd.index("--cwd") + 1], str(sub.resolve()))
            self.assertEqual(dcmd[dcmd.index("--provider") + 1], "opencode-go")
            self.assertEqual(dcmd[dcmd.index("--model") + 1], "deepseek-v4.1-flash")
            self.assertEqual(dcmd[dcmd.index("--effort") + 1], "high")
            self.assertEqual(dcmd[dcmd.index("--permission") + 1], "workspace-write")
            self.assertEqual(dcmd[dcmd.index("--approval") + 1], "ask")
            self.assertNotIn(token, dry.stdout + dry.stderr)
            self.assertNotIn(token, dry.stdout + dry.stderr)
            self.assertTrue(seen_auth)
            self.assertTrue(all(a == f"Bearer {token}" for a in seen_auth))

            disp = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--cwd", "sub",
                "--model", "qwen-server/qwen4-iq3xxs", "--reasoning-effort", "xhigh",
                "--from", "codex:tdx", "--prompt-file", str(prompt), cwd=repo,
            )
            self.assertEqual(disp.returncode, 0, disp.stderr)
            out = json.loads(disp.stdout)
            self.assertEqual(out["spawn_transport"], "dshx")
            self.assertEqual(out["spawn_transport_reason"], "preferred")
            self.assertEqual(out["cwd"], str(sub.resolve()))
            self.assertEqual(out["target_model"], "qwen-server/qwen4-iq3xxs")
            self.assertEqual(out["target_reasoning_effort"], "xhigh")
            self.assertNotIn(token, disp.stdout + disp.stderr)
            self.wait_for(lambda: len(self.read_wakes()) == 1)
            self.assertIn("status=ORPHANED", self.read_wakes()[0]["message"])
            self.assertIn("failure_class=no_done_receipt", self.read_wakes()[0]["message"])

            cmd_meta = json.loads(
                (self.home / "projects" / "dshxproj" / "logs" / f"{out['attempt_id']}.cmd.json").read_text()
            )
            self.assertEqual(cmd_meta["spawn_transport"], "dshx")
            self.assertEqual(cmd_meta["cwd"], str(sub.resolve()))
            self.assertEqual(cmd_meta["target_model"], "qwen-server/qwen4-iq3xxs")
            self.assertEqual(cmd_meta["reasoning_effort"], "xhigh")
            self.assertIsNone(cmd_meta["model_patch"])
            self.assertEqual(cmd_meta["add_dirs"], [])
            self.assertEqual(cmd_meta["cmd"][0], str(dshx_bin))
            self.assertNotIn("--patch", cmd_meta["cmd"])
            self.assertNotIn(token, json.dumps(cmd_meta))
            calls = [json.loads(line) for line in dshx_log.read_text().splitlines() if line.strip()]
            self.assertEqual(len(calls), 1)
            call = calls[0]
            self.assertEqual(call["proc_cwd"], str(sub.resolve()))
            self.assertEqual(call["args"][call["args"].index("--provider") + 1], "qwen-server")
            self.assertEqual(call["args"][call["args"].index("--model") + 1], "qwen4-iq3xxs")
            self.assertEqual(call["args"][call["args"].index("--effort") + 1], "xhigh")
            self.assertIn("Implement dshx preference", call["task"])
            self.assertIn("[agentbus receipt contract]", call["task"])
            self.assertIn(f"working_directory: {sub.resolve()}", call["task"])

            conn = connect_bus("dshxproj")
            run_row = conn.execute("SELECT * FROM runs WHERE run_id = ?", (out["run_id"],)).fetchone()
            att_row = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (out["attempt_id"],)).fetchone()
            conn.close()
            self.assertEqual(run_row["work_dir"], str(sub.resolve()))
            self.assertEqual(run_row["spawn_transport"], "dshx")
            self.assertEqual((run_row["target_model"], run_row["target_reasoning_effort"]), ("qwen-server/qwen4-iq3xxs", "xhigh"))
            self.assertEqual(att_row["worker_session_id"], "session-dshx-1")

            # Bridge offline -> transparent headless fallback (same caller flags).
            bridge_path.unlink()
            fb = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--from", "codex:tdx",
                "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
            self.assertEqual(fb.returncode, 0, fb.stderr)
            fbj = json.loads(fb.stdout)
            self.assertEqual(fbj["spawn_transport"], "dsh-headless")
            self.assertEqual(fbj["spawn_transport_reason"], "bridge_file_missing")
            self.assertEqual(fbj["spawn_command"][0], str(self.fake_dsh))

            # Bridge online but requested effort is outside dshx CLI's whitelist
            # -> stay on dshx with the default effort (agentbus decides, caller ignores).
            bridge_path.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "plugin": "dsh-exec",
                        "pid": __import__("os").getpid(),
                        "port": port,
                        "token": token,
                        "base": f"http://127.0.0.1:{port}",
                    }
                ),
                encoding="utf-8",
            )
            max_effort = self.run_cli(
                "dispatch", "--to", "dsh", "--mode", "spawn", "--reasoning-effort", "max",
                "--from", "codex:tdx", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
            )
            self.assertEqual(max_effort.returncode, 0, max_effort.stderr)
            mej = json.loads(max_effort.stdout)
            self.assertEqual(mej["spawn_transport"], "dshx")
            self.assertEqual(mej["spawn_transport_reason"], "effort_fallback_default")
            self.assertEqual(mej["spawn_command"][0], str(dshx_bin))
            self.assertIn("--effort", mej["spawn_command"])
            self.assertEqual(
                mej["spawn_command"][mej["spawn_command"].index("--effort") + 1],
                "high",
            )
        finally:
            server.shutdown()
            server.server_close()

    def test_dispatch_cwd_headless_and_host_modes(self) -> None:
        from unittest import mock
        from agentbus.adapters import dsh_host

        repo = _init_git_repo(self.root / "cwdproj")
        self.assertEqual(self.run_cli("init", cwd=repo).returncode, 0)
        prompt = self.root / "cwd.md"
        prompt.write_text("Implement cwd support\n", encoding="utf-8")
        sub = repo / "sub"
        sub.mkdir()
        afile = repo / "afile"
        afile.write_text("x\n", encoding="utf-8")

        missing = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--cwd", "nope",
            "--from", "codex:tc", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(missing.returncode, 2)
        self.assertEqual(json.loads(missing.stderr)["error_code"], "cwd_not_found")
        not_dir = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--cwd", "afile",
            "--from", "codex:tc", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(not_dir.returncode, 2)
        self.assertEqual(json.loads(not_dir.stderr)["error_code"], "cwd_not_directory")
        pull_cwd = self.run_cli(
            "dispatch", "--to", "dsh", "--cwd", "sub",
            "--from", "codex:tc", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(pull_cwd.returncode, 2)
        perr = json.loads(pull_cwd.stderr)
        self.assertEqual(perr["error_code"], "spawn_flag_unused")
        self.assertIn("--cwd", perr["message"])
        host_explicit_cwd = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--session", "s-existing", "--cwd", "sub",
            "--from", "codex:tc", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(host_explicit_cwd.returncode, 2)
        self.assertEqual(json.loads(host_explicit_cwd.stderr)["error_code"], "host_cwd_unsupported")

        # Host dedicated session is created at --cwd and prompt contract uses it.
        dry_host = self.invoke_main(
            "dispatch", "--to", "dsh", "--mode", "host", "--cwd", "sub",
            "--from", "codex:tc", "--prompt-file", str(prompt), "--dry-run", cwd=repo,
        )
        self.assertEqual(dry_host.returncode, 0, dry_host.stderr)
        dhj = json.loads(dry_host.stdout)
        self.assertEqual(dhj["cwd"], str(sub.resolve()))
        self.assertEqual(dhj["host_cwd"], str(sub.resolve()))
        self.assertTrue(dhj["host_create_new"])

        created_calls: list[str] = []
        sent_calls: list[tuple[str, str]] = []

        def fake_create(cwd, log=None):
            created_calls.append(cwd)
            return dsh_host.SendResult(True, "ok", "created", "s-cwd", diagnostics={"port": 1})

        def fake_select(session_id, provider, model, reasoning_effort=None, log=None):
            return dsh_host.SendResult(True, "ok", "selected", session_id, diagnostics={"selected": {}})

        def fake_rename(session_id, title, log=None):
            return dsh_host.SendResult(True, "ok", "renamed", session_id, diagnostics={"port": 1})

        def fake_send(session_id, text, log=None):
            sent_calls.append((session_id, text))
            return dsh_host.SendResult(True, "ok", "accepted", session_id, diagnostics={"port": 1})

        with mock.patch.object(dsh_host, "create_session", side_effect=fake_create), mock.patch.object(
            dsh_host, "select_model", side_effect=fake_select
        ), mock.patch.object(dsh_host, "rename_session", side_effect=fake_rename), mock.patch.object(
            dsh_host, "send_prompt", side_effect=fake_send
        ):
            host_disp = self.invoke_main(
                "dispatch", "--to", "dsh", "--mode", "host", "--cwd", "sub",
                "--from", "codex:tc", "--prompt-file", str(prompt), cwd=repo,
            )
        self.assertEqual(host_disp.returncode, 0, host_disp.stderr)
        hdj = json.loads(host_disp.stdout)
        self.assertEqual(created_calls, [str(sub.resolve())])
        self.assertEqual(hdj["cwd"], str(sub.resolve()))
        self.assertEqual(sent_calls[0][0], "s-cwd")
        self.assertIn(f"working_directory: {sub.resolve()}", sent_calls[0][1])
        conn = connect_bus("cwdproj")
        hrow = conn.execute("SELECT * FROM runs WHERE run_id = ?", (hdj["run_id"],)).fetchone()
        conn.close()
        self.assertEqual(hrow["work_dir"], str(sub.resolve()))
        self.assertIsNone(hrow["spawn_transport"])

        # Headless spawn runs in --cwd; prompt/stdout snapshot reflect it.
        self.dsh_mode_file.write_text("call_done", encoding="utf-8")
        sp = self.run_cli(
            "dispatch", "--to", "dsh", "--mode", "spawn", "--cwd", "sub",
            "--from", "codex:tc", "--prompt-file", str(prompt), cwd=repo,
        )
        self.assertEqual(sp.returncode, 0, sp.stderr)
        sj = json.loads(sp.stdout)
        self.assertEqual(sj["spawn_transport"], "dsh-headless")
        self.assertEqual(sj["cwd"], str(sub.resolve()))
        self.wait_for(lambda: len(self.read_wakes()) == 1)
        self.assertIn("status=SUCCEEDED", self.read_wakes()[0]["message"])
        cmd_meta = json.loads(
            (self.home / "projects" / "cwdproj" / "logs" / f"{sj['attempt_id']}.cmd.json").read_text()
        )
        self.assertEqual(cmd_meta["cwd"], str(sub.resolve()))
        self.assertEqual(cmd_meta["spawn_transport"], "dsh-headless")
        self.assertIn(str(sub.resolve()), cmd_meta["add_dirs"])
        self.assertIn(str((self.home / "projects" / "cwdproj").resolve()), cmd_meta["add_dirs"])
        self.assertIn(str((self.home).resolve()), cmd_meta["add_dirs"])
        stdout_path = self.home / "projects" / "cwdproj" / "logs" / f"{sj['attempt_id']}.stdout.jsonl"
        self.wait_for(
            lambda: stdout_path.is_file()
            and f'"cwd": "{sub.resolve()}"' in stdout_path.read_text(encoding="utf-8")
        )
        conn = connect_bus("cwdproj")
        srow = conn.execute("SELECT * FROM runs WHERE run_id = ?", (sj["run_id"],)).fetchone()
        satt = conn.execute("SELECT * FROM attempts WHERE attempt_id = ?", (sj["attempt_id"],)).fetchone()
        conn.close()
        self.assertEqual(srow["work_dir"], str(sub.resolve()))
        self.assertEqual(srow["spawn_transport"], "dsh-headless")
        self.assertEqual(satt["status"], "succeeded")

        # A custom --cwd outside the repo (e.g. the parent disk workspace) still
        # writes sandbox receipts into the project's git-common-dir when --project
        # is explicit, so the reaper can settle them.
        import sqlite3
        with mock.patch(
            "agentbus.commands.done.apply_done_record",
            side_effect=sqlite3.OperationalError("attempt to write a readonly database"),
        ):
            fb = self.invoke_main(
                "done", "--project", "cwdproj", "--token", "outside-cwd-token",
                "--status", "succeeded", "--summary", "from parent dir", cwd=self.root,
            )
        self.assertEqual(fb.returncode, 0, fb.stderr)
        fbj = json.loads(fb.stdout)
        self.assertTrue(fbj["receipt_fallback"])
        fb_path = Path(fbj["receipt_path"])
        self.assertEqual(fb_path.parent, (repo / ".git" / "agentbus" / "receipts").resolve())
        self.assertEqual(json.loads(fb_path.read_text(encoding="utf-8"))["project_id"], "cwdproj")

if __name__ == "__main__":
    unittest.main()
