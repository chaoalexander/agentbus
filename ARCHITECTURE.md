# agentbus Architecture (one page)

**Core invariant:** any task either recovers automatically or fails explicitly and wakes the responsible planner; nothing sits silently stuck.

## Data & processes

- Global registry `~/.agentbus/registry.sqlite` maps canonical `git-common-dir` to `project_id`.
- Per-project `~/.agentbus/projects/<id>/bus.sqlite` (WAL, `busy_timeout=5000`, `0600`): tables `runs`, `attempts`, `outbox`, `events`, `counters`. Prompts and logs live beside it (`0700` dirs / `0600` files).
- No resident daemon. One static LaunchAgent `com.agentbus.reap` (`StartInterval=30`) runs `agentbus _reap` across registered projects; CLI commands opportunistically kickstart it and drain the outbox. On Linux, schedule `agentbus _reap` via cron or a systemd timer.
- **Core vs plugins vs CLI:** core modules (`store`, `events`, `reaper`, `preflight`, `wake`, `verify`, `registry`, `config`, `runtime`, `agents`, `dsh_sessions`, `explain`) implement the agent-agnostic state machine; `adapters/` holds agent-specific protocols (`codex.py`, `dsh.py`, `dsh_host.py`); each command lives in `commands/*.py` and `cli.py` only builds the parser and dispatches.

## State, timeline, acceptance

- `runs.state`: `queued -> running -> verifying -> terminal` (`succeeded | failed | blocked | gate_failed | timeout | orphaned | cancelled`). Manual resume, forced preemption, cancel-reopen, or retry opens a new `attempt`.
- `attempts.status`: `queued -> running -> verifying -> terminal` plus the reaper-owned `timing_out` step. Each attempt has a unique token; `done --token` is the only completion signal. Git commits without `done` are diagnostic evidence only.
- `events` is append-only and written in the same transaction as each state change: `run_dispatched`, `attempt_queued`, `planner_activity`, `attempt_started`, `verification_*`, `host_prompt_sent/failed`, `attempt_finished`, `outbox_enqueued/sent/retry/dead/recovered/manual`, `lease_expired`, `queue_expired`, `attempt_superseded`, `run_cancelled`, `run_reopened`, `run_accepted`, `run_rejected`, `stalled_alert`.
- Flags are derived from durable rows + events: `WAITING_PLANNER` (terminal wake sent, no newer `planner_activity` or `run_accepted`/`run_rejected` ack), `STALLED`, `QUEUE_EXPIRED`, `OUTBOX_PENDING`, `DEAD_OUTBOX`, `MANUAL_WAKE`, `RESUME_WARN`, `RESUME_INFO`. Acceptance (`unaccepted` / `accepted` / `rejected`) is derived from the latest `run_accepted`/`run_rejected` event for the active attempt; `accept`/`reject` clear WAITING_PLANNER/STALLED without rewriting terminal history.
- `agentbus why <run_id>` renders state, derived flags, acceptance, the full event timeline, outbox attempts, diagnosis, and copyable next commands.

## Delivery, retry, atomicity

- Outbox enqueue is transactional with terminal state transitions; `UNIQUE(run_id, attempt_id, event_type)` prevents duplicates inside agentbus. Delivery is at-least-once with `wake_id` + `dedupe_key=<run_id>/<attempt_id>`; sent rows are never resent; stale `sending` rows recover after 60s; failures back off then become `DEAD_OUTBOX` + notification. Missing `send` adapters, or any `dsh-host` delivery failure, mark the row `manual` (`MANUAL_WAKE`), notify, and print pasteable text.
- `codex queue --resume` warnings are graded: if a Codex Desktop app-server or daemon process is running and will drain `queue_1.sqlite` itself, the warning is recorded as informational (`RESUME_INFO`, no warning notification); only when no consumer is running is it a true `RESUME_WARN`.
- `claim` is one `BEGIN IMMEDIATE` compare-and-swap: concurrent claims produce exactly one winner. Unclaimed attempts expire at `queued_until` (`queue_timeout_s`, default 1h) via the reaper or next claim -> `TIMEOUT` (`queue_timeout`) + wake. `claim --run --force` atomically supersedes active attempts (request-time `claimed_at_ns` guard) or reopens cancelled runs.
- Reaper: detached async verify, verify timeout/crash handling, leftover `timing_out` completion, lease expiry, dead spawn PIDs, queued expiry, stuck queued spawn respawn, idempotent `stalled_alert`, outbox drain. Spawn auto-retry (once, when enabled) requires the **full workspace snapshot to be unchanged** before/after the attempt: same `HEAD` and same complete `git status --porcelain` text (`start_porcelain` stored on the attempt), regardless of pre-existing dirty files.
- `cancel`: queued -> immediately unclaimable, no wake; running/verifying -> token invalidated first in the DB, then local worker/verify process groups terminated, late `done` rejected; terminal -> `cancelled` idempotent, other terminal states refused.
- Databases migrate in place on open (`_migrate_bus`): new columns/indexes (`queue_timeout_s`, `queued_until`, `claimed_at_ns`, `last_wake_info`, `start_porcelain`, `events`, ...), legacy queued deadlines, events backfill, old wait fields cleared.

## Agents, modes, host adapter

- `~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares per agent `mode` (`pull` default; `spawn` and `host` opt-in) and optional `spawn` / `send` adapters. Built-in defaults match `agents.example.toml` (codex `send=codex-queue`, dsh `spawn=dsh-headless`, dsh `send=dsh-host`); a present file replaces them completely.
- **`pull`**: manual claim in any live window. **`spawn`**: headless one-shot DSH process; argv adds `--add-dir` for the project root, the per-project state dir (`~/.agentbus/projects/<id>/`, so the worker can run `agentbus done` and write logs unattended), and git-common-dir when outside the root. Missing spawn adapter degrades to pull. **`host`**: optional, best-effort injection into a desktop DSH session via its local Host HTTP RPC.
- **Host adapter** (`dsh_host.py`): discovers the app's random loopback Host port (`pgrep` + `lsof`), derives the authority-bound `dsh-auth-*` cookie at call time from `~/.dsh/.credentials.yaml` (real payload recipe first, legacy guesses as fallback; cookie never printed), and uses only `session/list` (args `{"_request": {}}`) and `session/prompt` (args `{"request": {...}}`). Without `--session`, `dispatch --mode host` matches `session/list` items by project cwd and fails closed with candidate lists on zero/multiple matches; host lookup failure degrades to pull. With a target session, the attempt is created `running` with its token embedded directly in the injected prompt (no `claim`); any injection failure keeps the run `running`, notifies, and prints/saves the pasteable prompt (with token) to stderr / `fallback_prompt_path`. It is never the default or only delivery path.
- **One-way session ownership gate:** any session messaged from GUI/Host records `agent-preset/selected`; spawn preflight scans `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*` (including `.zstd`) and fails closed with `session_preset_locked` (manual pull/host handoff, never retry) before any headless spawn. The wrapper re-checks before launch; unreadable logs fail closed as `session_preset_check_failed`. Merely opening a session records nothing.
- Caller identity is `codex:<thread-uuid>`: explicit `--from` > `AGENTBUS_CALLER` > `CODEX_THREAD_ID` (injected into Codex shell-tool subprocesses). MCP resident servers do not inherit `CODEX_THREAD_ID` and must pass `--from`. Binary discovery is runtime-only: env > project config > `agents.toml` path > `PATH` > system app-bundle fallbacks.

## Security

- Headless DSH defaults: profile `headless`, `--permission-mode workspace-write`, `--approval-policy ask`; with `ask`, tools needing escalation fail closed immediately (`SANDBOX_ESCALATION_UNAVAILABLE`) instead of hanging, so `never` is explicit opt-in. `--model` is rejected.
- Project isolation is fail-closed by `git-common-dir`; cross-project tokens/run IDs rejected. No secrets are stored in agentbus databases; host auth cookies are derived at call time from user credentials and never logged.
