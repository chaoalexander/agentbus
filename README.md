# agentbus

Minimal, project-isolated, zero-polling task bus for coordinating local coding agents on macOS.

- **Zero external dependencies**: Python 3.11+ standard library only (`sqlite3`, `subprocess`, `fcntl`, `plistlib`).
- **No resident daemon**: state lives in SQLite (WAL + `busy_timeout=5000`); a single static `launchd` `StartInterval=30` reaper handles timeouts, async verification, outbox retries, and stalled-planner alerts.
- **No Computer Use**: uses real CLIs (`codex queue --thread ... --resume`, `dsh --profile headless --json`) and explicit `pull` inbox for desktop-only windows.
- **Strict project isolation**: global `~/.agentbus/registry.sqlite` maps canonical `git rev-parse --git-common-dir` to per-project `~/.agentbus/projects/<project_id>/bus.sqlite`. Commands fail closed outside registered repos or on cross-project tokens/run IDs.
- **Zero silence**: every terminal state is durably explained. Terminal attempts (`succeeded`, `failed`, `blocked`, `gate_failed`, `timeout`, `orphaned`) enqueue an `ACTION_REQUIRED` wake via transactional outbox; unclaimed tasks expire at `queued_until` (`queue_timeout`) and wake the planner; stalled planners get a `STALLED` alert. `cancelled` is the one terminal state that intentionally sends no wake (user-initiated, recorded in `events`).
- **Causal event log**: each project database has an append-only `events` table written in the same transaction as the state change. `WAITING_PLANNER` / `STALLED` / outbox flags are derived views (no mutable denormalized flags), and `agentbus why <run_id>` renders the full timeline plus a diagnosis and copyable next steps.

## Verified macOS CLI Findings (Dec 2026)

Before building v0, we tested the actual installed CLIs on macOS:

1. **Two different `codex` binaries can coexist**:
   - `~/.npm-global/bin/codex` (`0.132.0`) does **not** have `queue`.
   - `/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex` (`0.179.0-alpha.5.1`) **has** `queue --thread ... --message ... --resume`.
   - `agentbus` probes candidates with `codex queue --help` and refuses binaries missing `--thread`/`--resume`.
2. **`codex queue --thread` behavior**:
   - **Busy thread**: returns `exit=0` immediately, stores message in `queue_1.sqlite` without interrupting the active turn, and automatically drains it into a new turn when the current turn finishes.
   - **Idle loaded thread**: drains immediately into a new turn.
   - **Without `--resume` on a `notLoaded` thread**: message sits dormant in `queue_1.sqlite` and starts no turn.
   - **With `--resume`**: calls `thread/queue/add`, then `thread/read`; only calls `thread/resume` when `status.type == "notLoaded"` (skips `idle`/`active`). Loading drains both newly queued and previously dormant messages.
   - **Resume failure**: `codex queue` still exits `0` with `Warning: message was queued, but could not resume thread ...` on stderr. `agentbus` detects that warning, flags `RESUME_WARN` in `ls`, and sends a macOS notification.
3. **`dsh --profile headless --session-id` behavior**:
   - `dsh --profile desktop` is rejected (`managed exclusively by the Electron application`).
   - DSH uses `session.lock` per session directory. When an exclusive `flock` write handle is held, `dsh --profile headless --json --session-id <sid>` exits `1` with JSON stdout: `session "..." is already owned by an active write handle`.
   - `dsh --profile headless` has **no `--model` flag** (model selection lives in the profile). Preflight rejects `--model` for `--to dsh` and pins a validated profile.
   - `dsh` emits Electron `SecCodeCheckValidity` noise on stderr. `agentbus` classifies failures **only** from structured stdout JSON (`reason.error.code`), defaulting anything unrecognized to `unknown` (`retryable=false`).

## Architecture Guarantees

- **At-least-once wake delivery**: outbox enforces `UNIQUE(run_id, attempt_id, event_type)` to avoid duplicate enqueue inside `agentbus`, while treating delivery as **at-least-once**. Every wake message includes `wake_id` and `dedupe_key=<run_id>/<attempt_id>` so planners ignore duplicates.
- **Token-bound completion**: `done` requires `--token <ATTEMPT_TOKEN>` (printed by `claim` and injected into DSH prompts). There is no `--current` agent-matching guess, eliminating timeout/resume overlap misbinding.
- **Atomic claim & bounded queues**: `claim` is a single `BEGIN IMMEDIATE` compare-and-swap; concurrent claims produce exactly one winner. A queued attempt that nobody claims before `queued_until` (`queue_timeout_s`, default 1h) is expired by the reaper or at the next claim boundary as `TIMEOUT` (`failure_class=queue_timeout`) and wakes the planner. `claim --run <id> --force` supersedes an active attempt atomically (with a request-time guard against concurrent forced claims) and can reopen a cancelled run.
- **Three cancel semantics**: cancelling a queued attempt makes it immediately unclaimable with no wake; cancelling a running/verifying attempt first invalidates the token in the database, then terminates local worker/verify process groups, so late `done` calls are rejected; terminal runs are immutable (`cancelled` is idempotent, other terminal states refuse rewrite).
- **Single LaunchAgent plist**: only `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) is ever installed. Async `--verify` commands are spawned detached by the reaper (`start_new_session=True`), write results back directly, and are never killed when a terminal closes or block other projects.
- **No `done` = never `succeeded`**: git commits and log changes are recorded strictly as diagnostic evidence, never completion signals.

## Security Model for Unattended DSH Runs

`dsh --profile headless` with `--approval-policy never` executes commands unattended. Defaults are intentionally conservative:

- `--permission-mode workspace-write` (never `danger-full-access` by default).
- `--approval-policy ask` unless explicitly opted into `never` via `init --dsh-approval-policy never` or `dispatch --approval-policy never`.
- Measured headless behavior with `ask`: there is no approval-response channel in headless mode, so a tool call that needs escalation fails closed immediately (`SandboxEscalationError` / `SANDBOX_ESCALATION_UNAVAILABLE`) while the turn completes normally — it does not hang. Use `never` explicitly for unattended runs that must execute tools.
- Always passes `--add-dir <project_root>` (plus `<git_common_dir>` when outside `project_root`).
- Records full `cmd.json`, `stdout.jsonl`, `stderr.log`, and `verify.log` under `~/.agentbus/projects/<id>/logs/` (`0700` dir / `0600` files).
- Note: automatic `git worktree` isolation is planned for v1; in v0, spawn runs in the registered repo root and auto-retry on `spawn_timeout` is skipped whenever `HEAD` or dirty state changed.

## Quickstart

```bash
# Install editable (zero third-party dependencies)
pip install --no-build-isolation -e .

# Inside a git repository (one-time per project; --install-reaper installs the single global LaunchAgent)
agentbus init --install-reaper

# Dispatch to headless DSH (ensure DSH headless credentials/profile are configured)
agentbus dispatch --to dsh --from codex:<thread-uuid> --prompt-file task.md --verify "pytest"

# Dispatch to a manual desktop window (pull mode — human triggers claim in that window)
agentbus dispatch --to pull --from codex:<thread-uuid> --prompt-file task.md

# In the desktop worker window
agentbus claim --agent dsh
# Run the exact copyable command printed by claim:
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "Done"

# Inspect status and full causal timeline
agentbus ls
agentbus why <run-id>            # text timeline + DIAGNOSIS + NEXT
agentbus why <run-id> --json     # durable state, derived flags, outbox, timeline

# Cancel (queued: immediate; running/verifying: invalidate token + kill pids; terminal: refused)
agentbus cancel --run <run-id> [--reason "<why>"]
```

See [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md) for the compact LLM-facing contract.

## Honest Limitations & Roadmap

- **Pull mode is manually triggered** on dispatch (macOS notification alerts the user). It exists only for desktop-only apps or live GUI windows you want to keep using.
- **v0 scope**: `init`, `dispatch` (`pull` + `dsh`), `claim` (including `--run` resume, `--force` preemption/reopen, atomic concurrent CAS), `done --token`, `ls`, `cancel` (three semantics), `why`, append-only `events` with derived `WAITING_PLANNER`/`STALLED`/`QUEUE_EXPIRED`/outbox flags, `queue_timeout_s` for unclaimed QUEUED attempts, global `registry.sqlite`, transactional outbox, single `launchd` reaper, detached async verify, v0→v1 in-place database migration.
- **Planned for v1**: `group` join barrier, automatic `git worktree` isolation (with `worktree_setup_cmd` hook for `node_modules`/deps), `opencode-cli` adapter, experimental `antigravity` adapter (with `pull` fallback), and `doctor`.

## License

TBD before public release (MIT recommended).
