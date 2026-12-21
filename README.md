# agentbus

Minimal, project-isolated, zero-polling task bus for coordinating local coding agents (macOS first; core and tests run cleanly on Linux).

- **Zero third-party dependencies**: Python 3.11+ standard library only (`sqlite3`, `subprocess`, `fcntl`, `plistlib`, `tomllib`).
- **No resident daemon**: state lives in SQLite (WAL + `busy_timeout=5000`); a single static `launchd` `StartInterval=30` reaper handles timeouts, async verification, outbox retries, and stalled-planner alerts. On Linux, schedule `agentbus _reap` with cron or a systemd timer.
- **Zero silence**: every task either recovers automatically or fails explicitly and wakes the responsible planner. Unclaimed tasks expire at `queued_until` (`failure_class=queue_timeout`), unacknowledged wakes become `STALLED`, failed deliveries become `DEAD_OUTBOX`, and a missing send adapter degrades to notification + pasteable text (`MANUAL_WAKE`) — nothing waits silently.
- **Causal event log**: each project database has an append-only `events` table written in the same transaction as each state change. Flags are derived views; `agentbus why <run_id>` renders the full timeline, diagnosis, and next commands.
- **Strict project isolation**: global `~/.agentbus/registry.sqlite` maps canonical `git-common-dir` to per-project `~/.agentbus/projects/<project_id>/bus.sqlite`. Commands fail closed outside registered repos or on cross-project tokens/run IDs.
- **Declarative adapters (`agents.toml`)**: per-agent `mode` (`pull` default, `spawn` opt-in) with optional `spawn` and `send` command templates. Missing `spawn` degrades to pull; missing `send` degrades wakes to manual paste text. Binaries are discovered at runtime, never hardcoded to a user path.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the one-page design, [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md) for the agent contract, and [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md) for the human commands.

## Quickstart

```bash
# Install editable (zero third-party dependencies); any checkout location works, e.g. ~/.local/src/agentbus
git clone <repo-url> ~/.local/src/agentbus && cd ~/.local/src/agentbus
uv tool install --editable .        # or: pip install --no-build-isolation -e .

# Isolated fake planner + fake worker loop (no credentials, no real sessions, cleans up after itself)
agentbus demo

# Check runtime, adapters, reaper, projects
agentbus doctor

# Inside a git repository (one-time; --install-reaper installs the single global LaunchAgent)
agentbus init --install-reaper

# Preview the exact command without creating a run
agentbus dispatch --to dsh --mode spawn --from codex:<thread-uuid> --prompt-file task.md --dry-run

# Default is pull mode: the task waits for a manual claim in the target agent's live window
agentbus dispatch --to dsh --from codex:<thread-uuid> --prompt-file task.md --verify "pytest"

# Opt-in headless spawn (requires a configured spawn adapter; falls back to pull with `degraded` if absent)
agentbus dispatch --to dsh --mode spawn --from codex:<thread-uuid> --prompt-file task.md --verify "pytest"

# In the worker window
agentbus claim --agent dsh
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "Done"

# Inspect and explain
agentbus ls
agentbus why <run-id>            # timeline + DIAGNOSIS + NEXT
agentbus why <run-id> --json     # durable state, derived flags, outbox, timeline
```

`CODEX_THREAD_ID` injected by Codex shell-tool subprocesses is auto-detected for the caller session, so `--from` may be omitted there. MCP resident servers do not inherit that variable and must pass `--from codex:<thread-uuid>` explicitly.

## Agents, modes, and `agents.toml`

`~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares agents and their adapters; [agents.example.toml](agents.example.toml) is the documented template and matches the built-in defaults. A present file replaces the built-in table completely.

- **`mode` per agent, default `pull`**: manual claim in any live window. `spawn` is opt-in via `mode = "spawn"` or `dispatch --mode spawn`. `dispatch --to pull` is a generic manual target.
- **`[agents.<id>.spawn]`**: headless worker launcher (`kind = "dsh-headless"`). If an agent has no spawn adapter, a spawn request degrades to pull and the output reports `degraded`.
- **`[agents.<id>.send]`**: message delivery into an existing session (`kind = "codex-queue"`). If absent, terminal wakes are marked `manual`, notified, and printed as pasteable text; `ls` shows `MANUAL_WAKE` and `why` prints `WAKE TEXT (paste manually)`.
- **Runtime binary discovery**: `AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN` > project `init --codex-bin/--dsh-bin` > path-like `bin` in `agents.toml` > `PATH` > known system app-bundle fallbacks. Explicit overrides fail closed.
- Future modes such as desktop `host` delivery plug in as an optional `send` adapter without changing the core state machine.

## Verified CLI Findings (Dec 2026)

Before building v0, we tested the actual installed CLIs on macOS:

1. **Two different `codex` binaries can coexist**:
   - `~/.npm-global/bin/codex` (`0.132.0`) does **not** have `queue`.
   - `/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex` (`0.179.0-alpha.5.1`) **has** `queue --thread ... --message ... --resume`.
   - `agentbus` probes candidates declared by the `send` adapter (`codex queue --help`) and refuses binaries missing `--thread`/`--resume`.
2. **`codex queue --thread` behavior**:
   - **Busy thread**: returns `exit=0` immediately, stores the message in `queue_1.sqlite` without interrupting the active turn, and automatically drains it into a new turn when the current turn finishes.
   - **Idle loaded thread**: drains immediately into a new turn.
   - **Without `--resume` on a `notLoaded` thread**: message sits dormant in `queue_1.sqlite` and starts no turn.
   - **Resume failure**: `codex queue` still exits `0` with `Warning: message was queued, but could not resume thread ...` on stderr. `agentbus` detects that warning, flags `RESUME_WARN` in `ls`, and sends a macOS notification.
3. **`dsh --profile headless` behavior**:
   - `dsh --profile desktop` is rejected (`managed exclusively by the Electron application`).
   - DSH uses `session.lock` per session directory. When an exclusive `flock` write handle is held, headless `--session-id <sid>` exits `1` with JSON stdout: `session "..." is already owned by an active write handle`.
   - `dsh --profile headless` has **no `--model` flag** (model selection lives in the profile). Preflight rejects `--model` and pins a validated profile.
   - `dsh` emits Electron `SecCodeCheckValidity` noise on stderr. `agentbus` classifies failures **only** from structured stdout JSON (`reason.error.code`), defaulting anything unrecognized to `unknown` (`retryable=false`).

## Architecture Guarantees

- **At-least-once wake delivery**: outbox enforces `UNIQUE(run_id, attempt_id, event_type)`; every wake carries `wake_id` and `dedupe_key=<run_id>/<attempt_id>`. Stale `sending` rows are recovered after 60s.
- **Token-bound completion**: `done` requires `--token <ATTEMPT_TOKEN>`. There is no `--current` guess, eliminating timeout/resume overlap misbinding.
- **Atomic claim & bounded queues**: `claim` is a single `BEGIN IMMEDIATE` compare-and-swap with exactly one winner under concurrency. Unclaimed attempts expire at `queued_until` (`queue_timeout_s`, default 1h) as `TIMEOUT` (`failure_class=queue_timeout`) and wake the planner. `claim --run --force` supersedes an active attempt atomically or reopens a cancelled run.
- **Three cancel semantics**: queued -> immediately unclaimable, no wake; running/verifying -> token invalidated in the DB first, then local worker/verify process groups terminated so late `done` is rejected; terminal -> `cancelled` idempotent, other terminal states refused (history immutable).
- **Single LaunchAgent plist**: only `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) is installed on macOS. Async `--verify` workers are spawned detached by the reaper. v0 databases migrate in place on open (schema columns, events backfill, denormalized wait fields cleared).
- **No `done` = never `succeeded`**: git commits and log changes are recorded strictly as diagnostic evidence, never completion signals.

## Security Model for Unattended DSH Runs

Defaults are intentionally conservative:

- `--permission-mode workspace-write` (never `danger-full-access` by default).
- `--approval-policy ask` unless explicitly opted into `never` via `init --dsh-approval-policy never` or `dispatch --approval-policy never`.
- Measured headless behavior with `ask`: there is no approval-response channel in headless mode, so a tool call needing escalation fails closed immediately (`SandboxEscalationError` / `SANDBOX_ESCALATION_UNAVAILABLE`) while the turn completes normally — it does not hang. Use `never` explicitly for unattended runs that must execute escalated tools.
- Always passes `--add-dir <project_root>` (plus `<git_common_dir>` when outside `project_root`).
- Records full `cmd.json`, `stdout.jsonl`, `stderr.log`, and `verify.log` under `~/.agentbus/projects/<id>/logs/` (`0700` dir / `0600` files).
- Note: automatic `git worktree` isolation is planned for v1; in v0, spawn runs in the registered repo root and the single auto-retry on `spawn_timeout` is skipped whenever `HEAD` or dirty state changed.

## Platform Support

- **macOS**: full support, including the launchd reaper (`agentbus init --install-reaper`).
- **Linux**: core CLI/state machine, adapters, fake-worker demo, and the full test suite are platform-independent; the LaunchAgent is macOS-only, so schedule `agentbus _reap` via cron or a systemd timer. CI runs the suite on Ubuntu and macOS with Python 3.11 and 3.13.

## Honest Limitations & Roadmap

- **Pull mode is manually triggered** on dispatch (macOS notification alerts the user). It exists for desktop-only apps or live GUI windows you want to keep using.
- **v0 scope**: `init`, `dispatch` (`pull` default; `spawn` opt-in; `--dry-run`), `claim` (atomic CAS, `--run` resume, `--force` preemption/reopen), `done --token`, `ls`, `cancel` (three semantics), `why`, `doctor`, `demo`, append-only `events` with derived flags, `queue_timeout_s`, `agents.toml` declarative adapters, global `registry.sqlite`, transactional outbox, single `launchd` reaper, detached async verify, v0 in-place DB migration.
- **Planned**: optional desktop `host` delivery adapter, `group` join barrier, automatic `git worktree` isolation (with `worktree_setup_cmd` hook), additional agent adapters.

## License

MIT — see [LICENSE](LICENSE).
