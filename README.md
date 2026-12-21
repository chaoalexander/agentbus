# agentbus

Minimal, project-isolated, zero-polling task bus for coordinating local coding agents (macOS first; core and tests run cleanly on Linux).

- **Zero third-party dependencies**: Python 3.11+ standard library only (`sqlite3`, `subprocess`, `fcntl`, `plistlib`, `tomllib`).
- **No resident daemon**: state lives in SQLite (WAL + `busy_timeout=5000`); a single static `launchd` `StartInterval=30` reaper handles timeouts, async verification, outbox retries, and stalled-planner alerts. On Linux, schedule `agentbus _reap` with cron or a systemd timer.
- **Zero silence**: every task either recovers automatically or fails explicitly and wakes the responsible planner. Unclaimed tasks expire at `queued_until` (`failure_class=queue_timeout`), unacknowledged wakes become `STALLED` until `accept`/`reject` clears them, failed deliveries become `DEAD_OUTBOX`, and a missing send adapter or host failure degrades to notification + pasteable text (`MANUAL_WAKE`) — nothing waits silently.
- **Causal event log**: each project database has an append-only `events` table written in the same transaction as each state change. Flags are derived views; `agentbus why <run_id>` renders the full timeline, diagnosis, and next commands.
- **Strict project isolation**: global `~/.agentbus/registry.sqlite` maps canonical `git-common-dir` to per-project `~/.agentbus/projects/<project_id>/bus.sqlite`. Commands fail closed outside registered repos or on cross-project tokens/run IDs.
- **Declarative adapters (`agents.toml`)**: per-agent `mode` (`pull` default; `spawn` and optional best-effort `host` delivery) with optional `spawn` and `send` capability tables. Missing `spawn` degrades to pull; missing `send` (or a failed host injection) degrades wakes to notification + pasteable text. Binaries are discovered at runtime, never hardcoded to a user path.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the one-page design, [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md) for the agent contract, and [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md) for the human commands.

## Host mode security model (opt-in)

- **Opt-in only, never default or the only path**: every agent defaults to `pull`; host delivery requires `--mode host` or `mode = "host"` in `agents.toml`. If the host/session lookup fails, dispatch degrades to pull; if injection fails, the run stays `running`, a notification fires, and the pasteable prompt is printed and saved.
- **Reads local credentials at call time**: the loopback Host cookie is derived on demand from `~/.dsh/.credentials.yaml` (real payload recipe first, legacy guesses as fallback) and never printed. Cookie/secret material does not appear in `--dry-run` output, `cmd.json`, `why` event details, fallback prompt files, reaper logs, or tracebacks. The adapter's optional connection cache `~/.agentbus/dsh_host.json` is `0600` and can be deleted at any time.
- **Loopback only**: only `127.0.0.1:<random port>` of the local DSH Desktop Host is contacted (port discovered at runtime via local `pgrep`/`lsof`); uses only `session/list` and `session/prompt`, never `session/search`.
- **No outbound network**: nothing is sent off-machine; all discovery, credential derivation, and RPC stay local.
- **Failures degrade**: app closed, no port, missing key, auth/API error, or no/multiple/stale (`updatedAt` > 24h) cwd match all fail closed or degrade to notification + pasteable text. Auto-match always prints the matched session's `title` + `updatedAt`; stale matches require an explicit `--session`.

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

# Opt-in host delivery into a desktop DSH session (best-effort; --session optional when cwd match is unique)
agentbus dispatch --to dsh --mode host [--session <SESSION_ID>] --from codex:<thread-uuid> --prompt-file task.md

# In the worker window (host-mode prompts already carry their attempt token; no claim needed)
agentbus claim --agent dsh
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "Done"

# Inspect, explain, and acknowledge the planner wake (accept or reject clears WAITING_PLANNER/STALLED)
agentbus ls
agentbus why <run-id>            # timeline + DIAGNOSIS + NEXT
agentbus why <run-id> --json     # durable state, derived flags, outbox, timeline
agentbus accept --run <run-id>
agentbus reject --run <run-id> --reason "tests missing"
```

`CODEX_THREAD_ID` injected by Codex shell-tool subprocesses is auto-detected for the caller session, so `--from` may be omitted there. MCP resident servers do not inherit that variable and must pass `--from codex:<thread-uuid>` explicitly.

## Agents, modes, and `agents.toml`

`~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares agents and their adapters; [agents.example.toml](agents.example.toml) is the documented template and matches the built-in defaults. A present file replaces the built-in table completely.

- **`mode` per agent, default `pull`**: manual claim in any live window. `spawn` (fresh headless process) and `host` (inject into a live desktop DSH session) are opt-in via `mode = "..."` or `dispatch --mode ...`. `dispatch --to pull` is a generic manual target.
- **`[agents.<id>.spawn]`**: headless worker launcher (`kind = "dsh-headless"`). If an agent has no spawn adapter, a spawn request degrades to pull and the output reports `degraded`. Spawn argv adds `--add-dir` for the project root, the per-project state dir (`~/.agentbus/projects/<id>/`, so workers can run `agentbus done`/write logs unattended), and git-common-dir when outside the root.
- **`[agents.<id>.send]`**: message delivery into an existing session: `kind = "codex-queue"` for codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter (also used by `dispatch --mode host`). If absent, terminal wakes are marked `manual`, notified, and printed as pasteable text; `ls` shows `MANUAL_WAKE` and `why` prints `WAKE TEXT (paste manually)`.
- **Host mode (`dispatch --to dsh --mode host [--session <id>]`) is best-effort, never default or the only path**: it discovers the app's random loopback port, derives the auth cookie at call time from `~/.dsh/.credentials.yaml` (never printed), and uses only `session/list` + `session/prompt` (never `session/search`). Without `--session`, cwd is matched uniquely via `session/list`; zero/multiple matches fail closed listing candidates. With a target session the attempt starts `running` with its token embedded in the injected prompt (no `claim`); any injection failure keeps the run running, notifies, and prints the pasteable prompt to stderr and `fallback_prompt_path`.
- **One-way session ownership gate**: a DSH session messaged from GUI/Host records `agent-preset/selected` and can never be taken over by headless spawn. Spawn preflight scans `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*` (including `.zstd`) and fails with `session_preset_locked` + manual pull/host fix command (never retry); the wrapper re-checks before launch. Opening a session without sending triggers nothing.
- **Runtime binary discovery**: `AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN` > project `init --codex-bin/--dsh-bin` > path-like `bin` in `agents.toml` > `PATH` > known system app-bundle fallbacks. Explicit overrides fail closed.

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
   - **Resume failure**: `codex queue` still exits `0` with `Warning: message was queued, but could not resume thread ...` on stderr. `agentbus` grades that warning: if a Codex Desktop app-server or daemon process is running (it drains `queue_1.sqlite` itself), it is recorded as informational `RESUME_INFO`; only when no consumer is running is it a true `RESUME_WARN` with a macOS notification.
3. **`dsh --profile headless` behavior**:
   - `dsh --profile desktop` is rejected (`managed exclusively by the Electron application`).
   - DSH uses `session.lock` per session directory. When an exclusive `flock` write handle is held, headless `--session-id <sid>` exits `1` with JSON stdout: `session "..." is already owned by an active write handle`.
   - `dsh --profile headless` has **no `--model` flag** (model selection lives in the profile). Preflight rejects `--model` and pins a validated profile.
   - `dsh` emits Electron `SecCodeCheckValidity` noise on stderr. `agentbus` classifies failures **only** from structured stdout JSON (`reason.error.code`), defaulting anything unrecognized to `unknown` (`retryable=false`).

## Architecture Guarantees

- **At-least-once wake delivery**: outbox enforces `UNIQUE(run_id, attempt_id, event_type)`; every wake carries `wake_id` and `dedupe_key=<run_id>/<attempt_id>`. Stale `sending` rows are recovered after 60s.
- **Token-bound completion**: `done` requires `--token <ATTEMPT_TOKEN>`. There is no `--current` guess, eliminating timeout/resume overlap misbinding.
- **Atomic claim & bounded queues**: `claim` is a single `BEGIN IMMEDIATE` compare-and-swap with exactly one winner under concurrency. Unclaimed attempts expire at `queued_until` (`queue_timeout_s`, default 1h) as `TIMEOUT` (`failure_class=queue_timeout`) and wake the planner. `claim --run --force` supersedes an active attempt atomically or reopens a cancelled run.
- **Explicit planner acceptance**: `accept --run <id>` / `reject --run <id> --reason` append `run_accepted` / `run_rejected` events and clear `WAITING_PLANNER` / `STALLED`; `ls` distinguishes `unaccepted` / `accepted` / `rejected` (the `ACCEPT` column and JSON `acceptance`), so accepted work never raises false STALLED alerts.
- **Snapshot-based spawn auto-retry**: one automatic retry on a spawn timeout is allowed when the attempt's before/after workspace snapshot is unchanged — same `HEAD` and same full `git status --porcelain` text (`start_porcelain` stored on the attempt) — even when the repository already had uncommitted changes before the attempt. Any change to the snapshot skips the retry and wakes the planner.
- **Three cancel semantics**: queued -> immediately unclaimable, no wake; running/verifying -> token invalidated in the DB first, then local worker/verify process groups terminated so late `done` is rejected; terminal -> `cancelled` idempotent, other terminal states refused (history immutable).
- **Single LaunchAgent plist**: only `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) is installed on macOS. Async `--verify` workers are spawned detached by the reaper. v0 databases migrate in place on open (schema columns, events backfill, denormalized wait fields cleared).
- **No `done` = never `succeeded`**: git commits and log changes are recorded strictly as diagnostic evidence, never completion signals.

## Security Model for Unattended DSH Runs

Defaults are intentionally conservative:

- `--permission-mode workspace-write` (never `danger-full-access` by default).
- `--approval-policy ask` unless explicitly opted into `never` via `init --dsh-approval-policy never` or `dispatch --approval-policy never`.
- Measured headless behavior with `ask`: there is no approval-response channel in headless mode, so a tool call needing escalation fails closed immediately (`SandboxEscalationError` / `SANDBOX_ESCALATION_UNAVAILABLE`) while the turn completes normally — it does not hang. Use `never` explicitly for unattended runs that must execute escalated tools.
- Always passes `--add-dir <project_root>`, `--add-dir ~/.agentbus/projects/<id>/` (worker state dir for `agentbus done`/logs), plus `<git_common_dir>` when outside `project_root`.
- Records full `cmd.json`, `stdout.jsonl`, `stderr.log`, `verify.log`, and host fallback prompts under `~/.agentbus/projects/<id>/logs/` (`0700` dir / `0600` files).
- Note: automatic `git worktree` isolation is planned for v1; in v0, spawn runs in the registered repo root and the single auto-retry on `spawn_timeout` is skipped whenever the before/after `HEAD` + `status --porcelain` snapshot changed.

## Platform Support

- **macOS**: full support, including the launchd reaper (`agentbus init --install-reaper`).
- **Linux**: core CLI/state machine, adapters, fake-worker demo, and the full test suite are platform-independent; the LaunchAgent is macOS-only, so schedule `agentbus _reap` via cron or a systemd timer. CI runs the suite on Ubuntu and macOS with Python 3.11 and 3.13.

## Honest Limitations & Roadmap

- **Pull mode is manually triggered** on dispatch (macOS notification alerts the user). It exists for desktop-only apps or live GUI windows you want to keep using.
- **v0 scope**: `init`, `dispatch` (`pull` default; `spawn` and optional best-effort `host` opt-in; `--dry-run`), `claim` (atomic CAS, `--run` resume, `--force` preemption/reopen), `done --token`, `ls` (with `ACCEPT` verdict column), `cancel` (three semantics), `accept` / `reject`, `why`, `doctor`, `demo`, append-only `events` with derived flags, `queue_timeout_s`, `agents.toml` declarative adapters (`codex-queue` / `dsh-headless` / `dsh-host`), session-preset one-way spawn gate, global `registry.sqlite`, transactional outbox, single `launchd` reaper, detached async verify, v0 in-place DB migration.
- **Planned**: `group` join barrier, automatic `git worktree` isolation (with `worktree_setup_cmd` hook), additional agent adapters.

## License

MIT — see [LICENSE](LICENSE).
