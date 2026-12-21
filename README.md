# agentbus

Minimal, project-isolated, zero-polling task bus for coordinating local coding agents (macOS first; core and tests run cleanly on Linux).

- **Zero third-party dependencies**: Python 3.11+ standard library only (`sqlite3`, `subprocess`, `fcntl`, `plistlib`, `tomllib`).
- **No resident daemon**: state lives in SQLite (WAL + `busy_timeout=5000`); a single static `launchd` `StartInterval=30` reaper handles timeouts, async verification, outbox retries, and stalled-planner alerts. On Linux, schedule `agentbus _reap` with cron or a systemd timer.
- **Zero silence + measured wake consumption**: `codex queue` exiting `0` is not proof the planner received the wake. The **primary evidence is `rollout_advanced`**: at `wake_dispatched` agentbus snapshots the thread's rollout mtime+size and only marks `consumed` (strength `strong`) when the rollout file changes. A disappeared `queued_items` row alone is recorded as `consumed_weak` (strength `weak`, `ls` shows `WAKE_CONSUMED_WEAK`) and never upgraded to `consumed` without rollout evidence. Legacy pre-measurement `sent` rows migrate to `consumed_legacy_unknown` and `why` explicitly says 迁移前无消费测量. Until strong evidence arrives `ls`/`why` show `WAITING_CONSUME`; if none arrives by `consume_due_at` (+90s) the run becomes `WAKE_UNCONSUMED`, a macOS notification fires ("有消息等你打开", with the thread id), and the outbox row stays retryable. Unclaimed tasks expire at `queued_until` (`queue_timeout`), unacknowledged consumed wakes become `STALLED` only from `consumed_at + planner_grace_s` until `accept`/`reject` clears them, failed deliveries become `DEAD_OUTBOX`, and a missing send adapter or host failure degrades to notification + pasteable text (`MANUAL_WAKE`).
- **Causal event log**: each project database has an append-only `events` table written in the same transaction as each state change. Flags are derived views; `agentbus why <run_id>` renders the full timeline, diagnosis, and next commands.
- **Strict project isolation via repo marker**: `agentbus init` writes `0600` `<git-common-dir>/agentbus.json`; normal commands resolve the project from **cwd + marker without reading or writing the global registry**. Per-project state lives in `~/.agentbus/projects/<project_id>/bus.sqlite`; the global `~/.agentbus/registry.sqlite` is kept only for the global reaper / cross-project listing. Commands fail closed outside initialized repos or on cross-project tokens/run IDs.
- **Declarative adapters (`agents.toml`)**: per-agent `mode` (`pull` default; `spawn` and optional best-effort `host` delivery) with optional `spawn` and `send` capability tables. Missing `spawn` degrades to pull; missing `send` (or a failed host injection) degrades wakes to notification + pasteable text. Binaries are discovered at runtime, never hardcoded to a user path.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the one-page design, [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md) for the agent contract, and [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md) for the human commands.

## Working precondition: keep the planner window open

This is an operating precondition, not an optional nicety:

- **Planner window/thread open** -> the wake is drained and handled automatically (verified end-to-end by run `0001` and again by the post-fix host run).
- **Planner window closed** -> the message is safely held in the Codex queue, `ls`/`why` show `WAKE_UNCONSUMED`, a macOS notification fires with the thread id ("有消息等你打开"), and the outbox keeps retrying every 5 minutes (verified by run `0003`: the message appeared automatically the moment the thread was opened). Nothing is lost or silent.
- `dispatch` proactively checks for an open Codex desktop window and, when none is detected, warns immediately with `planner_may_be_closed` and the exact thread id to open. It records this in `run_dispatched` and never blocks the dispatch.
- **Every `ACTION_REQUIRED` wake ends with executable close-out commands** — `agentbus accept --project P --run R --note ...`, `agentbus reject --project P --run R --reason ...`, `agentbus dispatch --project P --retry-of R --prompt-file fix.md` — and the planner MUST finish its turn by running one of them. A prose-only reply does not clear `WAITING_PLANNER` and will eventually raise `STALLED`.

## Host mode security model (opt-in)

- **Opt-in only, never default or the only path**: every agent defaults to `pull`; host delivery requires `--mode host` or `mode = "host"` in `agents.toml`. If the host/session lookup fails, dispatch degrades to pull; if injection fails, the run stays `running`, a notification fires, and the pasteable prompt is printed and saved.
- **Reads local credentials at call time**: the loopback Host cookie is derived on demand from `~/.dsh/.credentials.yaml` (real payload recipe first, legacy guesses as fallback) and never printed. Cookie/secret material does not appear in `--dry-run` output, `cmd.json`, `why` event details, fallback prompt files, reaper logs, or tracebacks. The adapter's optional connection cache `~/.agentbus/dsh_host.json` is `0600` and can be deleted at any time.
- **Loopback only**: only `127.0.0.1:<random port>` of the local DSH Desktop Host is contacted (port discovered at runtime via local `pgrep`/`lsof`); uses only `session/list` and `session/prompt`, never `session/search`.
- **No outbound network**: nothing is sent off-machine; all discovery, credential derivation, and RPC stay local.
- **Dedicated session by default**: host dispatch calls `session/create` (cwd = project root) and `session/rename` (title = `run_id`); if creation fails it degrades to pull. After a terminal outcome is accepted, the dedicated session is archived best-effort (`workspace/archiveSession`, never blocks accept). Explicit `--session` and `--match-cwd` never archive.
- **Host acceptance is not host consumption**: `session/prompt` returning `accepted: true` only marks a wake `dispatched`. Host wake consumption requires a new `turn/start` record after the pre-dispatch `session/state` cursor (read from durable events), because a provider failure can happen right after acceptance.
- **Failures degrade**: app closed, no port, missing key, auth/API error, or no/multiple/stale (`updatedAt` > 24h) cwd match all fail closed or degrade to notification + pasteable text. Opt-in `--match-cwd` always prints the matched session's `title` + `updatedAt`; stale matches require an explicit `--session`.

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

# Opt-in host delivery: default creates a dedicated desktop DSH session titled <run_id> (best-effort, degrades to pull)
# Optional: --session <id> targets an existing session; --match-cwd opts into legacy cwd matching (24h stale rule)
agentbus dispatch --to dsh --mode host [--session <SESSION_ID> | --match-cwd] --from codex:<thread-uuid> --prompt-file task.md

# In the worker window (host-mode prompts already carry their attempt token; no claim needed)
agentbus claim --agent dsh
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "Done"

# Inspect, explain, and acknowledge the planner wake (accept or reject clears WAITING_PLANNER/STALLED)
agentbus ls
agentbus why <run-id>            # timeline + DIAGNOSIS + NEXT
agentbus why <run-id> --json     # durable state, derived flags, outbox, timeline
agentbus accept --run <run-id> [--note "optional acceptance note"]
agentbus reject --run <run-id> --reason "tests missing"
agentbus planner-replied --run <run-id> --summary "<observed reply>" [--source human_window_confirmation]
```

Inside a sandboxed worker (workspace-write) the bus DB or global registry may be unreachable. `agentbus done` then degrades to writing `0600` `.git/agentbus/receipts/<token>.json` inside the repo (no approval click, no escalation) and exits 0 with `receipt_fallback: true`; the reaper settles the receipt into the bus DB on its next 30s sweep (`receipt_settled` event, verify included).

`CODEX_THREAD_ID` injected by Codex shell-tool subprocesses is auto-detected for the caller session, so `--from` may be omitted there. MCP resident servers do not inherit that variable and must pass `--from codex:<thread-uuid>` explicitly.

## Agents, modes, and `agents.toml`

`~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares agents and their adapters; [agents.example.toml](agents.example.toml) is the documented template and matches the built-in defaults. A present file replaces the built-in table completely.

- **`mode` per agent, default `pull`**: manual claim in any live window. `spawn` (fresh headless process) and `host` (inject into a live desktop DSH session) are opt-in via `mode = "..."` or `dispatch --mode ...`. `dispatch --to pull` is a generic manual target.
- **`[agents.<id>.spawn]`**: headless worker launcher (`kind = "dsh-headless"`). If an agent has no spawn adapter, a spawn request degrades to pull and the output reports `degraded`. Spawn argv adds `--add-dir` for the project root, the per-project state dir (`~/.agentbus/projects/<id>/`, so workers can run `agentbus done`/write logs unattended), the state root (`~/.agentbus`, so workers can read `registry.sqlite`), and git-common-dir when outside the root.
- **`[agents.<id>.send]`**: message delivery into an existing session: `kind = "codex-queue"` for codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter (also used by `dispatch --mode host`). If absent, terminal wakes are marked `manual`, notified, and printed as pasteable text; `ls` shows `MANUAL_WAKE` and `why` prints `WAKE TEXT (paste manually)`.
- **Host mode (`dispatch --to dsh --mode host [--session <id> | --match-cwd]`) is best-effort, never default or the only path**: it discovers the app's random loopback port, derives the auth cookie at call time from `~/.dsh/.credentials.yaml` (never printed), and uses only `session/create`, `session/rename`, `session/list`, `session/prompt`, and (on accept of a dedicated run) `workspace/archiveSession` — never `session/search`. By default it creates a dedicated session for the run (title = `run_id`); creation failure degrades to pull. `--match-cwd` opts into cwd matching via `session/list` (zero/multiple matches fail closed; a sole match older than 24h fails as `stale_over_24h`). Explicit `--session` targets an existing session. In all host cases the attempt starts `running` with its token embedded in the injected prompt (no `claim`); any injection failure keeps the run running, notifies, and prints the pasteable prompt to stderr and `fallback_prompt_path`.
- **One-way session ownership gate**: a DSH session messaged from GUI/Host records `agent-preset/selected` and can never be taken over by headless spawn. Spawn preflight scans `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*` (including `.zstd`) and fails with `session_preset_locked` + manual pull/host fix command (never retry); the wrapper re-checks before launch. Opening a session without sending triggers nothing.
- **Runtime binary discovery**: `AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN` > project `init --codex-bin/--dsh-bin` > path-like `bin` in `agents.toml` > `PATH` > known system app-bundle fallbacks. Explicit overrides fail closed.
- **Zero-code agent declaration (OpenCode verified)**: `[agents.opencode] mode = "pull"` in `agents.toml` is a complete declarative integration — `dispatch --to opencode` works with zero Python changes (verified end-to-end: OpenCode CLI claimed via `agentbus claim --agent opencode`, completed a read-only task, called `done`; wake consumed and auto-accepted by the open planner window). Automated spawn for non-DSH CLIs is intentionally not hacked in with a new adapter: current `spawn.kind = "dsh-headless"` injects DSH-specific `--add-dir` flags, so a generic spawn kind belongs in the configuration layer if/when needed.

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
   - **Resume failure / unconsumed wakes**: `codex queue` still exits `0` with `Warning: message was queued, but could not resume thread ...` on stderr. This warning is recorded as a raw diagnostic, never as proof of delivery. agentbus measures consumption locally (zero quota): `queued_items` row for this `wake_id` disappears, or the thread's rollout file mtime/size advances. Due at +90s with no evidence -> `WAKE_UNCONSUMED` + macOS notification (thread id, "有消息等你打开") + retry every 5 min; `outbox` stays re-deliverable. No `RESUME_WARN`/`RESUME_INFO` flags exist anymore.
   - **15-minute probe result (Dec 2026)**: `codex queue --remote` accepts `ws://`, `wss://`, `unix://`, `unix://PATH`, but the Codex Desktop app-server is spawned with stdio pipes only (no TCP listener), `~/.codex/app-server-control/app-server-control.sock` does not exist, and `~/.codex/ipc/ipc.sock` refuses connections (`ECONNREFUSED`). There is therefore no connectable endpoint to force-load an unopened desktop thread from `codex queue --resume`; unattended auto-wake remains impossible from the CLI alone until Codex exposes a control socket. agentbus deliberately surfaces `WAKE_UNCONSUMED` instead of pretending success. (`--remote` probes under an isolated `CODEX_HOME` created no queue rows.)
3. **`dsh --profile headless` behavior**:
   - `dsh --profile desktop` is rejected (`managed exclusively by the Electron application`).
   - DSH uses `session.lock` per session directory. When an exclusive `flock` write handle is held, headless `--session-id <sid>` exits `1` with JSON stdout: `session "..." is already owned by an active write handle`.
   - `dsh --profile headless` has **no `--model` flag** (model selection lives in the profile). Preflight rejects `--model` and pins a validated profile.
   - `dsh` emits Electron `SecCodeCheckValidity` noise on stderr. `agentbus` classifies failures **only** from structured stdout JSON (`reason.error.code`), defaulting anything unrecognized to `unknown` (`retryable=false`).

## Architecture Guarantees

- **At-least-once wake delivery with a measured third clock**: outbox enforces `UNIQUE(run_id, attempt_id, event_type)`; every wake carries `wake_id` and `dedupe_key=<run_id>/<attempt_id>`. Rows move `pending -> sending -> dispatched -> consumed` (strong: `rollout_advanced` for Codex, `host_turn_started` for DSH Host), or `dispatched -> consumed_weak` (`queue_row_gone` only), or `dispatched -> unconsumed` after `consume_due_at` (+90s) then retry every 5 min. `planner_grace_s` counts only from confirmed `consumed_at`. Stale `sending` rows are recovered after 60s. Legacy `sent` rows migrate to `consumed_legacy_unknown` (clocks kept, `consumed_at` NULL, `why` notes 迁移前无消费测量); previously mis-migrated `host_accepted` rows are re-dispatched for measurement. `dsh-host` acceptance is **not** consumption.
- **Executable wake actions**: every wake template (succeeded / failed / blocked / gate_failed / timeout / unconsumed retry) carries the same three complete close-out commands (`accept --note`, `reject --reason`, `dispatch --retry-of`) and a closing rule to RUN one of them; `planner_replied` records observed window replies as evidence for `why` without replacing structured acknowledgement.
- **Token-bound completion**: `done` requires `--token <ATTEMPT_TOKEN>`. There is no `--current` guess, eliminating timeout/resume overlap misbinding. The worker contract is now **write a file**: when the bus DB/registry is unreachable (sandbox), `done` writes `<git-common-dir>/agentbus/receipts/<token>.json` (`0600`, atomic, append-idempotent); the reaper settles receipts with the same transactional code as direct `done` (`receipt_settled` event, async verify support, duplicates ignored, malformed/mismatched receipts quarantined), so unattended workers never need an approval click for `~/.agentbus`.
- **Atomic claim & bounded queues**: `claim` is a single `BEGIN IMMEDIATE` compare-and-swap with exactly one winner under concurrency. Unclaimed attempts expire at `queued_until` (`queue_timeout_s`, default 1h) as `TIMEOUT` (`failure_class=queue_timeout`) and wake the planner. `claim --run --force` supersedes an active attempt atomically or reopens a cancelled run.
- **Explicit planner acceptance**: `accept --run <id> [--note ...]` / `reject --run <id> --reason ...` append `run_accepted` / `run_rejected` events and clear `WAITING_PLANNER` / `STALLED`; `ls` distinguishes `unaccepted` / `accepted` / `rejected` (the `ACCEPT` column and JSON `acceptance`), so accepted work never raises false STALLED alerts. Accepting a dedicated host-mode run archives its session best-effort (`host_session_archived` / `host_session_archive_failed`).
- **Snapshot-based spawn auto-retry**: one automatic retry on a spawn timeout is allowed when the attempt's before/after workspace snapshot is unchanged — same `HEAD` and same full `git status --porcelain` text (`start_porcelain` stored on the attempt) — even when the repository already had uncommitted changes before the attempt. Any change to the snapshot skips the retry and wakes the planner.
- **Three cancel semantics**: queued -> immediately unclaimable, no wake; running/verifying -> token invalidated in the DB first, then local worker/verify process groups terminated so late `done` is rejected; terminal -> `cancelled` idempotent, other terminal states refused (history immutable).
- **Single LaunchAgent plist**: only `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) is installed on macOS. Async `--verify` workers are spawned detached by the reaper. v0 databases migrate in place on open (schema columns, events backfill, denormalized wait fields cleared).
- **No `done` = never `succeeded`**: git commits and log changes are recorded strictly as diagnostic evidence, never completion signals.

## Security Model for Unattended DSH Runs

Defaults are intentionally conservative:

- `--permission-mode workspace-write` (never `danger-full-access` by default).
- `--approval-policy ask` unless explicitly opted into `never` via `init --dsh-approval-policy never` or `dispatch --approval-policy never`.
- Measured headless behavior with `ask`: there is no approval-response channel in headless mode, so a tool call needing escalation fails closed immediately (`SandboxEscalationError` / `SANDBOX_ESCALATION_UNAVAILABLE`) while the turn completes normally — it does not hang. Use `never` explicitly for unattended runs that must execute escalated tools.
- Always passes `--add-dir <project_root>`, `--add-dir ~/.agentbus/projects/<id>/` (worker state dir for bus DB/logs), `--add-dir ~/.agentbus` (state root containing `registry.sqlite`, measured necessary: without it a real headless worker failed with `registry_read_failed: unable to open database file`), plus `<git_common_dir>` when outside `project_root`. If the worker still cannot reach the DB/registry it calls `agentbus done` from cwd inside the repo; the marker + receipt fallback path needs only repo write access (`.git/agentbus/receipts/`), not `~/.agentbus`.
- Records full `cmd.json`, `stdout.jsonl`, `stderr.log`, `verify.log`, and host fallback prompts under `~/.agentbus/projects/<id>/logs/` (`0700` dir / `0600` files).
- Note: automatic `git worktree` isolation is planned for v1; in v0, spawn runs in the registered repo root and the single auto-retry on `spawn_timeout` is skipped whenever the before/after `HEAD` + `status --porcelain` snapshot changed.

## Platform Support

- **macOS**: full support, including the launchd reaper (`agentbus init --install-reaper`).
- **Linux**: core CLI/state machine, adapters, fake-worker demo, and the full test suite are platform-independent; the LaunchAgent is macOS-only, so schedule `agentbus _reap` via cron or a systemd timer. CI runs the suite on Ubuntu and macOS with Python 3.11 and 3.13.

## Honest Limitations & Roadmap

- **Pull mode is manually triggered** on dispatch (macOS notification alerts the user). It exists for desktop-only apps or live GUI windows you want to keep using.
- **Planner window must be open for full unattended wake**: Codex Desktop cannot be force-loaded by the CLI (measured Dec 2026: its app-server uses stdio pipes; no loopback/Unix control endpoint is exposed), so `codex queue --resume` may warn and leave the wake queued until the thread is opened. When the window is closed agentbus reports `WAKE_UNCONSUMED` + notification and keeps retrying; when it is open the wake drains and the planner runs the close-out command automatically. See "Working precondition" above.
- **v0 scope**: `init` (repo marker `.git/agentbus.json`), `dispatch` (`pull` default; `spawn` and optional best-effort `host` opt-in; host default dedicated session; `--match-cwd`; `planner_may_be_closed` hint; `--dry-run`), `claim` (atomic CAS, `--run` resume, `--force` preemption/reopen; split into small functions), `done --token` (+ sandbox receipt fallback), `ls` (with `ACCEPT` verdict column), `cancel` (three semantics), `accept` (`--note`) / `reject`, `planner-replied`, `why`, `doctor`, `demo`, append-only `events` with derived flags, measured wake clocks (`wake_dispatched_at`/`consume_due_at`/`consumed_at`) + evidence strength (`rollout_advanced` strong / `queue_row_gone` weak / `host_turn_started` strong / legacy unknown), `WAKE_UNCONSUMED` retry, executable wake `next_action` commands, `queue_timeout_s`, `agents.toml` declarative adapters (`codex-queue` / `dsh-headless` / `dsh-host`), session-preset one-way spawn gate, global `registry.sqlite`, transactional outbox, single `launchd` reaper, receipt settlement, detached async verify, v0 in-place DB migration.
- **Planned**: `group` join barrier, automatic `git worktree` isolation (with `worktree_setup_cmd` hook), additional agent adapters.

## License

MIT — see [LICENSE](LICENSE).
