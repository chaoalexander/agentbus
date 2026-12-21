# agentbus Usage for Humans

Five operator commands: **`init`**, **`cancel`**, **`doctor`**, **`why`**, **`ls --watch`**. The worker commands (`dispatch`, `claim`, `done`, `ls`) and planner acknowledgements (`accept`, `reject`, `planner-replied`) live in [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md).

**Working precondition:** keep the planner window/thread open (Codex desktop) for fully unattended wake handling. With the window open, wakes drain and the planner runs the close-out command automatically; with it closed, messages are safely queued, flagged `WAKE_UNCONSUMED` + notified after 90s, and drained when the thread is opened. `dispatch` warns `planner_may_be_closed` with the thread id when no Codex window is detected.

## 1. `init` — register a repository

```bash
cd <git-repo>
agentbus init [alias] [--install-reaper] [--install-agent-rules] \
  [--queue-timeout 1h] [--lease 30m] [--planner-grace 10m] \
  [--verify-timeout 10m] [--max-retries 1] \
  [--codex-bin <path>] [--dsh-bin <path>]
```

- Registers the repo by canonical `git-common-dir` into `~/.agentbus/registry.sqlite`, creates `~/.agentbus/projects/<alias>/bus.sqlite` (`0700`/`0600`), and writes the repo marker `<git-common-dir>/agentbus.json` (`0600`). Normal commands resolve the project from **cwd + marker** and never read the global registry; the registry is used by the global reaper/doctor and explicit cross-project `--project` lookups.
- `--install-reaper` installs/reloads the single global LaunchAgent `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) that runs timeouts, async verify, outbox retries, and stalled-planner alerts for every registered project. On Linux, schedule `agentbus _reap` with cron/systemd instead.
- `--install-agent-rules` idempotently creates or updates a marked block (`<!-- agentbus:begin --> ... <!-- agentbus:end -->`, <= 8 lines) in the repository-root `AGENTS.md`. Existing surrounding content is preserved; an existing block is updated in place; re-running leaves the file unchanged. The block contains the dispatch command without an explicit caller flag (Codex auto-detects `CODEX_THREAD_ID`), the `ACTION_REQUIRED` close-out rule, the `done --token` contract, and "no `--watch` for agents". DSH workers need no resident rule: host-injected prompts and `claim` output already include the token and done contract.
- Binary paths are discovered at runtime (`AGENTBUS_CODEX_BIN`/`AGENTBUS_DSH_BIN` > `init --codex-bin/--dsh-bin` > `agents.toml` > `PATH` > system app-bundle fallbacks).

### Declarative adapters: `~/.agentbus/agents.toml`

Copy [agents.example.toml](agents.example.toml) to `~/.agentbus/agents.toml` to customize. Each agent declares its own `mode` (`pull` default; `spawn` and `host` opt-in) and optional capabilities:

- **`[agents.<id>.spawn]`** — DSH worker launcher (`kind = "dsh-headless"`). Missing => spawn requests degrade to pull mode. Spawn prefers `dshx` (the `dsh-exec` desktop plugin bridge; live session in the sidebar) and automatically falls back to headless when the bridge/CLI is unavailable or cannot express the requested reasoning effort. Headless spawns always include `--add-dir` for the task working directory (default project root, or `--cwd DIR`), `~/.agentbus/projects/<id>/` (so the worker can run `agentbus done` and write logs unattended), `~/.agentbus` (so the worker can read `registry.sqlite`; measured necessary), and `<git_common_dir>` when outside the root. OpenCode is supported declaratively in `pull` mode with zero Python changes (`[agents.opencode] mode = "pull"`); automated spawn for non-DSH CLIs is deferred to a generic config-layer spawn kind (no adapter hack).
- **`[agents.<id>.send]`** — message delivery into an existing session: `kind = "codex-queue"` for codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter (also used by `dispatch --mode host`). Missing => wakes degrade to notification + pasteable text (`MANUAL_WAKE`). All wake text ends with three executable close-out commands (`accept` / `reject` / `dispatch`) and the rule to RUN one; prose-only replies do not clear `WAITING_PLANNER`. Codex wakes are measured: `codex queue` exit 0 only moves the row to `dispatched`; strong consumption is `rollout_advanced` (rollout mtime/size snapshot taken at dispatch), while `queue_row_gone` alone is only `consumed_weak`. Host `accepted: true` is likewise only `dispatched`; host consumption requires a new `turn/start` record. Without strong evidence by +90s the run shows `WAKE_UNCONSUMED`, notifies, and keeps retrying; migrated legacy `sent` rows are `consumed_legacy_unknown` (pre-migration consumption was never measured).
- **`dsh-host` is optional and best-effort**: it discovers the desktop Host's random loopback port at runtime, derives the auth cookie at call time from `~/.dsh/.credentials.yaml` (never printed), and uses exactly six session/workspace operations — `session/list`, `session/create`, `session/selectModel`, `session/rename`, `session/prompt`, `workspace/archiveSession` — plus two read-only checks (`session/state`, `session/events`) to confirm a turn started and read-only `models/catalog` for `dsh-options`; it **never** calls `session/search`. Any failure — app not running, missing credentials, auth/API error, unmatched session — degrades to notification + printed pasteable text. It is never the default or the only path.

When no file (and no `$AGENTBUS_AGENTS_TOML`) exists, the built-in table matching `agents.example.toml` is used. A present file replaces the built-in table completely (omitted agents/capabilities are absent, which triggers the degradation above).

### DSH model selection

- Default model: `opencode-go/deepseek-v4.1-flash` (DeepSeek V4.1 Flash 1214) with `--reasoning-effort high`.
- Override per dispatch: `--model provider/model` (bare model id uses provider `opencode-go`) and `--reasoning-effort off|minimal|low|medium|high|xhigh|max`. Applies to both spawn and host. Spawn prefers `dshx` (`--cwd`, `--provider`, `--model`, `--effort`, `--permission`, `--approval`) and falls back to headless (a `0600` per-attempt `--patch` file) when `dshx`/its bridge is unavailable or the effort is outside the dshx CLI whitelist; host calls `session/selectModel`.
- `--cwd DIR` chooses the task working directory for spawn and dedicated/`--match-cwd` host sessions (default project root); explicit host `--session` rejects `--cwd` (`host_cwd_unsupported`). Invalid paths fail `cwd_not_found` / `cwd_not_directory`.
- Discover options from the live Host: `agentbus dsh-options --json` lists the flattened model catalog with per-model reasoning efforts, DSH workspace/sidebar directories, effective defaults, and current spawn transport (`models` comes from read-only `models/catalog`; workspaces from the desktop workspace store). `--json` output never includes bridge tokens or credentials.
- Explicit/matched host sessions are validated during model selection before a run is created: dead sessions fail fast with `host_session_not_found`; model errors fail with `host_model_select_failed` rather than waiting for the lease timeout.

### Opt-in host mode (`dispatch --to dsh --mode host`)

- **Default (no `--session`, no `--match-cwd`)**: agentbus creates a dedicated desktop session (`session/create` with `cwd = selected working directory (default project root)`) and renames it to the `run_id` (`session/rename`). If session creation fails, dispatch degrades to pull (queued/claimable, `degraded` explains why). After a terminal outcome is accepted, the dedicated session is archived best-effort via `workspace/archiveSession`; `accept` never fails because of archive errors.
- **Opt-in `--match-cwd`**: matches the project cwd against `session/list`, prints the matched session's `title` + `updatedAt`, and **fails closed** on zero matches (`host_session_not_found`) or multiple matches (`host_session_ambiguous`) with candidate lists. A single match older than 24h is also treated as `host_session_ambiguous` (`reason=stale_over_24h`) — never auto-target a stale conversation; pass `--session <SESSION_ID>` explicitly. Explicit `--session` always bypasses auto-match and is never archived.
- The attempt is created `running` and its token is embedded directly in the injected prompt, so the desktop worker never calls `claim` — it just runs and calls `done --token`. If the DB is unreachable inside the worker sandbox, `done` writes `.git/agentbus/receipts/<token>.json` and the reaper settles it (`receipt_settled`); no approval click for `~/.agentbus` is needed.
- `pull` remains the default; host is an accelerator for a live desktop session.

### One-way session ownership gate (spawn)

A DSH session messaged from the GUI/Host records `agent-preset/selected` and the headless one-shot runner permanently refuses it. Spawn preflight scans `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*` for that event (including `.zstd` logs): if found, dispatch fails with `session_preset_locked` and a pull/host fix command — **do not retry spawn**. Opening a session without sending triggers nothing, and after quitting the App a never-messaged session can still be taken over. The spawn wrapper repeats the check before launch. An unreadable session log fails closed with `session_preset_check_failed`.

## 2. `cancel` — three exact semantics

```bash
agentbus cancel --run <run-id> [--reason "<text>"] [--project <id>]
```

1. **Queued** -> cancelled immediately (`outcome=cancelled_queued`), never claimable, no planner wake.
2. **Running / verifying** -> the attempt token is invalidated in the database first, then local worker/verify process groups are terminated; any late `done` is rejected; no planner wake (`outcome=cancelled_active`).
3. **Terminal** -> `cancelled` is idempotent (`already_cancelled`); any other terminal state is refused (`run_not_cancellable`), history is immutable. Reopen a cancelled run only with `agentbus claim --run <run-id> --agent <name> --force`.

## 3. `doctor` — health check

```bash
agentbus doctor [--project <id>] [--json]
```

Checks Python/runtime, agentbus home, `agents.toml` (source, per-agent spawn/send adapters, binary probes; `dsh-host` is reported as declared best-effort), reaper plist/loaded state (and flags a stale `PYTHONPATH` after moving the checkout), the current/selected repository's `AGENTS.md` agentbus rules block (warns with `fix: agentbus init --install-agent-rules` when missing), every registered project's bus DB (pending/dead/manual wakes, queue expiry, stalled runs), and caller identity environment. Each problem prints a `fix:` line. Exit code is 1 only when a `fail` check exists.

## 4. `why` — full causal timeline

```bash
agentbus why <run-id> [--json] [--project <id>]
```

Prints run/attempt state, derived flags, acceptance (`unaccepted` / `accepted` / `rejected` with reason/note), wake clocks (`wake_clocks:` — `wake_dispatched_at`, `consume_due_at`, `consumed_at`, `evidence`, `strength`), `planner_may_be_closed`, every recorded event in order (dispatch, queue, claim, verify, host session renamed/archived, outbox dispatch, wake consumed/consumed_weak/unconsumed, planner_replied, receipt settlement, timeouts, cancel, reopen, stall alerts, accept/reject), outbox delivery attempts + evidence, a plain-language `DIAGNOSIS`, and copyable `NEXT` commands. If a wake was not consumed within 90s (`WAKE_UNCONSUMED`), the diagnosis names the exact codex thread to open; weak-only evidence shows `WAKE_CONSUMED_WEAK`; legacy migrated rows note that pre-migration consumption was never measured; observed planner replies show their summary and source; if a wake requires manual delivery (`MANUAL_WAKE`), the full pasteable text is printed under `WAKE TEXT (paste manually)`. `why` first runs a zero-quota local wake reconciliation.

## 5. `ls --watch` — read-only terminal refresh (humans only)

```bash
agentbus ls --watch [--interval 3] [--all] [--project <id>] [--force]
agentbus ls --watch --json [--interval 3] [--all]   # NDJSON, one object per tick
```

- **Read-only by contract**: opens one SQLite connection per watched project for the whole watch lifetime with `PRAGMA query_only=ON` (SQL-level write refusal); it never sets `journal_mode`, never runs wake reconciliation, outbox retries, reaper kickstart, notifications, or any write. Each tick is a standalone autocommit SELECT with a ~500ms busy timeout. `why` does run local reconciliation first — `--watch` deliberately does not reuse that path.
- **Safe concurrently with the reaper**: uses a normal WAL-participating connection for consistent snapshots; if the DB is busy/locked, that refresh is skipped, the previous frame is kept, and the next tick retries.
- **Foreground terminal loop, not a service**: no plist, no daemon. Redraws use ANSI clear-screen; the snapshot is hashed so unchanged content is not redrawn (no flicker). Header shows last-redraw timestamp, interval, project scope, and `read-only, Ctrl-C to quit`.
- `--interval` defaults to `3` seconds; accepts bare seconds (`0.5`), `s` (`3s`) or `ms` (`500ms`). Positive finite values only.
- Only actionable flags are highlighted: `WAKE_UNCONSUMED`, `STALLED`, `DEAD_OUTBOX`, `MANUAL_WAKE`, `PLANNER_MAY_BE_CLOSED`. Other text stays plain.
- **Ctrl-C exits 0**, restores the cursor, resets color, and leaves no ANSI state behind.
- Non-TTY (pipes, cron, CI) fails with an error and tells you to use plain `agentbus ls`, except `--watch --json`, which prints one compact JSON object per tick (NDJSON: `ok`, `generated_at`, `interval_s`, `read_only`, `all`, `runs`) for future xbar/SwiftBar-style integrations.
- **Agent guard**: if `CODEX_THREAD_ID` or `CODEX_SESSION_ID` is set, `--watch` refuses with "for humans; agents must use plain `agentbus ls`" unless `--force` is given. Agents must never use `--watch` (it blocks their turn); see [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md).
- Supports `--all` across registered projects (read-only registry query).

## 6. Language (`AGENTBUS_LANG`)

```bash
AGENTBUS_LANG=zh agentbus why <run-id>
AGENTBUS_LANG=zh agentbus ls --watch
AGENTBUS_LANG=zh agentbus doctor
```

- `AGENTBUS_LANG=zh` switches human-facing runtime text to Chinese; default is `en`; unknown values silently fall back to `en`.
- Localized: macOS notification titles/bodies, `why` text-mode DIAGNOSIS prose (and human-readable NEXT prose), `ls --watch` header/errors, plain stderr hints, and the `fix:` label in doctor text output.
- **Never localized (byte-identical across languages)**: all `--json` output and machine payloads, command/flag/status/event names, DB/log contents, and every message sent to an agent (wake payload, closing rule, close-out commands).

## First-run smoke test

```bash
agentbus demo          # isolated fake planner + fake worker; touches no real sessions or repos
agentbus demo --keep   # keep the temp workspace for inspection
```
