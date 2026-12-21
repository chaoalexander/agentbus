# agentbus Usage for Humans

Four operator commands: **`init`**, **`cancel`**, **`doctor`**, **`why`**. The worker commands (`dispatch`, `claim`, `done`, `ls`) and planner acknowledgements (`accept`, `reject`, `planner-replied`) live in [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md).

**Working precondition:** keep the planner window/thread open (Codex desktop) for fully unattended wake handling. With the window open, wakes drain and the planner runs the close-out command automatically; with it closed, messages are safely queued, flagged `WAKE_UNCONSUMED` + notified after 90s, and drained when the thread is opened. `dispatch` warns `planner_may_be_closed` with the thread id when no Codex window is detected.

## 1. `init` — register a repository

```bash
cd <git-repo>
agentbus init [alias] [--install-reaper] [--queue-timeout 1h] [--lease 30m] \
  [--planner-grace 10m] [--verify-timeout 10m] [--max-retries 1] \
  [--codex-bin <path>] [--dsh-bin <path>]
```

- Registers the repo by canonical `git-common-dir` into `~/.agentbus/registry.sqlite`, creates `~/.agentbus/projects/<alias>/bus.sqlite` (`0700`/`0600`), and writes the repo marker `<git-common-dir>/agentbus.json` (`0600`). Normal commands resolve the project from **cwd + marker** and never read the global registry; the registry is used by the global reaper/doctor and explicit cross-project `--project` lookups.
- `--install-reaper` installs/reloads the single global LaunchAgent `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) that runs timeouts, async verify, outbox retries, and stalled-planner alerts for every registered project. On Linux, schedule `agentbus _reap` with cron/systemd instead.
- Binary paths are discovered at runtime (`AGENTBUS_CODEX_BIN`/`AGENTBUS_DSH_BIN` > `init --codex-bin/--dsh-bin` > `agents.toml` > `PATH` > system app-bundle fallbacks).

### Declarative adapters: `~/.agentbus/agents.toml`

Copy [agents.example.toml](agents.example.toml) to `~/.agentbus/agents.toml` to customize. Each agent declares its own `mode` (`pull` default; `spawn` and `host` opt-in) and optional capabilities:

- **`[agents.<id>.spawn]`** — headless worker launcher (DSH `kind = "dsh-headless"`). Missing => spawn requests degrade to pull mode. Headless spawns always include `--add-dir <project_root>`, `--add-dir ~/.agentbus/projects/<id>/` (so the worker can run `agentbus done` and write logs unattended), `--add-dir ~/.agentbus` (so the worker can read `registry.sqlite`; measured necessary), and `--add-dir <git_common_dir>` when outside the root.
- **`[agents.<id>.send]`** — message delivery into an existing session: `kind = "codex-queue"` for codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter (also used by `dispatch --mode host`). Missing => wakes degrade to notification + pasteable text (`MANUAL_WAKE`). All wake text ends with three executable close-out commands (`accept` / `reject` / `dispatch`) and the rule to RUN one; prose-only replies do not clear `WAITING_PLANNER`. Codex wakes are measured: `codex queue` exit 0 only moves the row to `dispatched`; strong consumption is `rollout_advanced` (rollout mtime/size snapshot taken at dispatch), while `queue_row_gone` alone is only `consumed_weak`. Host `accepted: true` is likewise only `dispatched`; host consumption requires a new `turn/start` record. Without strong evidence by +90s the run shows `WAKE_UNCONSUMED`, notifies, and keeps retrying; migrated legacy `sent` rows are `consumed_legacy_unknown` (迁移前无消费测量).
- **`dsh-host` is optional and best-effort**: it discovers the desktop Host's random loopback port at runtime, derives the auth cookie at call time from `~/.dsh/.credentials.yaml` (never printed), and uses only `session/create`, `session/rename`, `session/list`, `session/prompt`, and (on accept of a dedicated session) `workspace/archiveSession` — never `session/search`. Any failure — app not running, missing credentials, auth/API error, unmatched session — degrades to notification + printed pasteable text. It is never the default or the only path.

When no file (and no `$AGENTBUS_AGENTS_TOML`) exists, the built-in table matching `agents.example.toml` is used. A present file replaces the built-in table completely (omitted agents/capabilities are absent, which triggers the degradation above).

### Opt-in host mode (`dispatch --to dsh --mode host`)

- **Default (no `--session`, no `--match-cwd`)**: agentbus creates a dedicated desktop session (`session/create` with `cwd = project root`) and renames it to the `run_id` (`session/rename`). If session creation fails, dispatch degrades to pull (queued/claimable, `degraded` explains why). After a terminal outcome is accepted, the dedicated session is archived best-effort via `workspace/archiveSession`; `accept` never fails because of archive errors.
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

Checks Python/runtime, agentbus home, `agents.toml` (source, per-agent spawn/send adapters, binary probes; `dsh-host` is reported as declared best-effort), reaper plist/loaded state (and flags a stale `PYTHONPATH` after moving the checkout), every registered project's bus DB (pending/dead/manual wakes, queue expiry, stalled runs), and caller identity environment. Each problem prints a `fix:` line. Exit code is 1 only when a `fail` check exists.

## 4. `why` — full causal timeline

```bash
agentbus why <run-id> [--json] [--project <id>]
```

Prints run/attempt state, derived flags, acceptance (`unaccepted` / `accepted` / `rejected` with reason/note), wake clocks (`wake_clocks:` — `wake_dispatched_at`, `consume_due_at`, `consumed_at`, `evidence`, `strength`), `planner_may_be_closed`, every recorded event in order (dispatch, queue, claim, verify, host session renamed/archived, outbox dispatch, wake consumed/consumed_weak/unconsumed, planner_replied, receipt settlement, timeouts, cancel, reopen, stall alerts, accept/reject), outbox delivery attempts + evidence, a plain-language `DIAGNOSIS`, and copyable `NEXT` commands. If a wake was not consumed within 90s (`WAKE_UNCONSUMED`), the diagnosis names the exact codex thread to open; weak-only evidence shows `WAKE_CONSUMED_WEAK`; legacy migrated rows note 迁移前无消费测量; observed planner replies show their summary and source; if a wake requires manual delivery (`MANUAL_WAKE`), the full pasteable text is printed under `WAKE TEXT (paste manually)`. `why` first runs a zero-quota local wake reconciliation.

## First-run smoke test

```bash
agentbus demo          # isolated fake planner + fake worker; touches no real sessions or repos
agentbus demo --keep   # keep the temp workspace for inspection
```
