# agentbus

**Status: alpha · macOS-first · single maintainer.** English | [Chinese](README.zh-CN.md) · [Changelog](CHANGELOG.md)

agentbus is a tiny local task bus for coding agents: one agent hands a task to another, the second does the work, and the first is woken with the result and evidence when it is done.

**Runs without DSH or Codex installed.** `agentbus demo` exercises the full loop with a fake planner and fake worker, and `pull` mode works with any agent you can run manually. DSH and Codex integrations are optional, opt-in adapters.

```
  Codex (planner)                 agentbus                    DSH (worker)
  dispatch a task  ─────────▶  durable queue + outbox  ───▶  does the work
  accept / verify  ◀──  ACTION_REQUIRED wake + evidence  ◀──  agentbus done
```

## Quickstart (30-second demo)

```bash
pipx install git+https://github.com/chaoalexander/agentbus.git
agentbus demo        # first command: complete offline loop, no DSH/Codex needed
agentbus doctor      # optional environment check
```

Install once; the first command to run is `agentbus demo`. It takes a few seconds, creates everything in a temp directory, and exits cleanly. `agentbus demo --keep` lets you inspect the workspace. The test suite runs on Linux and macOS.

## What you get

- **Durable handoffs, no daemon to babysit.** State lives in per-project SQLite; a single static `launchd` reaper (or cron/systemd on Linux) handles timeouts, async verify, retries, and stalls. No polling loop for agents to keep alive.
- **Nothing fails silently.** Every task either recovers automatically or surfaces an explicit state: `WAKE_UNCONSUMED`, `STALLED`, `DEAD_OUTBOX`, `MANUAL_WAKE`, `QUEUE_EXPIRED`. Notifications include the exact thread to open.
- **Proof, not assumptions.** `codex queue` exiting `0` or a host API saying `accepted` is not treated as delivery. A wake is only `consumed` when local zero-quota evidence proves it (rollout mtime/size advanced, or a real `turn/start` record appeared).
- **Works inside sandboxes.** When the worker cannot reach the bus DB, `agentbus done` writes a local receipt under `.git/agentbus/receipts/` and the reaper settles it — no approval click needed for `~/.agentbus`.
- **One timeline that explains everything.** Every state change is an append-only event; `agentbus why <run>` shows clocks, evidence strength, outbox attempts, diagnosis, and copyable next commands.
- **Independent projects.** Projects are resolved from `cwd` + `<git-common-dir>/agentbus.json`; cross-project tokens/run IDs fail closed.

## Delivery modes at a glance

- **Pull** — human-triggered on dispatch (a macOS notification alerts you). Needs no adapters and works with any agent that can run `agentbus claim` / `done`.
- **Spawn** — launches a fresh worker. agentbus prefers the `dshx` desktop bridge so the session appears live in the sidebar, and transparently falls back to the headless profile when the bridge is unavailable or cannot express the requested effort.
- **Host** — injects into an existing desktop DSH session via its local Host API. Best-effort and always degrades; never the only delivery path.

## Using it in a real repository

```bash
cd /path/to/your/git/repo
agentbus init --install-reaper --install-agent-rules

# Default pull mode: queues a task for manual claim in a live agent window
agentbus dispatch --to dsh --prompt-file task.md

# Opt-in modes:
agentbus dispatch --to dsh --mode spawn --prompt-file task.md   # fresh DSH worker (dshx preferred, headless fallback)
agentbus dispatch --to dsh --mode host  --prompt-file task.md   # inject into desktop DSH

# Workers / humans:
agentbus claim --agent dsh
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "..."
agentbus ls
agentbus why <run-id>
agentbus accept --run <run-id> --note "verified"
agentbus reject --run <run-id> --reason "tests missing"

# Normally unnecessary inside Codex shells (CODEX_THREAD_ID is auto-detected):
# agentbus dispatch --to dsh --prompt-file task.md --from codex:<thread-uuid>
```

MCP resident servers do not inherit `CODEX_THREAD_ID`; pass `--from codex:<thread-uuid>` explicitly there (or export `AGENTBUS_CALLER`).

## Sample output

Real `agentbus demo` run (paths shortened):

```text
$ agentbus demo --keep
agentbus demo - isolated fake planner (codex) + fake worker (dsh); no real sessions are touched
workspace: /tmp/agentbus-demo-abc123
[1/5] init isolated project
[2/5] dispatch to dsh (spawn) with async verify
[3/5] wait for fake worker -> done -> verify -> wake delivery
[4/5] fake planner inbox received:
thread=demo-thread
  [ACTION_REQUIRED] agentbus run=demo-0001 attempt=demo-0001-a1 status=SUCCEEDED
  delivery=at-least-once wake_id=wake-83ed34b31493 dedupe_key=demo-0001/demo-0001-a1 (if already handled, ignore)
  project=demo failure_class=none retryable=false auto_retries=0/1
  summary: demo fake worker completed | verify passed (exit 0)
  next_action (RUN exactly one of these commands to close the loop; prose-only replies do not clear WAITING_PLANNER):
    - agentbus accept --project demo --run demo-0001 --note "<what you verified>"
    - agentbus reject --project demo --run demo-0001 --reason "<why it is rejected>"
    - agentbus dispatch --project demo --retry-of demo-0001 --prompt-file <fix.md>
[5/5] agentbus why demo-0001
RUN demo-0001  state=succeeded  target=dsh  caller=codex:demo-thread
flags: WAITING_PLANNER
wake_clocks: dispatched=2026-12-21 19:50:40 consume_due=2026-12-21 19:52:10 consumed=2026-12-21 19:50:40 evidence=rollout_advanced strength=strong
TIMELINE (13 events)
  ... spawn_process_started -> verification_requested -> verification_dispatched
  -> verification_command_started -> verification_finished -> attempt_finished
  -> outbox_enqueued -> wake_dispatched -> wake_consumed
demo OK - dispatch -> spawn -> done -> verify -> wake planner is recorded in the event timeline.
```

Real read-only host-mode smoke run, `agentbus why` (identifiers, paths and hashes sanitized):

```text
$ agentbus why my-project-0004
RUN my-project-0004  state=succeeded  target=dsh  caller=codex:01900000-0000-7000-8000-000000000000
attempt my-project-0004-a1 (#1) status=succeeded  mode=host  worker=dsh:session-00000000-0000-7000-8000-000000000000
summary: read-only smoke 0004: HEAD abc123def456, dirty=12
flags: -
acceptance: accepted (note: Verified read-only smoke: HEAD abc123def456, 12 pre-existing untracked entries, matching attempt and consumed wake.)
wake_clocks: dispatched=2026-12-21 18:41:59 consume_due=2026-12-21 18:43:29 consumed=2026-12-21 18:42:07 evidence=rollout_advanced strength=strong

TIMELINE (12 events)
  #33 18:41:29 run_dispatched (host, host_session_dedicated=true)
  #34 18:41:29 attempt_started (via host)
  #35 18:41:29 planner_activity
  #36 18:41:29 host_session_renamed
  #37 18:41:29 host_prompt_sent
  #38 18:41:59 receipt_settled (reaper settled .git/agentbus/receipts/*.json)
  #39 18:41:59 attempt_finished (status=succeeded, cause=worker_done)
  #40 18:41:59 outbox_enqueued (wake_planner)
  #41 18:41:59 wake_dispatched (consume_due=18:43:29)
  #42 18:42:07 wake_consumed (evidence=rollout_advanced, strength=strong)
  #43 18:42:16 run_accepted (by the planner)
  #44 18:42:16 host_session_archived

OUTBOX
  wake-... wake_planner status=consumed attempts=1/5 evidence=rollout_advanced(strong)

DIAGNOSIS
  - attempt my-project-0004-a1 finished status=succeeded failure_class=none retryable=false
  - result was accepted by the planner (acknowledged; no longer waiting)
NEXT
  - accepted; no action is pending
```

## Working precondition: keep the planner window open

This is an operating precondition, not an optional nicety:

- **Planner window/thread open** -> the wake drains and the planner handles it automatically, including running the close-out command.
- **Planner window closed** -> the message is safely held in the Codex queue, `ls`/`why` show `WAKE_UNCONSUMED`, a macOS notification fires with the thread id, and the outbox keeps retrying every 5 minutes. Open the thread and the message drains automatically. Nothing is lost or silent.
- `dispatch` proactively checks for an open Codex desktop window on macOS and warns immediately with `planner_may_be_closed` and the thread id. It records this in the timeline and never blocks dispatch.
- **Every `ACTION_REQUIRED` wake ends with executable commands** — `agentbus accept --project P --run R --note ...`, `agentbus reject --project P --run R --reason ...`, `agentbus dispatch --project P --retry-of R --prompt-file fix.md` — and the planner must finish its turn by running one of them. Prose-only replies do not clear `WAITING_PLANNER` and will eventually raise `STALLED`.
- The same close-out rule is installed into repositories with `agentbus init --install-agent-rules` (a compact, idempotently managed block in `AGENTS.md`). DSH workers need no resident rule: host prompts and `claim` output already embed the attempt token and `done` contract.

## Host mode security model (opt-in)

- **Opt-in only, never default or the only delivery path.** Every agent defaults to `pull`; host delivery requires `--mode host` or `mode = "host"` in `agents.toml`. If host lookup/session creation/injection fails, dispatch degrades to pull or notification + pasteable text, and the run stays inspectable.
- **Reads local credentials at call time.** The loopback Host cookie is derived on demand from `~/.dsh/.credentials.yaml` and never printed. Cookie/secret material does not appear in `--dry-run`, `why`, event data, fallback prompt files, reaper logs, or tracebacks. The optional connection cache `~/.agentbus/dsh_host.json` is `0600` and can be deleted at any time.
- **Loopback only.** Only `127.0.0.1:<random port>` of the local DSH Desktop Host is contacted. It calls six session/workspace endpoints — `session/list`, `session/create`, `session/selectModel`, `session/rename`, `session/prompt`, `workspace/archiveSession` — plus two read-only checks (`session/state`, `session/events`) to confirm a turn actually started, and read-only `models/catalog` for `dsh-options` model/effort discovery. It **never calls `session/search`**.
- **No outbound network.** Nothing is sent off-machine; discovery, credential derivation, and RPC stay local.
- **Failures degrade.** App closed, no port, missing key, auth/API error, or no/multiple/stale (`updatedAt` > 24h) cwd match fail closed or degrade to notification + pasteable text. Default host dispatch creates a dedicated session titled with the run id (`session/create` + `session/rename`); accepting that dedicated run archives it best-effort (`workspace/archiveSession`, never blocks accept). Explicit `--session` and opt-in `--match-cwd` never archive.
- **Acceptance is not consumption.** `session/prompt` returning `accepted: true` only marks a wake `dispatched`. Host consumption requires a new `turn/start` durable record after the pre-dispatch `session/state` cursor.

## Agents, modes, and `agents.toml`

`~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares agents and their adapters; [agents.example.toml](agents.example.toml) matches the built-in defaults. A present file replaces the built-in table completely.

- **`mode` per agent, default `pull`**: manual claim in any live window. **`spawn`** launches a fresh DSH worker — preferring the `dshx` desktop bridge so the session appears live in the sidebar, and transparently falling back to the headless profile when `dshx`/the bridge is unavailable — with `--cwd DIR` selecting the working directory (default: project root). **`host`** injects into a desktop DSH session via its local Host API. Both are opt-in.
- **`[agents.<id>.spawn]`**: DSH launcher (`kind = "dsh-headless"`). Missing spawn adapter degrades spawn requests to pull. Spawn prefers `dshx` (from the `dsh-exec` desktop plugin; discovered via `AGENTBUS_DSHX_BIN`, `PATH`, or the desktop profile) when its loopback bridge is online, passing `--cwd`, `--provider`, `--model`, `--effort`, `--permission`, `--approval`, `--json`, and `--task-file -`; otherwise it falls back to headless (`dsh --profile headless ... --patch <model.yml>`) with `--add-dir` for the task working directory, the per-project state dir (`~/.agentbus/projects/<id>/`), the state root (`~/.agentbus`, containing `registry.sqlite`), and git-common-dir when outside the root. Callers do not choose the transport: dry-run/JSON reports `spawn_transport` + reason.
- **`[agents.<id>.send]`**: wake delivery into an existing session: `kind = "codex-queue"` for Codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter. Missing send adapter degrades wakes to notification + pasteable text (`MANUAL_WAKE`).
- **One-way session ownership gate**: a DSH session messaged from GUI/Host records `agent-preset/selected` and can never be taken over by headless spawn. Spawn preflight scans `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*` (including `.zstd`) and fails with `session_preset_locked` plus a manual pull/host fix command (never retry).
- **Runtime binary discovery**: `AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN` > project `init --codex-bin/--dsh-bin` > path-like `bin` in `agents.toml` > `PATH` > known app-bundle fallbacks. Explicit overrides fail closed.
- **DSH model selection (Codex-decided)**: DSH dispatch defaults to `opencode-go/deepseek-v4.1-flash` (display name “DeepSeek V4.1 Flash 1214”) with `reasoningEffort=high`. Codex can override per dispatch with `--model provider/model` (or a bare model id with provider `opencode-go`), `--reasoning-effort off|minimal|low|medium|high|xhigh|max`, and `--cwd DIR` for spawn/host. Host mode applies the model with `session/selectModel` (explicit dead sessions or invalid models fail fast before creating a run); `dshx` spawn passes provider/model/effort directly (falling back to headless when `dshx` is unavailable or cannot express the effort); headless spawn writes a `0600` per-attempt DSH `--patch` overlay. **Discovery:** agents can run `agentbus dsh-options --json` before dispatch to list the Host model catalog with per-model reasoning efforts, the DSH workspaces/sidebar directories, the effective defaults, and the current spawn transport.
- **Zero-code agent declaration (OpenCode verified)**: `[agents.opencode] mode = "pull"` in `agents.toml` is a complete declarative integration. `dispatch --to opencode` works with zero Python changes; OpenCode claims with `agentbus claim --agent opencode`, runs the task, calls `done`, and the planner receives the wake. Automated spawn for non-DSH CLIs is intentionally not faked with a new adapter: current `spawn.kind = "dsh-headless"` injects DSH-specific `--add-dir` flags, so a generic spawn kind belongs in the configuration layer when a real need appears.

## Human command: `agentbus ls --watch`

`agentbus ls --watch` is a foreground, **read-only** refresh for a terminal (no web panel, no daemon, no plist):

- Opens SQLite with a normal connection + `PRAGMA query_only=ON` (SQL-level write refusal), reusing one connection for the whole watch lifetime; each tick is a standalone autocommit SELECT with a ~500ms busy timeout. It never sets `journal_mode`, runs wake reconciliation, retries outbox, kickstarts the reaper, sends notifications, or writes.
- Safe alongside the reaper: it participates in WAL locking for consistent snapshots; if the database is busy/locked, that tick is skipped, the previous frame is kept, and the next tick retries.
- Default `--interval 3` (accepts `0.5`, `3s`, `500ms`); redraws only when the snapshot changes; urgent flags are highlighted; Ctrl-C exits `0` and restores the cursor.
- Needs a TTY, except `--watch --json` emits one JSON line per tick (NDJSON) for future status-bar integrations.
- Refuses to run when `CODEX_THREAD_ID` / `CODEX_SESSION_ID` is set unless `--force` is passed — it is for humans; agents must never block their turn with it.
- Supports `--all` across registered projects. Full operator docs: [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md).

## Verified CLI findings (Dec 2026)

Before building v0, we tested the installed CLIs on macOS:

1. **Two `codex` binaries**: `~/.npm-global/bin/codex` lacked `queue`; the ChatGPT.app bundled CLI (`0.179.0-alpha.5.1`) has `queue --thread ... --message ... --resume`. `agentbus` probes candidates with `codex queue --help` and refuses unsupported ones.
2. **`codex queue` is not delivery**: busy/idle loaded threads drain normally; `--resume` still exits `0` with a warning when it cannot resume (`Warning: message was queued, but could not resume thread ...`). Desktop app-server is stdio-only, with no connectable `--remote` control socket, so the CLI cannot force-load an unopened thread. agentbus measures local evidence instead (`rollout_advanced` strong, `queue_row_gone` weak) and surfaces `WAKE_UNCONSUMED` + retries.
3. **`dsh --profile headless` / `dshx`**: the headless CLI itself has no `--model` flag, so agentbus selects models by passing a per-attempt `--patch` overlay, with the headless profile defaulting to `opencode-go/deepseek-v4.1-flash` + `high` and credential resolution enabled. When the `dsh-exec` desktop plugin bridge is online, spawn prefers its `dshx` CLI (same task prompt over stdin JSON events; live sidebar session) and falls back to headless automatically if the bridge/CLI is absent or the requested effort (e.g. `max`) is outside the dshx CLI whitelist. `session.lock` failures are classified structurally; Electron `SecCodeCheckValidity` noise on stderr is ignored. A real headless worker could not read `~/.agentbus/registry.sqlite` until the state root was added to `--add-dir`.

## Architecture guarantees

- **Measured wake consumption**: outbox enforces `UNIQUE(run_id, attempt_id, event_type)`; every wake carries `wake_id` and `dedupe_key=<run_id>/<attempt_id>`. Rows move `pending -> sending -> dispatched -> consumed` (strong evidence) or `dispatched -> consumed_weak` (`queue_row_gone` only, not retried) or `dispatched -> unconsumed` after `consume_due_at` (+90s, retried every 5 min). `planner_grace_s` counts only from `consumed_at`. Legacy `sent` rows migrate to `consumed_legacy_unknown` with clocks kept and `consumed_at` NULL; `why` states pre-migration consumption was never measured. `dsh-host` acceptance is not consumption.
- **Token-bound completion + receipts**: `done --token` is the only completion signal; no `--current` guessing. If the DB/registry is unreachable, `done` writes `<git-common-dir>/agentbus/receipts/<token>.json` (`0600`, atomic) and exits 0; the reaper settles it with the same transactional code (`receipt_settled`, async verify supported, malformed/duplicate receipts handled).
- **Atomic claim & bounded queues**: `claim` is a single `BEGIN IMMEDIATE` compare-and-swap with one winner. Unclaimed attempts expire at `queued_until` (`queue_timeout`); `claim --run --force` supersedes an active attempt or reopens a cancelled run.
- **Explicit planner acceptance**: `accept --run <id> [--note ...]` / `reject --run <id> --reason ...` append `run_accepted` / `run_rejected` and clear `WAITING_PLANNER` / `STALLED`. `planner-replied --run <id> --summary ...` records observed reply evidence (summary + source) for `why`.
- **Three cancel semantics**: queued -> unclaimable, no wake; running/verifying -> tokens invalidated, process groups terminated, late `done` rejected; terminal -> `cancelled` idempotent.
- **Single LaunchAgent**: only `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`). Databases migrate in place on open.
- **No `done` = never `succeeded`**: git commits and log changes are diagnostic evidence only.

## Security model for unattended DSH runs

Defaults are intentionally conservative:

- `--permission-mode workspace-write` (never `danger-full-access` by default).
- `--approval-policy ask` unless explicitly opted into `never` via `init --dsh-approval-policy never` or `dispatch --approval-policy never`.
- With `ask`, headless tools needing escalation fail closed immediately (`SANDBOX_ESCALATION_UNAVAILABLE`) instead of hanging; use `never` explicitly for unattended runs that must execute escalated tools.
- Always passes `--add-dir` for the project root, `~/.agentbus/projects/<id>/`, `~/.agentbus` (registry), plus `<git_common_dir>` when outside `project_root`.
- Records `cmd.json`, `stdout.jsonl`, `stderr.log`, `verify.log`, and host fallback prompts under `~/.agentbus/projects/<id>/logs/` (`0700` dirs / `0600` files).

## Language (`AGENTBUS_LANG`)

Runtime human-facing text defaults to English and can be switched to Chinese:

```bash
AGENTBUS_LANG=zh agentbus why <run-id>
AGENTBUS_LANG=zh agentbus ls --watch
```

`AGENTBUS_LANG=zh` localizes macOS notification titles/bodies, `why` text-mode DIAGNOSIS prose, `ls --watch` header/errors, and plain stderr hints. `AGENTBUS_LANG=en` is the default; unknown values silently fall back to English. **JSON output (`--json` and all machine payloads), flag/status/event names, and every message sent to an agent (wake payload, closing rules, close-out commands) are never translated and stay byte-identical across languages.**

## Development

```bash
git clone https://github.com/chaoalexander/agentbus.git
cd agentbus
uv tool install --editable .      # or: python3 -m pip install -e .
python3 -m unittest -v           # 46 tests; Linux + macOS
```

Preferred non-editable install for users: `pipx install git+https://github.com/chaoalexander/agentbus.git`. CI runs the test suite on Ubuntu and macOS with Python 3.11 and 3.13.

## Platform support

- **macOS**: full support, including the launchd reaper and Codex desktop window hint.
- **Linux**: core CLI/state machine, adapters, demo, watch, and tests are platform-independent; schedule `agentbus _reap` with cron or a systemd timer (the LaunchAgent is macOS-only).

## Honest limitations

- **Alpha, macOS-first, single maintainer.** APIs and schemas may still change.
- **Planner window must be open for full unattended wake.** Codex Desktop cannot be force-loaded by the CLI; with the window closed the wake is safely queued, `WAKE_UNCONSUMED` is reported and notified, and it drains when the thread is opened.
- **Pull mode is manually triggered** on dispatch. It exists for desktop-only apps, live GUI windows, or manually driven workers such as the verified OpenCode pull flow.
- **Automated spawn is DSH-only today.** Non-DSH automatic spawn (including OpenCode) is not supported by pure `agents.toml` yet; a generic spawn kind is deferred until real use requires it.
- **Intentionally out of scope for v0.1.0:** web panel / static HTML board, built-in menu-bar app, group join barrier, automatic git worktree isolation, new agent adapters. (`ls --watch` covers the terminal refresh need; `--watch --json` is the status-bar hook.)
- **No third-party dependencies**: Python 3.11+ standard library only.

## License

Source-available under **MITNC-1.0 (MIT + NO CLAUDE License)** — permissive MIT-style terms for everyone except Anthropic, PBC and its affiliates. See [LICENSE](LICENSE) and the upstream license project [the-shop/mitnc](https://github.com/the-shop/mitnc). This is source-available, not OSI open source; the package metadata uses `LicenseRef-MITNC-1.0`.
