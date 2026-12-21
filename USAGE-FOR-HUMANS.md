# agentbus Usage for Humans

Four operator commands: **`init`**, **`cancel`**, **`doctor`**, **`why`**. The worker commands (`dispatch`, `claim`, `done`, `ls`) and planner acknowledgements (`accept`, `reject`) live in [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md).

## 1. `init` — register a repository

```bash
cd <git-repo>
agentbus init [alias] [--install-reaper] [--queue-timeout 1h] [--lease 30m] \
  [--planner-grace 10m] [--verify-timeout 10m] [--max-retries 1] \
  [--codex-bin <path>] [--dsh-bin <path>]
```

- Registers the repo by canonical `git-common-dir` into `~/.agentbus/registry.sqlite` and creates `~/.agentbus/projects/<alias>/bus.sqlite` (`0700`/`0600`).
- `--install-reaper` installs/reloads the single global LaunchAgent `~/Library/LaunchAgents/com.agentbus.reap.plist` (`StartInterval=30`) that runs timeouts, async verify, outbox retries, and stalled-planner alerts for every registered project. On Linux, schedule `agentbus _reap` with cron/systemd instead.
- Binary paths are discovered at runtime (`AGENTBUS_CODEX_BIN`/`AGENTBUS_DSH_BIN` > `init --codex-bin/--dsh-bin` > `agents.toml` > `PATH` > system app-bundle fallbacks).

### Declarative adapters: `~/.agentbus/agents.toml`

Copy [agents.example.toml](agents.example.toml) to `~/.agentbus/agents.toml` to customize. Each agent declares its own `mode` (`pull` default; `spawn` and `host` opt-in) and optional capabilities:

- **`[agents.<id>.spawn]`** — headless worker launcher (DSH `kind = "dsh-headless"`). Missing => spawn requests degrade to pull mode. Headless spawns always include `--add-dir <project_root>`, `--add-dir ~/.agentbus/projects/<id>/` (so the worker can run `agentbus done` and write logs unattended), and `--add-dir <git_common_dir>` when outside the root.
- **`[agents.<id>.send]`** — message delivery into an existing session: `kind = "codex-queue"` for codex planner wakes, `kind = "dsh-host"` for the optional desktop Host adapter (also used by `dispatch --mode host`). Missing => wakes degrade to notification + pasteable text (`MANUAL_WAKE`).
- **`dsh-host` is optional and best-effort**: it discovers the desktop Host's random loopback port at runtime, derives the auth cookie at call time from `~/.dsh/.credentials.yaml` (never printed), and uses only `session/list` / `session/prompt` (never `session/search`). Any failure — app not running, missing credentials, auth/API error, unmatched session — degrades to notification + printed pasteable text. It is never the default or the only path.

When no file (and no `$AGENTBUS_AGENTS_TOML`) exists, the built-in table matching `agents.example.toml` is used. A present file replaces the built-in table completely (omitted agents/capabilities are absent, which triggers the degradation above).

### Opt-in host mode (`dispatch --to dsh --mode host`)

- Without `--session`, agentbus matches the project cwd against `session/list`, prints the matched session's `title` + `updatedAt`, and **fails closed** on zero matches (`host_session_not_found`) or multiple matches (`host_session_ambiguous`) with candidate lists. A single match older than 24h is also treated as `host_session_ambiguous` (`reason=stale_over_24h`) — never auto-target a stale conversation; pass `--session <SESSION_ID>` explicitly. An explicit `--session` always bypasses auto-match.
- The attempt is created `running` and its token is embedded directly in the injected prompt, so the desktop worker never calls `claim` — it just runs and calls `done --token`.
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

Prints run/attempt state, derived flags, acceptance (`unaccepted` / `accepted` / `rejected` with reason), every recorded event in order (dispatch, queue, claim, verify, host injection, outbox delivery, timeouts, cancel, reopen, stall alerts, accept/reject), outbox delivery attempts, a plain-language `DIAGNOSIS`, and copyable `NEXT` commands. If a wake requires manual delivery (`MANUAL_WAKE`), the full pasteable text is printed under `WAKE TEXT (paste manually)`.

## First-run smoke test

```bash
agentbus demo          # isolated fake planner + fake worker; touches no real sessions or repos
agentbus demo --keep   # keep the temp workspace for inspection
```
