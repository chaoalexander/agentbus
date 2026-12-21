# agentbus Usage for Humans

Four human commands: **`init`**, **`cancel`**, **`doctor`**, **`why`**. The four agent-facing commands (`dispatch`, `claim`, `done`, `ls`) live in [USAGE-FOR-AGENTS.md](USAGE-FOR-AGENTS.md).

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

Copy [agents.example.toml](agents.example.toml) to `~/.agentbus/agents.toml` to customize. Each agent declares its own `mode` (`pull` default; `spawn` opt-in) and optional capabilities:

- **`[agents.<id>.spawn]`** — headless worker launcher (DSH `kind = "dsh-headless"`). Missing => spawn requests degrade to pull mode.
- **`[agents.<id>.send]`** — message delivery into an existing session (codex `kind = "codex-queue"`). Missing => wakes degrade to notification + pasteable text (`MANUAL_WAKE`).

When no file (and no `$AGENTBUS_AGENTS_TOML`) exists, the built-in table matching `agents.example.toml` is used. A present file replaces the built-in table completely (omitted agents/capabilities are absent, which triggers the degradation above).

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

Checks Python/runtime, agentbus home, `agents.toml` (source, per-agent spawn/send adapters, binary probes), reaper plist/loaded state (and flags a stale `PYTHONPATH` after moving the checkout), every registered project's bus DB (pending/dead/manual wakes, queue expiry, stalled runs), and caller identity environment. Each problem prints a `fix:` line. Exit code is 1 only when a `fail` check exists.

## 4. `why` — full causal timeline

```bash
agentbus why <run-id> [--json] [--project <id>]
```

Prints run/attempt state, derived flags, every recorded event in order (dispatch, queue, claim, verify, outbox delivery, timeouts, cancel, reopen, stall alerts), outbox delivery attempts, a plain-language `DIAGNOSIS`, and copyable `NEXT` commands. If a wake requires manual delivery (`MANUAL_WAKE`), the full pasteable text is printed under `WAKE TEXT (paste manually)`.

## First-run smoke test

```bash
agentbus demo          # isolated fake planner + fake worker; touches no real sessions or repos
agentbus demo --keep   # keep the temp workspace for inspection
```
