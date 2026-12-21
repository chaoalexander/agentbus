# agentbus Architecture (one page)

**Core invariant:** any task either recovers automatically or fails explicitly and wakes the responsible planner; nothing sits silently stuck.

## Data & processes

- Global registry `~/.agentbus/registry.sqlite` maps canonical `git-common-dir` to `project_id`.
- Per-project `~/.agentbus/projects/<id>/bus.sqlite` (WAL, `busy_timeout=5000`, `0600`): tables `runs`, `attempts`, `outbox`, `events`, `counters`. Prompts and logs live beside it (`0700` dirs / `0600` files).
- No resident daemon. One static LaunchAgent `com.agentbus.reap` (`StartInterval=30`) runs `agentbus _reap` across registered projects; CLI commands opportunistically kickstart it and drain the outbox. On Linux, schedule `agentbus _reap` via cron or a systemd timer.
- **Core vs plugins:** core modules (`store`, `events`, `cli`, `reaper`, `preflight`, `wake`, `verify`, `registry`, `config`, `runtime`, `agents`, `doctor`, `demo`) implement the agent-agnostic state machine; `adapters/` holds agent-specific protocols (`codex.py` send, `dsh.py` spawn), wired through declarative `agents.toml` entries.

## State & causal timeline

- `runs.state`: `queued -> running -> verifying -> terminal` (`succeeded | failed | blocked | gate_failed | timeout | orphaned | cancelled`). Manual resume, forced preemption, or reopen creates a new `attempt`.
- `attempts.status`: `queued -> running -> verifying -> terminal` plus the reaper-owned `timing_out` step. Each attempt has a unique token; `done --token` is the only completion signal. Git commits without `done` are diagnostic evidence only.
- `events` is append-only and written in the same transaction as each state change: `run_dispatched`, `attempt_queued`, `planner_activity`, `attempt_started`, `verification_requested/dispatched/command_started/finished`, `attempt_finished`, `outbox_enqueued/sent/retry/dead/recovered/manual`, `lease_expired`, `queue_expired`, `attempt_superseded`, `run_cancelled`, `run_reopened`, `stalled_alert`.
- User-facing flags are **derived** from durable rows + events (never mutable denormalized flags): `WAITING_PLANNER` (terminal wake sent to caller, no newer `planner_activity` event from that caller), `STALLED` (past `planner_grace_s`), `QUEUE_EXPIRED`, `OUTBOX_PENDING`, `DEAD_OUTBOX`, `MANUAL_WAKE`, `RESUME_WARN`.
- `agentbus why <run_id>` renders state, derived flags, the full event timeline, outbox attempts, a plain-language diagnosis, and copyable next commands.

## Delivery, recovery, atomicity

- Outbox enqueue is transactional with terminal state transitions; `UNIQUE(run_id, attempt_id, event_type)` prevents duplicates inside agentbus. Delivery is at-least-once with `wake_id` + `dedupe_key=<run_id>/<attempt_id>`. Sent rows are never resent; rows stuck in `sending` are recovered after 60s; failures back off, then become `DEAD_OUTBOX` with a notification. If the target agent has no `send` adapter, the wake is marked `manual` (`MANUAL_WAKE`), notified, and printed as pasteable text — explicit, never silent.
- `claim` is one `BEGIN IMMEDIATE` compare-and-swap: concurrent claims produce exactly one winner. Unclaimed attempts expire at `queued_until` (`queue_timeout_s`, default 1h) via the reaper or at the next claim boundary -> `TIMEOUT` (`queue_timeout`) + wake. `claim --run <id> --force` atomically supersedes an active attempt (request-time `claimed_at_ns` guard blocks concurrent forced double-wins) and can reopen a cancelled run.
- Reaper sweep: starts detached async verify workers, enforces verify timeout/crash, finishes leftover `timing_out` attempts, expires running leases (one auto-retry for spawn only when HEAD and dirty count are unchanged), detects dead spawn PIDs, expires queued attempts, respawns stuck queued spawn wrappers, records idempotent `stalled_alert` events, drains the outbox.
- `cancel` has three semantics: (1) queued -> immediately unclaimable, no wake; (2) running/verifying -> token invalidated first in the DB, then local worker/verify process groups terminated, late `done` rejected; (3) terminal -> `cancelled` is idempotent, any other terminal state is refused (history immutable).
- v0 databases migrate in place on open (`_migrate_bus`): add new columns/indexes, give legacy queued attempts deadlines, backfill causal baseline events, clear old denormalized wait fields.

## Agents, modes, caller identity

- `~/.agentbus/agents.toml` (or `$AGENTBUS_AGENTS_TOML`) declares per agent `mode` (`pull` default, `spawn` opt-in) and optional `spawn` / `send` command templates. Built-in defaults match `agents.example.toml`; a present file replaces them completely.
- **Modes:** `pull` = manual claim in any live window (default for every agent). `spawn` = agentbus launches a fresh headless process via the declared spawn adapter; if an agent has no spawn adapter, a spawn request degrades to pull and says so. Missing `send` adapter degrades wakes to manual paste text. `host` (optional, DSH desktop Host API `session/prompt`) plugs in as a `send` adapter without changing the core.
- Binary lookup is runtime-only: env override (`AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN`) > project `init --codex-bin/--dsh-bin` > path-like `bin` in `agents.toml` > `PATH` > known system app-bundle fallbacks.
- Caller identity is `codex:<thread-uuid>`: explicit `--from` > `AGENTBUS_CALLER` > `CODEX_THREAD_ID` (injected into Codex shell-tool subprocesses). MCP resident servers do not inherit `CODEX_THREAD_ID` and must pass `--from` explicitly. One live session has exactly one driver (GUI/Host or headless).

## Security

- Headless DSH defaults: profile `headless`, `--permission-mode workspace-write`, `--approval-policy ask`; with `ask`, a tool call needing escalation fails closed immediately (`SANDBOX_ESCALATION_UNAVAILABLE`) instead of hanging, so `never` is an explicit opt-in for unattended tool use. `--model` is rejected because DSH headless has no such flag.
- Project isolation is fail-closed by `git-common-dir`; cross-project tokens and run IDs are rejected. No secrets are stored in agentbus databases; any host authentication is derived at call time and never printed.
