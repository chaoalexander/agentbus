# agentbus Usage for Agents

Project-isolated, zero-polling task bus for local coding agents. Run inside the target git repository or pass `--project <id>`; anywhere else commands fail closed.

Agents only need four commands: **`dispatch`**, **`claim`**, **`done`**, **`ls`**. Human operators use `init`, `cancel`, `doctor`, and `why` — those are documented separately in [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md).

## Caller identity (`caller_session_id`)

`dispatch` needs to know who to wake: `<agent>:<session_id>`, currently `codex:<thread-uuid>`.

Precedence:
1. `--from codex:<thread-uuid>` (explicit, always wins)
2. `AGENTBUS_CALLER=codex:<thread-uuid>` (exported env)
3. `CODEX_THREAD_ID` auto-detected — Codex injects this into shell-tool subprocesses, so plain Codex shell calls can omit `--from`.

**MCP caveat:** MCP resident servers are long-lived processes that do **not** inherit `CODEX_THREAD_ID`; they must pass `--from codex:<thread-uuid>` explicitly (or export `AGENTBUS_CALLER`). With none of the three present, `dispatch` fails closed with `missing_caller` (exit 2).

## 1. `dispatch` — hand off a task, then stop your turn

```bash
# Default: pull mode (manual claim inside the target agent's live window)
agentbus dispatch --to dsh --prompt-file task.md [--verify "<cmd>"] [--queue-timeout 10m]

# Opt-in spawn mode: agentbus launches a fresh headless worker (only if a spawn adapter is configured)
agentbus dispatch --to dsh --mode spawn --prompt-file task.md [--verify "<cmd>"]

# Generic manual pull target
agentbus dispatch --to pull --prompt-file task.md

# Print the exact command that would run; creates no run and sends no wake
agentbus dispatch --to dsh --mode spawn --prompt-file task.md --dry-run
```

- **`pull` is the default for every agent** (`agents.toml` can set `mode = "spawn"` per agent). `--mode spawn` without a configured spawn adapter **degrades to pull**: the JSON output reports `requested_mode: "spawn"`, `dispatch_mode: "pull"`, and a `degraded` reason. Spawn-only flags (`--model`, `--profile`, `--session-id`, `--permission-mode`, `--approval-policy`) are rejected in pull mode rather than silently ignored.
- `--model` is always rejected for DSH: its headless CLI has no `--model` flag; model choice is pinned by profile.
- Every task must be claimed before `queued_until` (`--queue-timeout`, default 60m). If nobody claims it, the reaper or the next `claim` records `TIMEOUT` (`failure_class=queue_timeout`) and wakes the caller — nothing waits silently.
- If the caller agent has no `send` adapter declared, dispatch still succeeds and adds a warning: terminal wakes will degrade to notification + pasteable text (`MANUAL_WAKE`).
- On preflight error (exit code `2`), read the JSON `error_code` and `fix_command` and retry in the same turn.

## 2. `claim` — take a queued pull task or resume a run

```bash
agentbus claim [--run <run-id>] [--agent <name>] [--session <sid>] [--json] [--force]
```

- Without `--run`, claims the oldest queued pull task. Claiming is atomic: concurrent claims have exactly one winner; losers get `no_pull_task` or `claim_lost`.
- With `--run <run-id>`, opens a new attempt on that run (resume) and keeps the original caller callback. Works for terminal runs; add `--force` to reopen a cancelled run or supersede an active attempt.
- Expired queued tasks are never handed out: explicit `claim --run` returns `queue_expired` (exit 1) and records the timeout; auto `claim` expires expired heads and continues to the next valid task.
- Queued `spawn` attempts belong to their wrapper and need `--force` (`attempt_not_claimable` otherwise).
- Prints the prompt and **copy-pasteable `agentbus done --token <TOKEN> ...` commands**.

## 3. `done` — report the outcome with the attempt token

```bash
agentbus done --token <ATTEMPT_TOKEN> --status succeeded|failed|blocked \
  --summary "<one-line outcome>" [--commit <sha>] [--evidence <log-path>]
```

- Use the token printed by `claim` (or injected in a spawn prompt). Never guess the active attempt.
- Never report `succeeded` if required steps or tests failed.
- Exiting without calling `done` yields `ORPHANED` or `TIMEOUT`, never `SUCCEEDED`.
- Duplicate `done` for the same recorded attempt is ignored without sending another wake.
- Late `done` after `TIMEOUT`, cancellation, or preemption is rejected (`attempt_already_closed`): `claim --run <run-id>` first to open a new attempt (add `--force` if the run was cancelled).
- When the caller has no `send` adapter, `done` still records the outcome, marks the wake `manual` (`MANUAL_WAKE`), notifies, and prints the pasteable wake text to stderr.

## 4. `ls` — inspect status

```bash
agentbus ls [--all] [--json] [--project <id>]
```

Flags are derived from the event log and outbox:

| Flag | Meaning |
|---|---|
| `WAITING_PLANNER` | terminal wake delivered; waiting for that caller to act within `planner_grace_s` |
| `STALLED` | `WAITING_PLANNER` passed `planner_grace_s`; reaper records a `stalled_alert` |
| `QUEUE_EXPIRED` | queued attempt passed `queued_until`; reaper/claim will mark `TIMEOUT` |
| `OUTBOX_PENDING` | wake delivery pending or being retried |
| `DEAD_OUTBOX` | wake delivery exhausted retries; fix the channel and act manually |
| `MANUAL_WAKE` | no `send` adapter for the target agent; wake text must be pasted manually |
| `RESUME_WARN` | codex accepted the wake but its `--resume` emitted a warning |

## Handling `ACTION_REQUIRED` Wake Messages

Wake delivery is **at-least-once**. Every message carries:
- `wake_id` and `dedupe_key=<run_id>/<attempt_id>` — **if you already handled that key, ignore the duplicate**.
- `status`, `failure_class`, `retryable`, git delta, evidence path, and `next_action` commands.
- Even failures (`FAILED`, `GATE_FAILED`, `BLOCKED`, `TIMEOUT`, `ORPHANED`) wake the caller once with evidence.
