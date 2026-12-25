# agentbus Usage for Agents

Project-isolated, zero-polling task bus for local coding agents. Run inside the target git repository or pass `--project <id>`; anywhere else commands fail closed.

Worker agents need four commands: **`dispatch`**, **`claim`**, **`done`**, **`ls`** (plus the two planner acknowledgements **`accept`** / **`reject`** after an `ACTION_REQUIRED` wake). Before targeting DSH, **`dsh-options --json`** lists available models/reasoning efforts and working directories. Human operators use `init`, `cancel`, `doctor`, and `why` — documented separately in [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md).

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

# Opt-in spawn mode: agentbus launches a fresh DSH worker (requires [agents.dsh.spawn]); prefers dshx, falls back to headless
agentbus dispatch --to dsh --mode spawn --prompt-file task.md [--verify "<cmd>"]

# Opt-in host mode: default creates a dedicated desktop DSH session titled <run_id>
# Optional: --session <id> targets an existing session; --match-cwd opts into cwd matching (24h stale rule)
agentbus dispatch --to dsh --mode host [--session <SESSION_ID> | --match-cwd] --prompt-file task.md

# Generic manual pull target
agentbus dispatch --to pull --prompt-file task.md

# Print the exact command/request that would run; creates no run and sends no wake
agentbus dispatch --to dsh --mode spawn --prompt-file task.md --dry-run
```

- **`pull` is the default for every agent**; `spawn` and `host` are opt-in per agent in `agents.toml` (`mode = "spawn" | "host"`) or via `--mode`. `--mode spawn` without a configured spawn adapter degrades to pull (`requested_mode`/`dispatch_mode`/`degraded` in JSON). `--profile`, `--permission-mode`, `--approval-policy` are spawn-only and rejected in pull/host mode. `--model`, `--reasoning-effort`, and `--cwd` are accepted in spawn/host mode (not pull); callers never pick the spawn transport.
- **Spawn prefers `dshx` then headless.** When the desktop `dsh-exec` plugin bridge is online, spawn runs `dshx` (live session in the desktop sidebar) with `--cwd`, `--provider`, `--model`, `--effort`, `--permission`, `--approval`, `--json`, `--task-file -`. If `dshx`/the bridge is unavailable (or the requested effort is outside its `off|low|medium|high|xhigh` whitelist), it transparently falls back to `dsh --profile headless` with a per-attempt `--patch` model file. Dry-run and dispatch JSON report `spawn_transport` and `spawn_transport_reason`; same caller flags work for both.
- **`--cwd DIR`** selects the task working directory for spawn and host dedicated/`--match-cwd` sessions (default: project root). In host mode an explicit existing `--session` keeps its own cwd, so combining it with `--cwd` fails with `host_cwd_unsupported`; invalid paths fail with `cwd_not_found` / `cwd_not_directory`.
- **Spawn never takes over a GUI-owned session.** Before launching with `--session-id <SID>`, preflight inspects that DSH session's event log for `agent-preset/selected`. If present (the session has been messaged from the GUI/Host), dispatch fails with `session_preset_locked` and a manual pull/host fix command — **do not retry spawn**. Merely opening a session records nothing; quitting the App still allows takeover.
- **Host mode is best-effort.** By default (no `--session`, no `--match-cwd`), agentbus calls `session/create` with the working directory (project root unless `--cwd`) and renames the new session to the `run_id` (`session/rename`); if session creation fails, dispatch degrades to pull (`degraded` explains why, run is queued/claimable). `session/prompt` returning `accepted: true` is only dispatch acknowledgement, **never consumption**: host wake consumption is recorded only when a new `turn/start` durable record appears after the pre-dispatch `session/state` cursor. Host uses six session/workspace endpoints (`session/list`, `session/create`, `session/selectModel`, `session/rename`, `session/prompt`, `workspace/archiveSession`), read-only `session/state`/`session/events`, and read-only `models/catalog` for `dsh-options`; it never calls `session/search`. With an explicit or `--match-cwd` session, `session/selectModel` runs before the run is created: `session/not-found` fails immediately as `host_session_not_found`, and model API errors fail as `host_model_select_failed` instead of waiting for lease timeout. With `--match-cwd`, agentbus calls `session/list` and matches sessions by the project cwd, printing the matched `title` + `updatedAt`; zero matches (`host_session_not_found`), multiple matches, or a single match whose `updatedAt` is older than 24h (`host_session_ambiguous`, `details.reason=stale_over_24h`) fail closed listing candidates — pass `--session <SESSION_ID>` explicitly. Explicit `--session` targets an existing session and bypasses listing. When a session is known, the attempt is created `running` with its token embedded in the injected prompt, so the worker does **not** call `claim`; if injection fails after the run is created, the run stays `running`, a notification is sent, and the full pasteable prompt (token included) is printed to stderr and saved to `fallback_prompt_path`. Dedicated sessions are archived best-effort when the planner accepts the run. Host is never the default/only path.
- **DSH model selection**: default model is `opencode-go/deepseek-v4.1-flash` (DeepSeek V4.1 Flash 1214) with `reasoningEffort=high`. Override per dispatch with `--model provider/model` (bare model id defaults to provider `opencode-go`) and `--reasoning-effort off|minimal|low|medium|high|xhigh|max`. Host mode applies it via `session/selectModel`; `dshx` spawn passes it directly; headless spawn adds a per-attempt `--patch` overlay (so `--model` never needs to be rejected even though the headless CLI itself has no such flag).
- **Discover DSH choices first (optional):** `agentbus dsh-options --json` returns `default_model`, `default_reasoning_effort`, `reasoning_effort_choices`, `default_cwd`, `cwd_choices`, `workspaces` (persisted DSH desktop sidebar directories), `models` (flattened catalog from Host `models/catalog`, each with `id`, `provider`, `model`, `name`, `efforts`, `reasoning_efforts`, `default_effort`, `badge`), plus `spawn_transport` / `dshx`. Omit flags when the defaults are fine. If the Host is offline, models are empty with `host_available: false` / `catalog_error` but defaults and workspaces are still reported.
- Every queued task must be claimed before `queued_until` (`--queue-timeout`, default 60m). If nobody claims it, the reaper or the next `claim` records `TIMEOUT` (`failure_class=queue_timeout`) and wakes the caller — nothing waits silently.
- If the caller agent has no `send` adapter declared, dispatch still succeeds and adds a warning: terminal wakes will degrade to notification + pasteable text (`MANUAL_WAKE`).
- **Planner window precondition + hint**: on macOS, when dispatch cannot detect an open Codex desktop window it immediately prints and records `planner_may_be_closed` with the exact thread id (the wake stays queued until you open that thread). It never blocks dispatch; the wake is safely held in queue, becomes `WAKE_UNCONSUMED` with a notification after 90s, and drains automatically once the thread is opened. Keep the planner window open for unattended handling.
- On preflight error (exit code `2`), read the JSON `error_code` and `fix_command` and retry in the same turn.

## 2. `claim` — take a queued pull task or resume a run

```bash
agentbus claim [--run <run-id>] [--agent <name>] [--session <sid>] [--json] [--force]
```

- Without `--run`, claims the oldest queued pull task. Claiming is atomic: concurrent claims have exactly one winner; losers get `no_pull_task` or `claim_lost`. Host attempts are already `running` (token embedded) and are never claimed.
- With `--run <run-id>`, opens a new attempt on that run (resume) and keeps the original caller callback. Works for terminal runs; add `--force` to reopen a cancelled run or supersede an active attempt.
- Expired queued tasks are never handed out: explicit `claim --run` returns `queue_expired` (exit 1) and records the timeout; auto `claim` expires expired heads and continues to the next valid task.
- Queued `spawn` attempts belong to their wrapper and need `--force` (`attempt_not_claimable` otherwise).
- Prints the prompt and **copy-pasteable `agentbus done --token <TOKEN> ...` commands**.

## 3. `done` — report the outcome with the attempt token

```bash
agentbus done --token <ATTEMPT_TOKEN> --status succeeded|failed|blocked \
  --summary "<one-line outcome>" [--commit <sha>] [--evidence <log-path>]
```

- Use the token from `claim`, a spawn prompt, or the injected host/fallback prompt. Never guess the active attempt.
- **Sandboxed worker contract (write a file)**: if the bus DB is unreachable (workspace-write sandbox: `~/.agentbus` readable but not writable; the DELETE-journal registry stays readable), `agentbus done` writes `0600` `<git-common-dir>/agentbus/receipts/<token>.json` inside the repo and exits 0 with `receipt_fallback: true`. Do **not** retry or request sandbox escalation — the reaper settles the receipt on its next sweep (`receipt_settled`). Project resolution uses cwd + `.git/agentbus.json`; from a task cwd outside the repo it reads the global registry instead, which needs no directory writes, so escalation is never required.
- Never report `succeeded` if required steps or tests failed.
- Exiting without calling `done` yields `ORPHANED` or `TIMEOUT`, never `SUCCEEDED`.
- Duplicate `done` for the same recorded attempt is ignored without sending another wake.
- Late `done` after `TIMEOUT`, cancellation, or preemption is rejected (`attempt_already_closed`): `claim --run <run-id>` first to open a new attempt (add `--force` if the run was cancelled).
- When the caller has no `send` adapter (or `dsh-host` delivery fails), `done` still records the outcome, marks the wake `manual` (`MANUAL_WAKE`), notifies, and prints the pasteable wake text to stderr.

## 4. `ls` — inspect status and verdict

```bash
agentbus ls [--all] [--json] [--project <id>]
```

**Never use `agentbus ls --watch` from an agent — it is an interactive foreground loop that blocks your turn forever (until Ctrl-C).** Agents must use plain `agentbus ls` or `agentbus ls --json`. The CLI refuses `--watch` when `CODEX_THREAD_ID` or `CODEX_SESSION_ID` is set unless `--force` is passed; do not pass `--force`. (`--watch --json` NDJSON exists only for external human/status-bar tools, not for agents waiting on a task.)

Each terminal non-cancelled run carries an `ACCEPT` column / `acceptance` JSON field: `unaccepted`, `accepted`, or `rejected` (with `acceptance_reason`). Flags are derived from the event log and outbox:

| Flag | Meaning |
|---|---|
| `WAITING_CONSUME` | wake dispatched (`codex queue` exit 0 or host `accepted: true`) but no strong consumption evidence yet; due at `wake_dispatched_at + 90s` |
| `WAKE_UNCONSUMED` | `consume_due_at` passed with no evidence (`queued_items` row still present / rollout unchanged; host: no new `turn/start`); notified + retried every 5 min; open the codex thread |
| `WAKE_CONSUMED_WEAK` | only weak evidence: `queued_items` row disappeared but rollout did not advance (`consumed_weak`, strength `weak`); NOT confirmed consumed, no planner SLA yet |
| `WAITING_PLANNER` | **strong** consumption confirmed (Codex: `rollout_advanced` mtime/size; DSH Host: `host_turn_started` new `turn/start`); waiting for that caller to acknowledge within `planner_grace_s` from `consumed_at` |
| `STALLED` | `consumed_at + planner_grace_s` passed; reaper records a `stalled_alert` |
| `PLANNER_MAY_BE_CLOSED` | dispatch detected no open Codex desktop window; wake will stay queued until the recorded thread is opened |
| `QUEUE_EXPIRED` | queued attempt passed `queued_until`; reaper/claim will mark `TIMEOUT` |
| `OUTBOX_PENDING` | wake delivery pending/sending or being retried (including an `unconsumed` retry) |
| `DEAD_OUTBOX` | wake delivery exhausted retries; fix the channel and act manually |
| `MANUAL_WAKE` | no automatic `send` path / host delivery failed; wake text must be pasted manually |

## Repo agent rules (`AGENTS.md`)

`agentbus init --install-agent-rules` idempotently adds/updates a marked block (<= 8 lines) in the repository root `AGENTS.md`; `doctor` checks it and prints `fix: agentbus init --install-agent-rules` when missing. The block intentionally omits an explicit caller flag (Codex auto-detects `CODEX_THREAD_ID`) and restates the close-out and no-`--watch` rules. DSH workers need no resident rule: host-injected prompts and `claim` output already include the attempt token and `done` contract.

## 5. Planner acknowledgements — `accept` / `reject` / `planner-replied`

```bash
agentbus accept --run <run-id> [--note "<optional acceptance note>"]
agentbus reject --run <run-id> --reason "<why it is rejected>"
```

- After a terminal outcome and its wake, acknowledge the result with `accept` or `reject` (reason required and non-empty). Both append `run_accepted` / `run_rejected` events and clear `WAITING_PLANNER` / `STALLED` — an accepted task never raises a false STALLED alert.
- Only terminal non-cancelled runs can be accepted or rejected (`run_not_terminal` / `run_cancelled` otherwise). Rejecting records the verdict but does not rewrite run history; dispatch a `--retry-of <run-id>` run or resume manually if rework is needed.
- `ls` distinguishes all three: `unaccepted` / `accepted` / `rejected`. `accept --note` stores the note in the `run_accepted` event (`acceptance_note`). Accepting a dedicated host-mode run archives its session best-effort (explicit `--session`/`--match-cwd` sessions are never archived).
- **Receiving `ACTION_REQUIRED` closes the loop only with a command.** Every wake template (success, failed, blocked, gate_failed, timeout, unconsumed retry) carries the same three complete executable commands in `next_action`, and you MUST finish your turn by RUNNING exactly one of them:
  1. `agentbus accept --project <P> --run <R> --note "<what you verified>"`
  2. `agentbus reject --project <P> --run <R> --reason "<why it is rejected>"`
  3. `agentbus dispatch --project <P> --retry-of <R> --prompt-file <fix.md>`
  A prose-only reply does not clear `WAITING_PLANNER`, does not acknowledge the wake, and will escalate to `STALLED`.
- `agentbus planner-replied --run <R> --summary "<reply text>" [--source human_window_confirmation]` appends a `planner_replied` event so `why` can show observed reply evidence (summary + source). It is evidence only; it does NOT replace accept/reject/dispatch.

## Handling `ACTION_REQUIRED` Wake Messages

Wake delivery is **at-least-once**. Every message carries:
- `wake_id` and `dedupe_key=<run_id>/<attempt_id>` — **if you already handled that key, ignore the duplicate**.
- `status`, `failure_class`, `retryable`, git delta, evidence path, and the three executable `next_action` commands. Run one of them before ending your turn.
- Even failures (`FAILED`, `GATE_FAILED`, `BLOCKED`, `TIMEOUT`, `ORPHANED`) wake the caller once with evidence.
