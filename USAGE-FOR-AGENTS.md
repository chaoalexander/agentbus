# agentbus Usage for Agents

Project-isolated, zero-polling task bus for macOS. Always run inside the target git repository (or pass `--project <id>`). Outside a registered repo, every command fails closed.

## Public Commands

1. **Register current repo (once per project)**
   ```bash
   agentbus init [alias] [--install-reaper]
   ```
   Defaults: `dsh_profile=headless`, `dsh_permission_mode=workspace-write`, `dsh_approval_policy=ask`, `lease=30m`, `queue_timeout=60m` (`--queue-timeout`), `verify_timeout=10m`, `planner_grace=10m`, `max_auto_retries=1`.

2. **Dispatch a task (returns immediately — stop your turn and wait for wake)**
   ```bash
   # Headless DSH worker (do NOT pass --model; DSH has no --model flag)
   agentbus dispatch --to dsh --from codex:<thread-uuid> --prompt-file task.md [--verify "<cmd>"] [--queue-timeout 10m]

   # Manual desktop window (pull mode — prints claim command, sends macOS notification)
   agentbus dispatch --to pull --from codex:<thread-uuid> --prompt-file task.md [--verify "<cmd>"] [--queue-timeout 10m]
   ```
   If `AGENTBUS_CALLER=codex:<thread-uuid>` is exported in your environment, you may omit `--from`.
   On preflight error (exit code `2`), read the JSON `error_code` and `fix_command` and retry in the same turn.
   A task nobody claims before `queued_until` becomes `TIMEOUT` (`failure_class=queue_timeout`) and wakes the caller — it never sits queued silently.

3. **Claim a queued pull task or manually resume an existing run**
   ```bash
   agentbus claim [--run <run-id>] [--agent dsh] [--session <sid>] [--force]
   ```
   Prints the prompt and **copy-pasteable `agentbus done --token <TOKEN> ...` commands**.
   `claim` is atomic: concurrent claims on the same task have exactly one winner; losers get `no_pull_task` or `claim_lost`.
   `--run <run-id>` creates a new attempt and inherits the original caller callback (works for terminal runs and, with `--force`, cancelled runs or active attempts to supersede).
   If the queued attempt already expired, `claim --run <run-id>` returns `queue_expired` (exit 1) and records `TIMEOUT`; auto `claim` skips expired tasks and picks the next valid one.
   A queued `spawn` (dsh) attempt requires `--force` to supersede.

4. **Report completion (token required; never guess active attempt)**
   ```bash
   agentbus done --token <ATTEMPT_TOKEN> --status succeeded|failed|blocked \
     --summary "<one-line outcome>" [--commit <sha>] [--evidence <log-path>]
   ```
   - Never report `succeeded` if required steps or tests failed.
   - If you exit without calling `agentbus done`, the run becomes `ORPHANED` or `TIMEOUT` (never `SUCCEEDED`).
   - Duplicate `done` on an already-recorded attempt is ignored without sending another wake.
   - Late `done` after `TIMEOUT`, `cancelled`, or preemption is rejected (`attempt_already_closed`): run `agentbus claim --run <run-id>` first to open a new attempt (add `--force` if the run is cancelled).

5. **Inspect status**
   ```bash
   agentbus ls [--all] [--json]
   ```
   Flags are derived from the event log + outbox: `WAITING_PLANNER`, `STALLED`, `QUEUE_EXPIRED`, `OUTBOX_PENDING`, `DEAD_OUTBOX`, `RESUME_WARN`.

6. **Explain a run (full causal timeline + diagnosis)**
   ```bash
   agentbus why <run-id> [--json]
   ```
   Shows run/attempt state, derived flags, every recorded event in order, outbox delivery attempts, a plain-language `DIAGNOSIS`, and copyable `NEXT` commands. Use this before retrying, resuming, or cancelling a run.

7. **Cancel a run**
   ```bash
   agentbus cancel --run <run-id> [--reason "<text>"]
   ```
   - `queued`: cancelled immediately, never claimable, no wake (`outcome=cancelled_queued`).
   - `running` / `verifying`: token is invalidated in the DB first, then local worker/verify process groups are terminated; late `done` is rejected; no wake (`outcome=cancelled_active`).
   - terminal: `cancelled` is idempotent (`already_cancelled`); any other terminal state is refused with `run_not_cancellable` (history is immutable). Reopen a cancelled run only with `claim --run <run-id> --force`.

## Handling `ACTION_REQUIRED` Wake Messages

Wake delivery is **at-least-once** (via `codex queue --thread ... --resume`). Every message carries:
- `wake_id` and `dedupe_key=<run_id>/<attempt_id>` — **if you already handled that key, ignore the duplicate**.
- `status`, `failure_class`, `retryable`, `git` delta, `evidence` path, and `next_action` commands.
- Even failures (`FAILED`, `GATE_FAILED`, `BLOCKED`, `TIMEOUT`, `ORPHANED`) wake the caller once with evidence.
