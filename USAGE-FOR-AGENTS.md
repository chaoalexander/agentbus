# agentbus Usage for Agents

Project-isolated, zero-polling task bus for macOS. Always run inside the target git repository (or pass `--project <id>`). Outside a registered repo, every command fails closed.

## 6 Public Commands

1. **Register current repo (once per project)**
   ```bash
   agentbus init [alias] [--install-reaper]
   ```
   Defaults: `dsh_profile=headless`, `dsh_permission_mode=workspace-write`, `dsh_approval_policy=ask`, `lease=30m`, `verify_timeout=10m`, `planner_grace=10m`, `max_auto_retries=1`.

2. **Dispatch a task (returns immediately — stop your turn and wait for wake)**
   ```bash
   # Headless DSH worker (do NOT pass --model; DSH has no --model flag)
   agentbus dispatch --to dsh --from codex:<thread-uuid> --prompt-file task.md [--verify "<cmd>"]

   # Manual desktop window (pull mode — prints claim command, sends macOS notification)
   agentbus dispatch --to pull --from codex:<thread-uuid> --prompt-file task.md [--verify "<cmd>"]
   ```
   If `AGENTBUS_CALLER=codex:<thread-uuid>` is exported in your environment, you may omit `--from`.
   On preflight error (exit code `2`), read the JSON `error_code` and `fix_command` and retry in the same turn.

3. **Claim a queued pull task or manually resume an existing run**
   ```bash
   agentbus claim [--run <run-id>] [--agent dsh] [--session <sid>] [--force]
   ```
   Prints the prompt and **copy-pasteable `agentbus done --token <TOKEN> ...` commands**.
   Resuming with `--run <run-id>` creates a new attempt and inherits the original caller callback.

4. **Report completion (token required; never guess active attempt)**
   ```bash
   agentbus done --token <ATTEMPT_TOKEN> --status succeeded|failed|blocked \
     --summary "<one-line outcome>" [--commit <sha>] [--evidence <log-path>]
   ```
   - Never report `succeeded` if required steps or tests failed.
   - If you exit without calling `agentbus done`, the run becomes `ORPHANED` or `TIMEOUT` (never `SUCCEEDED`).
   - Duplicate `done` on an already-recorded attempt is ignored without sending another wake.
   - Late `done` after `TIMEOUT` is rejected: run `agentbus claim --run <run-id>` first to open a new attempt.

5. **Inspect status**
   ```bash
   agentbus ls [--all] [--json]
   ```
   Watch for flags: `WAITING_PLANNER`, `STALLED`, `OUTBOX_PENDING`, `DEAD_OUTBOX`, `RESUME_WARN`.

6. **Cancel a run**
   ```bash
   agentbus cancel --run <run-id> [--reason "<text>"]
   ```

## Handling `ACTION_REQUIRED` Wake Messages

Wake delivery is **at-least-once** (via `codex queue --thread ... --resume`). Every message carries:
- `wake_id` and `dedupe_key=<run_id>/<attempt_id>` — **if you already handled that key, ignore the duplicate**.
- `status`, `failure_class`, `retryable`, `git` delta, `evidence` path, and `next_action` commands.
- Even failures (`FAILED`, `GATE_FAILED`, `BLOCKED`, `TIMEOUT`, `ORPHANED`) wake the caller once with evidence.
