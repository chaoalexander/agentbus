# Changelog

All notable changes to agentbus are documented here.

## [0.1.0] - 2026-12-21

First public alpha release. macOS-first, single maintainer, Python 3.11+ standard library only.

### Added

- Local, project-isolated task bus with SQLite state, append-only event timeline, and a single static launchd reaper (cron/systemd on Linux).
- `dispatch` with `pull` (default), `spawn` (headless DSH), and optional best-effort `host` (DSH desktop Host API) modes.
- `claim` atomic CAS, token-bound `done` with sandbox receipt fallback (`.git/agentbus/receipts/` settled by the reaper), `ls`, `why`, `doctor`, `cancel`, `accept --note`, `reject --reason`, `planner-replied`.
- Measured wake consumption: `wake_dispatched_at` / `consume_due_at` / `consumed_at`; primary evidence `rollout_advanced` (strong), `queue_row_gone` only -> `consumed_weak` (weak), DSH host `accepted: true` is only `dispatched` until a new `turn/start` record; legacy `sent` -> `consumed_legacy_unknown`.
- Zero-silence failure states: `WAKE_UNCONSUMED` (+ notification and 5-minute retry), `STALLED`, `DEAD_OUTBOX`, `MANUAL_WAKE`, `QUEUE_EXPIRED`, `PLANNER_MAY_BE_CLOSED`.
- Executable `next_action` close-out commands (`accept` / `reject` / `dispatch`) in every wake template.
- Optional host mode security model: opt-in, loopback-only, local credentials read at call time, no outbound network, failures degrade; uses `session/list`, `session/create`, `session/rename`, `session/prompt`, `workspace/archiveSession` plus read-only `session/state`/`session/events`, never `session/search`.
- Repo marker `.git/agentbus.json` for cwd-based project resolution without reading the global registry.
- `agentbus init --install-agent-rules`: idempotent marked block in `<repo>/AGENTS.md` (<= 8 lines) plus `doctor` check.
- `agentbus ls --watch`: read-only (`mode=ro`) foreground terminal refresh, default 3s interval, highlighted actionable flags, snapshot-change redraw, Ctrl-C exits 0, `--watch --json` NDJSON ticks, agent-environment refusal with `--force` override; no plist/service.
- Declarative `agents.toml` adapters (`codex-queue`, `dsh-headless`, `dsh-host`) and zero-code `pull` declaration for OpenCode.
- Bilingual README (English + `README.zh-CN.md`), MITNC-1.0 (MIT + NO CLAUDE License, `LicenseRef-MITNC-1.0`) from [the-shop/mitnc](https://github.com/the-shop/mitnc), GitHub Actions CI on Ubuntu/macOS with Python 3.11/3.13.

### Honest limitations

- Planner desktop window must be open for fully unattended Codex wake handling; when closed the wake safely queues, surfaces `WAKE_UNCONSUMED`, notifies, and drains once the thread is opened.
- Pull mode is manually triggered at dispatch.
- Automated spawn is DSH-only; non-DSH automatic spawn (including OpenCode) is not supported by pure `agents.toml` yet and awaits a generic spawn kind in the config layer.
- Intentionally not in v0.1.0: web panel / static HTML board, built-in menu-bar app, group join barrier, automatic git worktree isolation, new agent adapters.
- Alpha, macOS-first, single maintainer; APIs and schemas may change.
