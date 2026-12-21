from __future__ import annotations

import os

_STRINGS: dict[str, dict[str, str]] = {
    'notify.wake_unconsumed.title': {"en": 'agentbus [{project}] WAKE_UNCONSUMED', "zh": 'agentbus [{project}] 唤醒未被消费'},
    'notify.wake_unconsumed.body': {"en": '{run_id}: codex thread {thread} has a queued message waiting — open the thread (wake {wake_id} was not consumed by its due time)', "zh": '{run_id}：codex thread {thread} 有消息在排队等待——请打开该 thread（wake {wake_id} 到期时仍未被消费）'},
    'notify.manual.title': {"en": 'agentbus [{project}] MANUAL WAKE', "zh": 'agentbus [{project}] 需要人工唤醒'},
    'notify.manual.body': {"en": '{run_id}/{attempt_id}: {reason}; paste wake text into the planner session', "zh": '{run_id}/{attempt_id}：{reason}；请把唤醒文本粘贴到规划者会话'},
    'notify.wake_failed.title': {"en": 'agentbus [{project}] WAKE FAILED', "zh": 'agentbus [{project}] 唤醒失败'},
    'notify.wake_failed.body': {"en": '{run_id}/{attempt_id}: outbox dead after {attempts} tries ({error})', "zh": '{run_id}/{attempt_id}：重试 {attempts} 次后 outbox 已失败（{error}）'},
    'notify.timeout.title': {"en": 'agentbus [{project}] TIMEOUT', "zh": 'agentbus [{project}] 超时'},
    'notify.timeout.body': {"en": '{run_id}: {mode} lease expired; wake queued for planner', "zh": '{run_id}：{mode} 租约已过期；已为规划者排队唤醒'},
    'notify.queue_timeout.title': {"en": 'agentbus [{project}] QUEUE TIMEOUT', "zh": 'agentbus [{project}] 排队超时'},
    'notify.queue_timeout.body': {"en": '{run_id}: pull task was not claimed before queued_until; wake queued for planner', "zh": '{run_id}：pull 任务在 queued_until 前无人领取；已为规划者排队唤醒'},
    'notify.stalled.title': {"en": 'agentbus [{project}] STALLED', "zh": 'agentbus [{project}] STALLED（长时间未验收）'},
    'notify.stalled.body': {"en": '{run_id} ({state}) waiting on {caller}', "zh": '{run_id}（{state}）正在等待 {caller}'},
    'notify.blocked.title': {"en": 'agentbus [{project}] BLOCKED', "zh": 'agentbus [{project}] 被阻塞'},
    'notify.blocked.body': {"en": '{run_id}: {summary}', "zh": '{run_id}：{summary}'},
    'notify.host_fallback.title': {"en": 'agentbus [{project}] HOST FALLBACK', "zh": 'agentbus [{project}] Host 投递降级'},
    'notify.host_fallback.body': {"en": '{run_id}: DSH host delivery failed ({kind}); paste prompt from {path} into session {session}', "zh": '{run_id}：DSH host 投递失败（{kind}）；请把 {path} 中的提示词粘贴到会话 {session}'},
    'notify.new_pull.title': {"en": 'agentbus [{project}] new pull task', "zh": 'agentbus [{project}] 新的 pull 任务'},
    'notify.new_pull.body': {"en": '{run_id} queued (run `agentbus claim --project {project} --run {run_id}`)', "zh": '{run_id} 已排队（运行 `agentbus claim --project {project} --run {run_id}`）'},
    'diag.legacy_unknown': {"en": "wake {wake_id} outbox row was migrated from legacy 'sent' status: evidence strength=unknown; pre-migration consumption was never measured (evidence={evidence})", "zh": "wake {wake_id} 的 outbox 行由旧版 'sent' 状态迁移而来：证据强度=unknown；迁移前从未测量过消费（evidence={evidence}）"},
    'diag.planner_closed': {"en": 'planner_may_be_closed: no open Codex desktop window was detected when this run was dispatched; the wake stays queued until you open thread {thread}', "zh": 'planner_may_be_closed：派发该任务时未检测到打开的 Codex 桌面窗口；唤醒会留在队列中，直到你打开 thread {thread}'},
    'diag.waiting_consume': {"en": 'wake {wake_id} for {attempt_id} was dispatched to codex thread {thread} at {dispatched}; waiting for local consumption evidence before consume_due_at={due} (primary: rollout mtime/size advanced; weak only: queued row gone)', "zh": 'wake {wake_id}（{attempt_id}）已于 {dispatched} 派发到 codex thread {thread}；正在等待本地消费证据，截止 consume_due_at={due}（主证据：rollout mtime/size 前进；弱证据：仅 queued row 消失）'},
    'diag.consumed_weak': {"en": 'wake {wake_id} for {attempt_id} recorded consumed_weak (strength=weak, evidence={evidence}): the queued_items row disappeared but the rollout did not advance — consumption is NOT proven yet; awaiting strong rollout mtime/size evidence or accept/reject', "zh": 'wake {wake_id}（{attempt_id}）记为 consumed_weak（strength=weak，evidence={evidence}）：queued_items 行已消失但 rollout 未前进——尚未证明被消费；等待 rollout mtime/size 强证据或 accept/reject'},
    'diag.wake_unconsumed': {"en": 'WAKE_UNCONSUMED: wake {wake_id} for {attempt_id} was queued to codex thread {thread} at {dispatched} but no consumption evidence by {due} (queued item still present or rollout unchanged); the planner has NOT received it — open that thread or it will be retried', "zh": 'WAKE_UNCONSUMED：wake {wake_id}（{attempt_id}）已于 {dispatched} 排入 codex thread {thread}，但到 {due} 仍无消费证据（queued 项仍在或 rollout 未变）；规划者尚未收到——请打开该 thread，否则会重试'},
    'diag.queue_expired': {"en": 'queued attempt {attempt_id} passed queued_until={queued_until} (queue_timeout_s={queue_timeout_s}); nobody claimed it, and reaper/claim will mark TIMEOUT (queue_timeout)', "zh": '排队中的 attempt {attempt_id} 已超过 queued_until={queued_until}（queue_timeout_s={queue_timeout_s}）；无人领取，reaper/claim 会将其标记为 TIMEOUT（queue_timeout）'},
    'diag.stalled': {"en": 'terminal wake {wake_id} for {attempt_id} was consumed at {consumed_at} but planner {caller} has not dispatched since; planner_grace_s={grace} elapsed (due {due}){alert_note}', "zh": 'terminal wake {wake_id}（{attempt_id}）已于 {consumed_at} 被消费，但规划者 {caller} 此后没有再派发任务；planner_grace_s={grace} 已过（截止 {due}）{alert_note}'},
    'diag.stalled_alert_recorded': {"en": '; STALLED alert recorded at {time}', "zh": '；已于 {time} 记录 STALLED 告警'},
    'diag.stalled_alert_not_yet': {"en": '; STALLED alert not yet recorded (reaper will record it)', "zh": '；尚未记录 STALLED 告警（reaper 稍后会记录）'},
    'diag.waiting_planner': {"en": 'terminal wake {wake_id} for {attempt_id} was consumed at {consumed_at}; waiting for planner {caller} to act within {grace}s (due {due})', "zh": 'terminal wake {wake_id}（{attempt_id}）已于 {consumed_at} 被消费；正在等待规划者 {caller} 在 {grace} 秒内行动（截止 {due}）'},
    'diag.dead_outbox': {"en": 'wake delivery is DEAD after {attempts}/{max_attempts} attempts to {target}: {error}', "zh": 'wake 投递已失败：发给 {target} 尝试 {attempts}/{max_attempts} 次后仍 DEAD：{error}'},
    'diag.manual_outbox': {"en": "wake delivery was NOT automatic: no send adapter is configured for agent '{agent}' ({error}); paste the WAKE TEXT into that session", "zh": "wake 投递不是自动的：Agent '{agent}' 没有配置 send 适配器（{error}）；请把 WAKE TEXT 粘贴到该会话"},
    'diag.pending_outbox': {"en": 'wake {wake_id} is {status} ({attempts}/{max_attempts} attempts, next_retry_at={retry_at}, last_error={error})', "zh": 'wake {wake_id} 状态为 {status}（{attempts}/{max_attempts} 次尝试，next_retry_at={retry_at}，last_error={error}）'},
    'diag.running': {"en": 'attempt {aid} is running (worker={worker}, lease_until={lease}); if the worker never calls done the reaper marks TIMEOUT after the lease', "zh": 'attempt {aid} 正在运行（worker={worker}，lease_until={lease}）；如果 worker 一直不调用 done，租约到期后 reaper 会标记 TIMEOUT'},
    'diag.verifying': {"en": 'attempt {aid} reported success and async verify is in progress (verify due {due})', "zh": 'attempt {aid} 已报告成功，异步 verify 正在进行（verify 截止 {due}）'},
    'diag.timing_out': {"en": 'attempt {aid} lease expired and the reaper is finalizing it (timeout/auto-retry path)', "zh": 'attempt {aid} 租约已过期，reaper 正在收尾（超时/自动重试路径）'},
    'diag.queued': {"en": 'attempt {aid} is queued ({mode}) and must be claimed/started before {queued_until}', "zh": 'attempt {aid} 仍在排队（{mode}），必须在 {queued_until} 前被 claim/启动'},
    'diag.attempt_finished': {"en": 'attempt {aid} finished status={status} failure_class={fclass} retryable={retryable}: {summary}', "zh": 'attempt {aid} 已结束 status={status} failure_class={fclass} retryable={retryable}：{summary}'},
    'diag.cancelled': {"en": 'run was cancelled (outcome={outcome}, reason={reason}); tokens are invalidated, late done is rejected, and terminal history is immutable', "zh": 'run 已取消（outcome={outcome}，reason={reason}）；token 已失效，迟到的 done 会被拒绝，终态历史不可更改'},
    'diag.accepted': {"en": 'result was accepted by the planner (acknowledged; no longer waiting)', "zh": '结果已被规划者验收（已确认，不再等待）'},
    'diag.rejected': {"en": 'result was rejected by the planner: {reason}', "zh": '结果已被规划者拒绝：{reason}'},
    'diag.reply': {"en": 'planner reply observed at {time} (source={source}): {summary}', "zh": '于 {time} 观测到规划者回复（source={source}）：{summary}'},
    'diag.no_issues': {"en": 'no failure or stall detected (state={state}, attempt_status={status})', "zh": '未发现失败或卡住（state={state}，attempt_status={status}）'},
    'act.open_thread': {"en": 'open codex thread {thread} so the queued wake drains', "zh": '打开 codex thread {thread}，让排队的唤醒被消费'},
    'act.open_thread_start': {"en": 'open codex thread {thread} to make the turn start (rollout advances)', "zh": '打开 codex thread {thread} 让 turn 开始（rollout 前进）'},
    'act.open_thread_consumed': {"en": 'open codex thread {thread} so its queued message is consumed', "zh": '打开 codex thread {thread} 让其排队消息被消费'},
    'act.claim_timeout': {"en": 'claim now to record the timeout and wake {caller}: agentbus claim --project {project_id} --run {run_id} --agent <worker>', "zh": '立即 claim 以记录超时并唤醒 {caller}：agentbus claim --project {project_id} --run {run_id} --agent <worker>'},
    'act.planner_act': {"en": 'act as planner {caller}: must finish your turn by running one of accept / reject / dispatch:', "zh": '作为规划者 {caller} 行动：必须运行 accept / reject / dispatch 之一来结束回合：'},
    'act.resume_run': {"en": 'or resume this run: agentbus claim --project {project_id} --run {run_id} --agent <worker>', "zh": '或恢复此 run：agentbus claim --project {project_id} --run {run_id} --agent <worker>'},
    'act.resume_manually': {"en": 'or resume this run manually: agentbus claim --project {project_id} --run {run_id} --agent <worker>', "zh": '或手动恢复此 run：agentbus claim --project {project_id} --run {run_id} --agent <worker>'},
    'act.abandon': {"en": 'or abandon: agentbus cancel --project {project_id} --run {run_id}', "zh": '或放弃：agentbus cancel --project {project_id} --run {run_id}'},
    'act.dead_fix': {"en": 'fix the wake channel (codex queue --resume), then act on {run_id} manually: agentbus claim --project {project_id} --run {run_id} --agent <worker>', "zh": '修复唤醒通道（codex queue --resume），然后手动处理 {run_id}：agentbus claim --project {project_id} --run {run_id} --agent <worker>'},
    'act.manual_paste': {"en": 'paste the WAKE TEXT into the planner session, or declare [agents.<agent>.send] in agents.toml', "zh": '把 WAKE TEXT 粘贴到规划者会话，或在 agents.toml 声明 [agents.<agent>.send]'},
    'act.running_wait': {"en": 'wait for completion/lease expiry, or supersede: agentbus claim --project {project_id} --run {run_id} --agent <worker> --force', "zh": '等待完成/租约到期，或抢占：agentbus claim --project {project_id} --run {run_id} --agent <worker> --force'},
    'act.cancel': {"en": 'or cancel: agentbus cancel --project {project_id} --run {run_id}', "zh": '或取消：agentbus cancel --project {project_id} --run {run_id}'},
    'act.verify_wait': {"en": 'wait for verify to finish; reaper will wake the planner on pass, fail, or timeout', "zh": '等待 verify 完成；通过、失败或超时时 reaper 会唤醒规划者'},
    'act.timing_wait': {"en": 'wait for the next reaper sweep (or run `agentbus _reap`)', "zh": '等待下一次 reaper 扫描（或运行 `agentbus _reap`）'},
    'act.claim_now': {"en": 'claim now: agentbus claim --project {project_id} --run {run_id} --agent <worker>', "zh": '立即 claim：agentbus claim --project {project_id} --run {run_id} --agent <worker>'},
    'act.reopen': {"en": 'reopen manually if needed: agentbus claim --project {project_id} --run {run_id} --agent <worker> --force', "zh": '如需可手动重开：agentbus claim --project {project_id} --run {run_id} --agent <worker> --force'},
    'act.accepted': {"en": 'accepted; no action is pending', "zh": '已验收；没有待处理动作'},
    'act.none': {"en": 'none', "zh": '无'},
    'watch.header': {"en": 'agentbus ls --watch  {ts}  interval={interval:g}s  {scope}  |  read-only, Ctrl-C to quit', "zh": 'agentbus ls --watch  {ts}  interval={interval:g}s  {scope}  |  只读，按 Ctrl-C 退出'},
    'watch.scope.current': {"en": 'current project', "zh": '当前项目'},
    'watch.scope.all': {"en": 'all projects', "zh": '所有项目'},
    'watch.err_agent': {"en": 'error: `agentbus ls --watch` is for humans; agents must use plain `agentbus ls` (it blocks your turn; pass --force only if you are not an agent)', "zh": '错误：`agentbus ls --watch` 是给人用的；Agent 必须使用普通的 `agentbus ls`（它会阻塞你的回合；除非确定不是 Agent，否则不要传 --force）'},
    'watch.err_tty': {"en": 'error: `agentbus ls --watch` requires a TTY; use plain `agentbus ls` (or `--watch --json` for NDJSON ticks)', "zh": '错误：`agentbus ls --watch` 需要 TTY；请使用普通的 `agentbus ls`（或用 `--watch --json` 输出 NDJSON）'},
    'watch.err_interval_syntax': {"en": 'invalid --interval {raw!r}; use seconds or suffix s/ms', "zh": '无效的 --interval {raw!r}；请使用秒数或 s/ms 后缀'},
    'watch.err_interval_value': {"en": '--interval must be positive finite seconds, got {raw!r}', "zh": '--interval 必须是正的有限秒数，收到 {raw!r}'},
    'watch.err_prefix': {"en": 'error: {msg}', "zh": '错误：{msg}'},
    'ls.reaper_warning': {"en": '\nwarning: com.agentbus.reap is not loaded (timeouts/async verify need `agentbus init --install-reaper`)', "zh": '\n警告：com.agentbus.reap 未加载（超时/异步 verify 需要 `agentbus init --install-reaper`）'},
    'dispatch.window_closed': {"en": 'planner_may_be_closed: no open Codex desktop window detected; the wake will stay queued until you open thread {thread} (open that thread so the queued message drains)', "zh": 'planner_may_be_closed：未检测到打开的 Codex 桌面窗口；唤醒会留在队列中，直到你打开 thread {thread}（打开后排队消息会被消费）'},
    'dispatch.host_failed_line': {"en": '\n[agentbus] DSH host delivery failed ({kind}: {detail}).', "zh": '\n[agentbus] DSH host 投递失败（{kind}：{detail}）。'},
    'dispatch.host_fallback_paste_line': {"en": '[agentbus] run {run_id} is running with its attempt token embedded; paste this into DSH session {session}:\n{text}\n', "zh": '[agentbus] run {run_id} 正在运行，attempt token 已嵌入提示词；请将以下内容粘贴到 DSH 会话 {session}：\n{text}\n'},
    'wake.manual_stderr': {"en": '\n[agentbus] manual wake required for {run_id} ({reason})\n{text}\n', "zh": '\n[agentbus] 需要人工唤醒 {run_id}（{reason}）\n{text}\n'},
    'doctor.fix_prefix': {"en": 'fix: ', "zh": '修复: '},
}
# Public read-only alias for completeness tests and tooling.
STRINGS = _STRINGS


def current_lang() -> str:
    raw = os.environ.get("AGENTBUS_LANG", "en")
    return "zh" if str(raw).strip().lower() == "zh" else "en"


def t(key: str, *, lang: str | None = None, **kw) -> str:
    entry = STRINGS[key]
    chosen = "en" if lang is not None and lang not in ("en", "zh") else (lang or current_lang())
    return entry[chosen].format(**kw)
