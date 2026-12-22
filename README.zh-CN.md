# agentbus

**状态：alpha · macOS 优先 · 单人维护。** [English](README.md) | 中文 · [更新日志](CHANGELOG.md)

agentbus 是一个很小的本地编码 Agent 任务总线：一个 Agent 把任务派给另一个 Agent，第二个完成后，第一个会被叫醒并拿到结果和证据。

**不装 DSH 或 Codex 也能跑。** `agentbus demo` 用假的规划者和工人跑完整个闭环；`pull` 模式可以配合任何你能手动运行的 Agent。DSH 和 Codex 都是可选、按需启用的适配器。

```
  Codex（规划者）                 agentbus                     DSH（工人）
  dispatch 派一个任务  ───────▶  持久队列 + outbox  ──────▶   干活
  accept / 验收  ◀──  ACTION_REQUIRED 唤醒 + 证据  ◀──   agentbus done
```

## 30 秒演示（Quickstart）

```bash
pipx install git+https://github.com/chaoalexander/agentbus.git
agentbus demo        # 第一条命令：完整离线闭环，不需要 DSH/Codex
agentbus doctor      # 可选：检查本机环境
```

`agentbus demo` 几秒内跑完，所有东西都在临时目录里，不碰真实会话。`agentbus demo --keep` 可以保留工作区检查。测试套件在 Linux 和 macOS 都能跑。

## 它给你什么

- **持久交接，不用伺候常驻进程。** 状态保存在每个项目自己的 SQLite 里；一个静态的 `launchd` reaper（Linux 上用 cron/systemd）统一处理超时、异步 verify、重试和卡住提醒。Agent 不需要自己轮询保活。
- **不会静默失败。** 任务要么自动恢复，要么显式暴露状态：`WAKE_UNCONSUMED`、`STALLED`、`DEAD_OUTBOX`、`MANUAL_WAKE`、`QUEUE_EXPIRED`。通知会带上需要打开的确切 thread。
- **只认证据，不猜。** `codex queue` 返回 0 或 Host API 回 `accepted` 都不算送达。只有本地零额度证据证明唤醒被消费（rollout 的 mtime/size 前进，或出现真实 `turn/start` 记录），才会记成 `consumed`。
- **在沙箱里也能交卷。** worker 够不到总线 DB 时，`agentbus done` 会写一份本地回执到 `.git/agentbus/receipts/`，由 reaper 结算 —— 不需要为 `~/.agentbus` 点审批。
- **一条时间线解释一切。** 每次状态变化都是只追加事件；`agentbus why <run>` 展示时钟、证据强度、outbox 重试、诊断和可直接复制的下一步命令。
- **项目隔离。** 项目通过 `cwd` + `<git-common-dir>/agentbus.json` 解析；跨项目 token/run ID 一律拒绝。

## 投递模式一览

- **Pull** —— 派单时由人工触发（macOS 通知提醒你）。不需要适配器，任何能运行 `agentbus claim` / `done` 的 Agent 都行。
- **Spawn** —— 启动新的 worker。agentbus 优先使用 `dshx` 桌面桥接（会话立刻显示在左侧栏），桥接不可用或无法表达所请求的推理程度时，透明回退到 headless profile。
- **Host** —— 通过本地 Host API 注入已有的桌面 DSH 会话。尽力而为、总会降级，从来不是唯一投递路径。

## 在真实仓库里使用

```bash
cd /path/to/your/git/repo
agentbus init --install-reaper --install-agent-rules

# 默认 pull 模式：把任务排队，等活的 Agent 窗口里手动 claim
agentbus dispatch --to dsh --prompt-file task.md

# 可选模式：
agentbus dispatch --to dsh --mode spawn --prompt-file task.md   # 新建 DSH worker（优先 dshx，回退 headless）
agentbus dispatch --to dsh --mode host  --prompt-file task.md   # 注入 DSH 桌面会话

# Worker / 人工命令：
agentbus claim --agent dsh
agentbus done --token <ATTEMPT_TOKEN> --status succeeded --summary "..."
agentbus ls
agentbus why <run-id>
agentbus accept --run <run-id> --note "verified"
agentbus reject --run <run-id> --reason "tests missing"

# 在 Codex shell 里通常不需要写（CODEX_THREAD_ID 会自动识别）：
# agentbus dispatch --to dsh --prompt-file task.md --from codex:<thread-uuid>
```

MCP 常驻进程不会继承 `CODEX_THREAD_ID`，需要显式 `--from codex:<thread-uuid>`（或设置 `AGENTBUS_CALLER`）。

## 输出样例

真实 `agentbus demo` 输出（路径缩短）：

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

真实 host 模式只读冒烟测试的 `agentbus why`（标识、路径与哈希均已脱敏）：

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

## 工作前置条件：保持规划者窗口打开

这是使用前提，不是可有可无的提示：

- **规划者窗口/thread 打开** → 唤醒会被消费，规划者自动处理并自己执行收尾命令。
- **规划者窗口关闭** → 消息安全滞留在 Codex 队列里，`ls`/`why` 显示 `WAKE_UNCONSUMED`，macOS 通知会带 thread ID，outbox 每 5 分钟重试；打开 thread 后会自动排空。既不丢也不静默。
- `dispatch` 在 macOS 上会主动检测 Codex 桌面窗口；检测不到打开的窗口时立刻提示 `planner_may_be_closed` 并带上 thread ID，同时记入时间线，不拦截派单。
- **每条 `ACTION_REQUIRED` 唤醒都以可执行命令收尾** —— `agentbus accept --project P --run R --note ...`、`agentbus reject --project P --run R --reason ...`、`agentbus dispatch --project P --retry-of R --prompt-file fix.md` —— 规划者必须运行其中一条来结束回合；只回自然语言不会清除 `WAITING_PLANNER`，最终会触发 `STALLED`。
- 可以用 `agentbus init --install-agent-rules` 把同一套收尾规则幂等写入仓库根 `AGENTS.md`（≤8 行）。DSH 侧不需要常驻规则：host 注入的 prompt 和 `claim` 输出已经自带 attempt token 和 `done` 契约。

## Host 模式安全模型（按需启用）

- **仅按需启用，永远不是默认或唯一路径。** 所有 Agent 默认 `pull`；host 投递需要 `--mode host` 或在 `agents.toml` 设 `mode = "host"`。host 查找、新建会话或注入失败时会降级到 pull 或通知 + 可粘贴文本，任务仍可检查。
- **调用时读取本机凭证。** loopback Host cookie 在需要时从 `~/.dsh/.credentials.yaml` 派生，绝不打印。cookie/secret 不会出现在 `--dry-run`、`why`、事件数据、兜底 prompt、reaper 日志或 traceback 中。可选的连接缓存 `~/.agentbus/dsh_host.json` 权限为 `0600`，可随时删除。
- **只连 loopback。** 只访问本机 DSH Desktop Host 的 `127.0.0.1:<随机端口>`。它调用六个会话/工作区 endpoint —— `session/list`、`session/create`、`session/selectModel`、`session/rename`、`session/prompt`、`workspace/archiveSession` —— 外加两个只读检查（`session/state`、`session/events`）确认 turn 真正开始，以及只读 `models/catalog` 供 `dsh-options` 查询模型/推理程度。**绝不调用 `session/search`**。
- **不出网。** 不向本机之外发送任何东西；发现端口、派生凭证、RPC 全在本机完成。
- **失败即降级。** App 未运行、无端口、缺凭据、鉴权/API 错误，或 cwd 匹配为 0/多个/超过 24 小时过期，都会 fail-closed 或降级为通知 + 可粘贴文本。host 默认新建专用会话并以 run id 命名（`session/create` + `session/rename`）；accept 该专用 run 时会 best-effort 归档（`workspace/archiveSession`，归档失败不影响 accept）。显式 `--session` 或 `--match-cwd` 匹配的会话绝不归档。
- **accept 不等于消费。** `session/prompt` 返回 `accepted: true` 只记 `dispatched`；host 消费必须看到 dispatch 前 `session/state` cursor 之后新增的 `turn/start` 持久记录。

## Agent、模式与 `agents.toml`

`~/.agentbus/agents.toml`（或 `$AGENTBUS_AGENTS_TOML`）声明 Agent 及其适配器；[agents.example.toml](agents.example.toml) 与内置默认一致。存在该文件时会完全替换内置表。

- **每个 Agent 的 `mode` 默认是 `pull`**：在任意活跃窗口中手动 claim。**`spawn`** 启动新的 DSH worker——优先通过 `dshx` 桌面桥接（会话立刻显示在左侧栏），不可用时自动透明回退到 headless profile；`--cwd DIR` 可指定工作目录（默认项目根目录）。**`host`** 通过本地 Host API 注入桌面 DSH 会话。两者均需显式启用。
- **`[agents.<id>.spawn]`**：DSH 启动器（`kind = "dsh-headless"`）；缺省时 spawn 请求降级为 pull。spawn 会优先选择 `dshx`（来自 `dsh-exec` 桌面插件；按 `AGENTBUS_DSHX_BIN`、`PATH`、desktop profile 发现），只要它的 loopback 桥在线就传 `--cwd`、`--provider`、`--model`、`--effort`、`--permission`、`--approval`、`--json`、`--task-file -`；否则回退 headless（`dsh --profile headless ... --patch <model.yml>`），并给工作目录、`~/.agentbus/projects/<id>/`、`~/.agentbus`（含 `registry.sqlite`）以及项目根之外的 git-common-dir 加 `--add-dir`。调用者不需要关心 transport，dry-run/JSON 会用 `spawn_transport` 与原因字段说明实际选择。
- **`[agents.<id>.send]`**：向已有会话投递唤醒：Codex 用 `kind = "codex-queue"`，可选桌面 Host 用 `kind = "dsh-host"`；缺省时唤醒降级为通知 + 可粘贴文本（`MANUAL_WAKE`）。
- **会话归属单向门**：从 GUI/Host 发过消息的 DSH 会话会记录 `agent-preset/selected`，headless spawn 永远不能接管。spawn preflight 会扫描 `$DSH_HOME/sessions/*/<session-id>/session*.jsonl*`（含 `.zstd`），一旦发现直接 `session_preset_locked` 并给出人工 pull/host 命令，禁止重试。
- **二进制路径运行时发现**：`AGENTBUS_CODEX_BIN` / `AGENTBUS_DSH_BIN` > 项目 `init --codex-bin/--dsh-bin` > `agents.toml` 中带路径的 `bin` > `PATH` > app-bundle 兜底；显式覆盖失败即 fail-closed。
- **DSH 模型选择（Codex 可决定）**：DSH 派单默认使用 `opencode-go/deepseek-v4.1-flash`（界面名 “DeepSeek V4.1 Flash 1214”），`reasoningEffort=high`。Codex 可以在每次派单用 `--model provider/model`（只写模型 id 时默认 provider 为 `opencode-go`）、`--reasoning-effort off|minimal|low|medium|high|xhigh|max` 和 `--cwd DIR`（spawn/host）覆盖。host 模式通过 `session/selectModel` 应用（显式传入失效会话或非法模型会在创建 run 前立即失败）；`dshx` spawn 直接传 provider/model/effort（不可用或无法表达该 effort 时回退 headless）；headless spawn 写入 `0600` 的 per-attempt `--patch` 覆盖文件。**选项发现：** Agent 派单前可以运行 `agentbus dsh-options --json`，查看 Host 模型目录及每个模型支持的推理程度、DSH 工作区/侧边栏目录、当前生效默认值和当前 spawn transport。
- **零代码声明 Agent（OpenCode 已验证）**：在 `agents.toml` 写 `[agents.opencode] mode = "pull"` 就是完整声明式接入；`dispatch --to opencode` 不需要改任何 Python。OpenCode 执行 `agentbus claim --agent opencode`、完成任务、调用 `done`，规划者收到唤醒。非 DSH CLI 的自动 spawn 没有用新 adapter 硬凑：当前 `spawn.kind = "dsh-headless"` 会注入 DSH 专属 `--add-dir`，等真有需求时再在配置层增加通用 spawn kind。

## 人类命令：`agentbus ls --watch`

`agentbus ls --watch` 是终端里的前台、**只读**刷新（没有网页面板、没有服务、没有 plist）：

- 用普通连接 + `PRAGMA query_only=ON`（SQL 层拒绝写入）打开 SQLite，整个 watch 生命周期复用一个连接；每个 tick 在 autocommit 下做独立 SELECT，busy_timeout 约 500ms。绝不设置 `journal_mode`，不做 wake 对账、outbox 重投、reaper kickstart、通知或任何写操作。
- 可与 reaper 并发运行：正常参与 WAL 加锁以获得一致快照；遇到 busy/locked 时跳过本次刷新、保留上一帧，下一个 tick 重试。
- 默认 `--interval 3`（支持 `0.5`、`3s`、`500ms`）；快照不变不重绘；只高亮需要动作的 flag；Ctrl-C 干净退出并恢复光标。
- 需要 TTY；非 TTY 可用 `--watch --json`，每个 tick 输出一行 JSON（NDJSON），给将来的状态栏集成留口。
- 检测到 `CODEX_THREAD_ID` / `CODEX_SESSION_ID` 时拒绝运行（除非显式 `--force`）——它是给人用的，Agent 绝不能阻塞自己的回合。
- 支持 `--all` 跨项目。完整说明见 [USAGE-FOR-HUMANS.md](USAGE-FOR-HUMANS.md)。

## 已验证的 CLI 行为（2026 年 12 月）

1. **两个 `codex` 二进制**：`~/.npm-global/bin/codex` 没有 `queue`；ChatGPT.app 内置 CLI（`0.179.0-alpha.5.1`）支持 `queue --thread ... --message ... --resume`。agentbus 通过 `codex queue --help` 探测并拒绝不支持的二进制。
2. **`codex queue` 不等于送达**：忙碌/空闲的已加载 thread 会正常排空；`--resume` 在无法恢复时仍返回 0 并带警告。桌面 app-server 只走 stdio，没有可连接的 `--remote` 控制 socket，CLI 无法强制加载未打开的 thread。agentbus 改为本地度量证据（`rollout_advanced` 强、`queue_row_gone` 弱），无证据就 `WAKE_UNCONSUMED` + 重试通知。
3. **`dsh --profile headless` / `dshx`**：headless CLI 本身没有 `--model` 参数，所以 agentbus 通过 per-attempt `--patch` 覆盖文件选择模型，headless profile 默认 `opencode-go/deepseek-v4.1-flash` + `high` 并启用凭据解析。当 `dsh-exec` 桌面插件桥在线时，spawn 优先使用它的 `dshx` CLI（同一任务 prompt 走 stdin JSON 事件，会话实时出现在侧边栏）；桥/CLI 缺失或请求的 effort（如 `max`）不在 `dshx` CLI 白名单内时自动回退 headless。`session.lock` 冲突按结构化输出分类；忽略 stderr 上的 Electron `SecCodeCheckValidity` 噪声。真实 headless worker 在未把 `~/.agentbus` 加入 `--add-dir` 前读不到 `registry.sqlite`。

## 架构保证

- **唤醒消费有证据**：outbox 有 `UNIQUE(run_id, attempt_id, event_type)`；每条唤醒带 `wake_id` 和 `dedupe_key=<run_id>/<attempt_id>`。状态流转 `pending -> sending -> dispatched -> consumed`（强证据），或 `dispatched -> consumed_weak`（仅 `queue_row_gone`，不再重投），或 `dispatched -> unconsumed`（`consume_due_at` +90 秒到期后每 5 分钟重试）。`planner_grace_s` 只从 `consumed_at` 起算。旧 `sent` 迁移为 `consumed_legacy_unknown`（保留时钟、`consumed_at` 为空，`why` 注明迁移前没有消费测量）。`dsh-host` 的 accepted 不算消费。
- **token 绑定交卷 + 本地回执**：`done --token` 是唯一完成信号，不猜 `--current`。DB/registry 不可达时，`done` 写 `<git-common-dir>/agentbus/receipts/<token>.json`（`0600`、原子替换）并退出 0；reaper 用同一套事务代码结算（`receipt_settled`，支持异步 verify、重复与坏文件处理）。
- **原子 claim 与有界队列**：`claim` 是单个 `BEGIN IMMEDIATE` CAS，并发只有一个赢家。未领取任务在 `queued_until` 到期（`queue_timeout`）；`claim --run --force` 可原子抢占或重开已取消的 run。
- **显式验收**：`accept --run <id> [--note ...]` / `reject --run <id> --reason ...` 追加 `run_accepted` / `run_rejected` 并清除 `WAITING_PLANNER` / `STALLED`。`planner-replied --run <id> --summary ...` 记录观测到的回复证据（摘要 + 来源），供 `why` 自证闭环。
- **三种 cancel 语义**：排队中 -> 立即不可领取，无唤醒；运行/验证中 -> 先失效 token、终止进程组、迟到 `done` 被拒；终态 -> `cancelled` 幂等。
- **单个 LaunchAgent**：只有 `~/Library/LaunchAgents/com.agentbus.reap.plist`（`StartInterval=30`）。数据库打开时原地迁移。
- **没调用 `done` 永远不会变成 `succeeded`**：git commit 和日志变化只作为诊断证据。

## 无人值守 DSH 运行的安全模型

默认值刻意保守：

- `--permission-mode workspace-write`（默认绝不用 `danger-full-access`）。
- 除非显式 `init --dsh-approval-policy never` 或 `dispatch --approval-policy never`，否则 `--approval-policy ask`。
- `ask` 模式下 headless 需要提权的工具会立即 fail-closed（`SANDBOX_ESCALATION_UNAVAILABLE`），不会挂住；必须提权的无人值守任务请显式用 `never`。
- 始终传入项目根、`~/.agentbus/projects/<id>/`、`~/.agentbus`（registry）的 `--add-dir`，项目外还有 `<git_common_dir>`。
- 日志与兜底 prompt 记录在 `~/.agentbus/projects/<id>/logs/`（目录 `0700`，文件 `0600`）。

## 语言选项（`AGENTBUS_LANG`）

面向人的运行时文案默认英文，可切换为中文：

```bash
AGENTBUS_LANG=zh agentbus why <run-id>
AGENTBUS_LANG=zh agentbus ls --watch
```

`AGENTBUS_LANG=zh` 会翻译 macOS 通知标题/正文、`why` 文本模式的 DIAGNOSIS 散文、`ls --watch` 表头/错误提示，以及 stderr 的普通提示文案。默认 `en`；未知取值静默回落英文。**`--json` 与所有机器输出、flag/状态/事件名、以及发给 Agent 的全部消息（wake payload、closing rule、收尾命令）永远不翻译，不同语言下逐字节一致。**

## 开发

```bash
git clone https://github.com/chaoalexander/agentbus.git
cd agentbus
uv tool install --editable .      # 或: python3 -m pip install -e .
python3 -m unittest -v           # 46 个测试；Linux + macOS
```

普通用户首选非 editable 安装：`pipx install git+https://github.com/chaoalexander/agentbus.git`。CI 在 Ubuntu 与 macOS 的 Python 3.11 / 3.13 上运行测试。

## 平台支持

- **macOS**：完整支持，包括 launchd reaper 和 Codex 桌面窗口提示。
- **Linux**：核心 CLI/状态机、适配器、demo、watch 和测试都跨平台；launchd 仅 macOS，请用 cron/systemd 定时跑 `agentbus _reap`。

## 诚实的限制

- **Alpha、macOS 优先、单人维护**；接口和 schema 仍可能变化。
- **要完全无人值守唤醒，规划者窗口必须开着。** Codex Desktop 不能被 CLI 强制加载；窗口关着时唤醒会安全排空滞留、报 `WAKE_UNCONSUMED` 并通知，打开 thread 后自动消费。
- **Pull 模式靠派单时人工触发**，适合桌面专用应用、需要保持打开的窗口，以及 OpenCode 这类手动驱动的 worker。
- **自动 spawn 目前只支持 DSH。** 非 DSH 的自动 spawn（包括 OpenCode）还不能只靠 `agents.toml` 表达；通用 spawn kind 等真实需求出现再做。
- **v0.1.0 明确不做：** 网页面板 / 静态 HTML 板、内置菜单栏应用、group join barrier、自动 git worktree 隔离、新 Agent adapter。终端刷新用 `ls --watch` 覆盖；`--watch --json` 是状态栏接口。
- **零第三方依赖**：仅 Python 3.11+ 标准库。

## 许可证

采用源码可得的 **MITNC-1.0（MIT + NO CLAUDE License）** —— 对除 Anthropic, PBC 及其关联方之外的所有人提供 MIT 风格的宽松许可。见 [LICENSE](LICENSE) 与上游协议项目 [the-shop/mitnc](https://github.com/the-shop/mitnc)。该协议属于 source-available，不是 OSI 开源协议；包元数据使用 `LicenseRef-MITNC-1.0`。
