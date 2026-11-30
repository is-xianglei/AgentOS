# 持久化执行与事务边界

| 项 | 内容 |
| --- | --- |
| 状态 | 已全部实现：§18 第 1～12 步均已完成（第 3 步的账本写入随第 6 步上线；第 10 步分 10A HTTP 路径、10B 运行时与唯一入口两半），各步的提交与回归见 §18 各行。目标架构只按正确性论证；改动量只决定上线顺序（§18） |
| 起因 | docs/team-wake-lead-deadlock.md 的死锁：78022b9 治标（唤醒不等锁、后台唤醒、会话行 NO KEY UPDATE），本文治本 |
| 范围 | 全仓数据库访问方式；lead 回合、队友激活、一次性子代理、Workflow 的持久化执行；工具效果账本；输入队列与调度；审批挂起与恢复；压缩、记忆、MCP OAuth；HTTP 请求路径；数据库兜底 |
| 参照 | HugAgentOS c0e4bc5f（§15）；调研报告 /tmp/agentos_hug/run-transactions.md、collab-locks.md |
| 基线 | AgentOS 78022b9（文件:行号以此为准）；HugAgentOS 路径相对其仓库根；SQLAlchemy 2.0.51、greenlet 3.5.2、psycopg 3.3.4（本项目 .venv） |
| 标注 | 「推断」= 按代码或文档推理，未运行验证 |

## 0. 结论

1. **不变量**：事务是共享资源上的临界区，临界区里除了数据库不等任何东西（§2）。
2. **事务体是同步的事务脚本**。数据层（各 feature 包的 repository、service，runtime/scripts，事务型工具）全部是同步函数、
   接收同步 `Session`；同步函数写不出 await；`tests/test_import_isolation.py` 再静态禁止数据层碰事件循环、网络、模型、
   MCP、线程、进程、文件与第二个会话（§3）。
3. **执行机制是 `AsyncSession.run_sync`（greenlet），不用线程池**：脚本跑在同一个事件循环上，SQL 经 greenlet 交给
   异步驱动、照样让出事件循环，只有一套并发模型。本地源码已核实，没有推翻它的证据；取消语义的发现落实为
   「工作单元不被取消打断」（§4）。
4. **唯一入口是工作单元网关**：`await uow.write(fence, script, *args)`、`await uow.read(script, *args)`。开短会话 →
   run_sync 执行「先锁运行行校验租约，再执行脚本」→ 提交 → 按序发出脚本以返回值交回的事件与唤醒提示。
   HTTP 请求、后台执行、Worker 都只经它；全仓只有 `database/uow.py` 持有 AsyncSession（§5）。
5. **持久化执行日志**：运行记录执行阶段，阶段与它概括的数据同一次提交；孤儿按最后提交的阶段和账本决定
   续跑、直接完成或转「需要人工处理」（needs_attention）。不加操作日志表（§6）。
6. **工具效果账本**：tool_calls 先记意图（`(run_id, caller_key, tool_use_id)` 唯一）→ 事务外执行 → 记结果；
   每个工具在 ToolPolicy 上声明重放策略 safe / reconcile / never；结果未知且不可重放时运行转 needs_attention（§7）。
7. **单写者由约束保证**：部分唯一索引保证每会话至多一个活跃 lead 回合、每成员至多一个活跃激活；会话行不再兼任
   互斥锁，sessions.status 只存生命周期，运行态派生（§6.1）。
8. **运行输入队列**：运行中追加的用户发言与发给 lead 的队友消息统一为 lead 的待消费输入，在轮次边界认领即入史
   （每次至多 20 条、2 万字）。终态脚本在同一事务里检查未消费输入并建后继回合（确定性 ID），入队与终态靠锁序握手，
   结构上没有丢失唤醒的窗口（§8）。
9. **唤醒只是提示**：每进程一个调度器（进程内 Event + 1 秒轮询 + SKIP LOCKED 认领），同时负责启动、续跑与孤儿回收；
   `_pending_wakes`、15 秒 sweep、reaper 循环删除（§9）。
10. **队友历史改追加表** `team_member_messages`，与 session_messages 同构（§10）。
11. **审批挂起落库、任意进程可恢复**：决定由 HTTP 脚本 CAS 记录后立即返回；已批准工具由认领到运行的执行体在锁外执行，
    账本保证至多一次（§11）。
12. **模型、MCP、OAuth 的网络调用一律在脚本外**：读脚本 → 事务外调用 → 条件写回；MCP OAuth 刷新改为刷新租约（§12）。
13. **数据库兜底**：全局 lock_timeout、statement_timeout、idle_in_transaction_session_timeout 经建连参数设置，事务总时长由网关核对，
    超时与锁冲突由网关转成中文的 DatabaseTimeoutError（锁冲突先重做一次），连接池按并发执行数推导（§14）。
14. **上线 12 步**，每步独立提交、独立回归（§18）；待拍板只有 5 项产品语义与外部契约（§20）。

## 1. 现状盘点

### 1.1 跨越外部 I/O 的事务

| 编号 | 事务 | 开始 → 结束 | 跨越的外部 I/O | 期间写的表 | 持有的行锁 |
| --- | --- | --- | --- | --- | --- |
| L1 | lead 回合首段 | `runtime/agent.py:431` 首次读会话自动开始 → `runtime/lead_loop.py:395` 提交；没召回到记忆时不提交，并入 L2 | MCP 解析 `agent.py:433`；UserPromptSubmit hook `:440`；记忆选择器模型调用 `memory/recall/service.py:236-260` | turn_memory_contexts；记忆热度（SAVEPOINT，`:155-171`） | 冻结时轮次行 FOR UPDATE（`memory/recall/repository.py:259-269`），随即提交 |
| L2 | lead 回合主体 | L1 之后 → 挂起 `agent.py:463-464` 或完成 `:776`；回滚 `:480`、`:493`、`:796` | 每轮模型调用 `harness/app/loop.py:107`；L2 压缩 `harness/app/compaction.py:79`；工具 `runtime/tool_execution.py:226`（Bash 超时无上限 `builtin/bash.py:18`；Agent 工具阻塞到子代理跑完）；Stop hook | session_messages、tool_calls、session_snapshots、team_messages.read_at、tasks、session_plans；挂起时另有 runtime_suspensions、interaction_requests、sessions、session_turns | 外键带来的 sessions、session_turns KEY SHARE；lead 收件行 FOR UPDATE（`team/repository.py:205-219`）；TaskUpdate 改过的任务行（`task/repository.py:75`，完成时扫写全会话任务 `:79-84`）；WritePlan 的 session_plans FOR UPDATE（`plan/repository.py:27`）；收尾时会话行 NO KEY UPDATE、轮次行 FOR UPDATE |
| L3 | 交互恢复 | `agent.py:581` lock_required → `:634` / `:640` 提交，之后接 L2 | 已批准工具 `runtime/interaction_flow.py:696`、本批剩余工具 `:617`；MCP 解析 `agent.py:583` | 同 L2，另有暂停点、请求、always_allow 权限规则 | **会话行 FOR NO KEY UPDATE 与暂停点行锁（`interaction_flow.py:447`）贯穿工具执行** |
| T1 | 队友工作周期 | 上个周期提交后首次读 `runtime/subagent.py:1009` → `:1030` 提交；回滚 `:980`、`:992` | 模型调用、工具、MCP | team_messages.read_at、tasks（认领）、tool_calls、team_members、team_activations、team_messages（空闲通知） | 收件行 FOR UPDATE 整个周期；认领到的任务行整个周期（`task/repository.py:119-131`）；sessions KEY SHARE；收尾时成员行、激活行 FOR UPDATE |
| S1 | 一次性子代理 | `subagent.py:556` 继承记忆或 `:564` 建运行记录 → `:612` / `:639` 提交 | 模型调用、工具；排队等并发闸门 `:592` | subagent_runs、tool_calls、工具写的 tasks 等 | sessions KEY SHARE；TaskUpdate 行锁 |
| W1 | Workflow 回合 | `runtime/workflow.py:759` → `:912`（`_complete_turn`） | MCP 解析 `:766`；路由模型调用 `:568`；汇总模型调用 `_merge`；顺序与路由成员在回合会话里跑完整个子代理（`:384`、`:576`） | session_messages、subagent_runs、tool_calls | 同 S1 |
| M1 | MCP OAuth 刷新 | `mcp_server/source.py:61-76` → `mcp_server/service.py:707-750` | 一次 OAuth HTTP 往返（`:733`） | mcp_oauth_tokens | token 行 FOR UPDATE（有意按用户串行刷新），带 SET LOCAL lock_timeout（`:720`） |
| A1 | 激活运行边界解析 | `runtime/team.py:316-330` | MCP 解析（`agent.py:344`） | 无，`:330` 回滚 | 无 |

已经是短事务的：准入与 `start_team_turn`（`agent.py:233-325`）、团队写工具（`runtime/team.py:151-221`）、执行包装层的租约、
offset 与心跳（`runtime/execution.py:80-90`、`:401-423`）、取消接口等待本地任务前先提交只读事务（`execution.py:547-548`）。
Memory Worker 已按「准备（短事务）→ 无事务调模型 → 应用（短事务）」拆开（`memory/jobs/service.py:309-318`），是本文脚本外调用的范式。
它们在目标架构里同样改经网关执行，形状不变。

### 1.2 长事务承担的原子性

| 依赖 | 证据 | 目标架构 |
| --- | --- | --- |
| 回合失败或取消时，本回合消息整体不落库 | `runtime/cancel_partial.py:3-5`；`agent.py:796` | 不再成立：按阶段落库，失败、取消保留已落库部分（§13.3） |
| 取消时由收尾方从事件流还原全部内容补写 | `runtime/execution.py:439-442`、`:515-526`；`session/service.py:840-844` | 只补写落库水位之后的在途内容（§13.2） |
| lead 收件已读与 `<team-inbox>` 消息同提交，回滚重回未读 | `runtime/lead_loop.py:130-131` | 认领即入史，同一个边界脚本立即提交（§8.2） |
| 队友已读与 history 同提交，周期回滚后重做（至少一次） | `team/service.py:516-518`；`runtime/execution.py:173` | 认领即入史；历史改追加表（§10） |
| 队友认领任务随周期回滚 | `subagent.py:1104-1121` | 认领与「[认领任务]」消息同一个脚本；周期失败不释放 |
| finish_cycle 看未读与转空闲同事务 | `team/service.py:558-601` | 激活终态脚本检查未读并建后继激活（§8.3） |
| 挂起的一组写入原子：awaiting 记录、暂停点、请求、会话与轮次状态 | `interaction_flow.py:165-217`；`agent.py:463-464` | 一个挂起脚本（§11.1） |
| 恢复者按「会话 → 暂停点」加锁互斥，防止重复执行已批准工具 | `agent.py:579-580`；`interaction_flow.py:440-442` | 运行租约 + 账本 CAS + 唯一键（§11.3） |
| 恢复中途失败时保持 awaiting / resuming，同一响应可重放 | `agent.py:689-703` | 决定一经提交即生效；执行体崩溃按阶段与账本回收（§6.3） |
| 压缩快照随回合事务生效 | `harness/app/compaction.py:3-4` | 独立的条件写回，回合失败也保留（§12） |
| 回合完成与记忆入队同事务 | `agent.py:751-776` | 保留：入队在终态脚本里（§12） |
| `tool_calls.message_id` 外键指向同事务里未提交的 assistant 消息 | `tools/models.py:69-73`；`tool_execution.py:226` | assistant 消息脚本先提交，意图脚本在后 |
| 子代理运行记录与报告同提交；取消时 CancelledError 不进 `except Exception`（`subagent.py:628`），记录随回滚消失 | `subagent.py:564-647` | 建记录即提交；根运行终态收尾（§13.1） |

### 1.3 盘点发现的问题

| 编号 | 问题 | 证据 |
| --- | --- | --- |
| F1 | 交互恢复在会话行锁下执行已批准工具，取消与发言准入都要等工具跑完 | L3；`execution.py:540-546`；`session/service.py:857` 起 |
| F2 | 父回合持着 TaskUpdate / WritePlan 的行锁在 Python 里等子代理；子代理（独立会话）改同一任务即成环，数据库检测不到（推断） | `builtin/agent.py:250`；`harness/bootstrap.py:428`；`builtin/task.py:134-139` |
| F3 | 队友认领任务的条件 UPDATE 持行锁到周期结束，抢同一任务的后到者与改该任务的 lead 都被挡一个周期（推断） | `task/repository.py:119-131`；`subagent.py:341-347` |
| F4 | 子代理先建运行记录再排并发闸门，排队期间占一条 idle in transaction 连接 | `subagent.py:564`、`:592` |
| F5 | Workflow 顺序、路由成员复用回合会话，子代理的提交顺带提交回合事务，不经租约校验 | `workflow.py:384`、`:576`、`:221`；`subagent.py:612` |
| F6 | 记忆选择器与 MCP 解析在 lead 回合已打开的读事务里 | L1 |
| F7 | lead 收件行锁持有整个回合，兜底扫描仍把这些消息当未读 | `team/repository.py:205-219`、`:225-238` |
| F8 | 取消还原假设「提交点之前全部回滚」，中途落库后会重复补写 | `cancel_partial.py:28-42` |
| F9 | 回收不补写半截回答、不收尾 tool_calls，靠回滚保证不留 running 记录 | `session/service.py:919-951` |
| F10 | tool_calls 没有运行关联列，子代理与队友的调用 message_id 为空，无法按执行收尾 | `tools/models.py:59-110`；`subagent.py:758-767` |
| F11 | 生命周期与运行态共用 sessions.status：归档写 archived（`session/service.py:259`），执行中归档会被回合收尾改回 idle（推断） | `session/repository.py:238-239` |
| F12 | Service 里混着非数据库 I/O：Skill 脚本执行、模型连通性探测、记忆选择器、OAuth 刷新 | `skill/service.py:321-363`；`model_service/service.py:336`、`:593`；`memory/recall/service.py:249`；`mcp_server/service.py:733` |

### 1.4 现状的代价

- **连接**：`database/engine.py:20-25` 用默认 5 + 10；执行中的 lead 回合、队友激活、子代理、Workflow 并行成员各钉一条连接直到结束。
  3 个 Team 会话各带 4 个执行中的队友即可占满，心跳与 offset 预留借不到连接，可能导致失租（推断）。
- **锁**：§1.1 末列与 F1～F3、F7。
- **兜底不可用**：正常执行就是长空闲事务，`idle_in_transaction_session_timeout` 开不了；库里 lock_timeout 也是 0（死锁文档第 3 节）。
- **约定挡不住**：78022b9 靠 CLAUDE.md「Agent 核心约定」第 14 条（事务里不得 await 另一个事务），换一种写法就会再成环。

## 2. 不变量

| 编号 | 不变量 | 由什么结构保证 |
| --- | --- | --- |
| I1 | 事务里只有数据库 I/O | 事务体是同步脚本，Python 不允许在同步函数里 await；静态规则 R1～R8；连接检出守卫 G1（§3） |
| I2 | 全仓只有一种数据库访问方式 | 只有 `database/uow.py` 持有 AsyncSession、会话工厂与引擎（R6） |
| I3 | 运行的每次写都在锁下校验租约：owner 相同、未过期、状态活跃 | 网关先执行围栏再执行脚本，脚本拿不到绕开围栏的提交入口（§5.2） |
| I4 | 事件与唤醒只在提交后发出，内容只来自脚本返回值 | 数据层没有 bus（R3 禁止导入 core.event_bus）；返回值类型 Outcome（§5.5） |
| I5 | 每会话至多一个活跃 lead 回合；每成员至多一个活跃激活 | 部分唯一索引（§6.1） |
| I6 | 已提交的输入要么已入史，要么有活跃运行必然认领它，要么因自动回合上限显式停放 | 入队脚本与终态脚本的锁序握手；后继回合与终态同一事务（§8.3） |
| I7 | 声明不可安全重放的工具，同一 tool_use 至多执行一次 | 账本唯一键 + 意图 CAS（§7.4） |
| I8 | 终态运行与读出的历史里，每个 tool_use 都有配对结果 | 终态脚本补齐；加载上下文时再修一次 |
| I9 | 数据库是唯一事实来源，事件流丢失不改变收尾与回收结果 | 回收决策只读库（§6.3）；补写尽力而为（§13.2） |
| I10 | 每一种数据库等待都有上界 | lock_timeout、statement_timeout、idle_in_transaction_session_timeout、pool_timeout，事务总时长由网关核对（§14）；配置不接受 0（0 在 PostgreSQL 里表示不限） |
| I11 | 取消不制造「提交结果未知」 | 网关把取消延后到工作单元结束（§5.4） |

## 3. 事务体：同步事务脚本

### 3.1 分层

| 层 | 模块 | 形状 | 能做 | 不能做 |
| --- | --- | --- | --- | --- |
| 数据层 | 各 feature 包里除 `api.py`、`actions.py` 外的模块；`runtime/scripts/`；定义事务型工具的模块（§7.3） | 同步函数与类，参数里收 `sqlalchemy.orm.Session` | 经 repository 发 SQL、业务规则、组合多个域的 Service、产出事件值与唤醒提示 | 任何非数据库 I/O、await、提交 |
| 动作层 | feature 包的 `actions.py` 与 `api.py`；`runtime/`（scripts 除外）；`harness/app`；`harness/adapters`（事务型工具除外）；`hooks/` | async | 调网关、模型、MCP、Hook、文件、进程、Redis | 持有会话；在脚本外发 SQL |
| 网关 | `database/uow.py` | async | 开会话、run_sync、提交、发事件 | 业务规则 |

- Repository、Service 持有同步 `Session`，方法从 `async def` 改为 `def`，「只 add / flush，不提交」不变。
- **事务脚本**是数据层的入口：写脚本 `def x(db: Session, *args) -> Outcome[T]`，读脚本 `def x(db: Session, *args) -> T`。
  单域脚本放该域 service.py；跨域脚本放发起方：HTTP 场景放发起域，运行时的放 `runtime/scripts/`。脚本之间只按 CLAUDE.md
  「Service 调 Service」组合，跨域规则（数据归属、事件归属）不变。
- 一个工作单元只执行一个脚本：需要原子组合多个操作时写一个组合脚本，而不是在动作层里串几次 write。
- F12 的 Service 拆开：Skill 脚本执行（`skill/service.py:321-363`）、模型探测（`model_service/service.py:336`、`:593`）、
  记忆选择器（`memory/recall/service.py:198-281`）、OAuth 刷新（`mcp_server/service.py:707-750`）、Memory Job 的模型调用
  挪进各自的 `actions.py`，数据部分留在 service.py。工具执行同理：`ToolService.run` 的 Hook 与调用工具、`tools/gateway.py`
  的网关、`tools/context.py` 的执行身份（数据层里只有这几处触达 Hook 与工具）挪进 `tools/actions.py`（ToolExecutor、
  ToolGateway），`tools/service.py` 只剩工具目录与调用记录的同步数据层（批次 A 已完成）。JWT 的签发与校验是认证边界的
  协议动作，不属于事务，挪进 `auth/actions.py`：调用方先验签再查库、查库后再签名，`auth/service.py` 只返回用户与工作区
  （PyJWT 带发 HTTP 的 PyJWKClient，不能进 R1 白名单）。模型服务的供应商输入校验用 httpx 解析地址，随探测一起放进
  `model_service/actions.py`，保存拆成「读出并补齐 → 校验 → 核对角色引用 → 探测 → 写回」，报错先后与拆分前一致。
  Skill 脚本执行（临时目录、写文件、子进程）挪进 `skill/actions.py`，数据层只给出要物化的 bundle；官方预置的读文件与
  YAML 解析挪进 `market/actions.py`，`market/presets.py` 只剩同步写库。`mcp_server/source.py` 并入 `mcp_server/actions.py`：
  McpServerCatalog、McpOAuthCatalog 与新增的 McpServerRequestRegistry（McpServerRegistry 端口的实现，转发给同步的
  McpServerService；第 10 步换成经网关的 McpServerGatewayRegistry）都是把 async 端口接到同步数据层的转发器；OAuth 刷新第 2 步拆成加锁读与写回两段、仍在同一事务里
  持锁跨 HTTP，第 4 步改为刷新租约，McpOAuthCatalog 改经网关（§12.1）。会话存储端口（SessionStore、
  TurnLeaseStore）同理由 `session/actions.py` 的 DatabaseSessionStore 转发给同步的 SessionService，组装根与
  `runtime/execution.py` 的 `lease_store(db)` 改用它；用户取消的半截回答来自事件流，不能进数据层，取消拆成
  `lock_turn_for_cancel`（加锁校验）/ `finish_turn_cancel`（补写、清租约、改终态）两段，转发器在两段之间读取，
  仍在同一事务里持锁。轮次围栏 `fence_turn` 改调 `SessionRepository.lock_turn_lease`（原模块级函数并入仓储）。
  批次 D：运行时持有的 InteractionService、PlanService、PermissionService 换成 interaction / plan / permission 的
  `actions.py` 转发器（InteractionRecords、PlanRecords、PermissionRules，与 ToolCallRecords 同形，组装根的 permissions
  字段改用 PermissionRules）。记忆召回拆成 MemoryRecallService 的 get_context / load_input / fallback_select / freeze
  四个同步方法，`memory/recall/actions.py` 的 MemoryRecallRunner 在调用方事务里依次调用、选择器模型夹在中间；数据层的
  SAVEPOINT 改用 `with db.begin_nested()`（R4 不许数据层调 `.commit()` / `.rollback()`）。Memory Job 的短事务边界
  （MemoryJobRunner、MemoryRetentionRunner）、模型调用、读取段的端点解析（prepare_extraction / prepare_dream，解析器夹在
  两段同步调用之间）以及 Memory Worker 与 Redis 周期锁（原 `worker.py`、`maintenance_lock.py`）并入
  `memory/jobs/actions.py`，各段数据部分是 MemoryJobService 的同步方法；入队与 Dream 门控要的 .env 场景模型名由动作层传入
  `resolve_scenario_model`（数据层不导入适配层，只在工作区没配模型服务时调用）。第 10 步：每一段改为 `memory/jobs/service.py`
  末尾的一个事务脚本（claim_jobs、load_extraction_source、read_dream_model、freeze_dream、finish_extraction、finish_dream、
  record_job_failure、release_worker_leases、cleanup_retention），经不属于任何执行的网关提交；模型端点的解析不再夹在读取事务里：
  提取是「读脚本取来源 → 事务外解析」，Dream 是「读脚本预检（只读校验租约、Job、输入上限）→ 事务外解析 → 一次写加锁重读并冻结快照」，
  报错先后不变。Runner 收网关与组装根注入的模型解析器，Worker 的 lifespan 启停、Redis 周期锁与关闭交还租约不变。导出的独立 REPEATABLE READ 会话挪进
  `memory/actions.py`（第 10 步改为读脚本 `memory.service.export_memories`，网关的读本来就是 REPEATABLE READ 快照，`memory/actions.py` 删除）。提取任务读会话改经 `SessionService` 的 get / get_turn / list_messages_for_extraction。
  批次 E：`TeamService` 改同步、不再持有 bus，`claim_task` 交回 TaskClaim，队友运行器（`runtime/subagent.py` 的
  `_try_claim_tasks`）在原位置发出任务快照；激活围栏的 `lock_activation_lease` 并入 `TeamRepository`，`fence_activation`
  改调它。team 数据层除 emit 外没有非数据库 I/O，不设 `team/actions.py`：TeamMailbox、LeadInbox 的实现（`runtime/team.py`
  的 TeamRuntime、TeamLeadInbox）本身在动作层，与队友运行器、租约存储（ActivationLeases）一样在原事务里 run_sync 调用。
  `skill/parser.py` 拆开（R1：数据层不得导入 yaml，按 §3.4 解析在动作层算好再传入）：值类型与纯规则（SkillBundle、
  validate_frontmatter、哈希、文件编码、路径规范化）留在数据层 `skill/bundle.py`，SKILL.md 的 YAML 解析与序列化、zip 读写
  并入 `skill/actions.py`。上传与 JSON 写入拆成「数据层前置校验 → 动作层解析 → 数据层写入」，报错先后不变，写入时再校验一次
  写权限；导出与 Skill 工具加载正文由数据层取原文、动作层解析。附属文件的 MIME 推断（mimetypes）同样挪进动作层，
  详情经 `SkillMimes` 交给数据层，Skill 工具在动作层按路径现推。数据层仍要按库里原文取 frontmatter 的地方（详情正文、审核通过的
  展示字段、详情预览、安装与升级的快照还原、官方预置上架）改收动作层算好的 `SkillMdParses`（原文 → 解析结果或解析报错）：
  动作层先经只读方法（`current_skill_texts` / `version_skill_texts`）取出要解析的原文，数据层在原解析位置取用，解析失败在那里
  抛出；NUL 检查与 frontmatter 规则仍在数据层的 `SkillBundle.from_content`。

### 3.2 静态规则

全部由 `tests/test_import_isolation.py` 按 AST 检查，含函数体与 TYPE_CHECKING 内；写法沿用现有的进程状态调用检查器
（`tests/test_import_isolation.py:686-757`）与 SessionService 构造计数器（`:944-993`）。

| 编号 | 规则（作用于数据层模块，R6、R8 作用于全仓） | 拦住什么 |
| --- | --- | --- |
| R1 | 第三方导入白名单：`sqlalchemy`（不含 `sqlalchemy.ext.asyncio`、`sqlalchemy.util`）、`pydantic`；其余第三方一律禁止 | httpx、redis、anthropic、openai、mcp、greenlet、anyio 等任何库带来的网络 I/O 或手工 await（`sqlalchemy.util.await_only` 是同步代码里 await 任意协程的逃生口，`_concurrency_py3k.py:109-132`） |
| R2 | 标准库黑名单：asyncio、threading、concurrent、multiprocessing、subprocess、socket、ssl、select、selectors、http、urllib、smtplib、ftplib、signal、shutil、tempfile、glob、importlib、mimetypes；pathlib 只许 PurePath 系列 | 事件循环原语（sleep、Event、Lock、to_thread、create_task）、线程、进程、网络、文件、动态导入；mimetypes 首次推断会读系统 MIME 文件 |
| R3 | 项目内导入黑名单：`database.engine`、`database.uow`、`runtime`（`runtime.scripts` 内部互引除外）、`harness.adapters`（事务型工具模块之间除外）、`hooks`、`core.event_bus`、任何 `actions` 模块 | 引擎与会话工厂、运行时编排、Hook、真实 emit、绕道动作层 |
| R4 | 调用黑名单：`open`、`io.open`、`input`、`print`、`eval`、`exec`、`__import__`、`time.sleep`、`os.system`、`os.popen`；构造 `Session`、`sessionmaker`、`create_engine`；任意对象的 `.get_bind()`、`.connection()`、`.commit()`、`.rollback()`、`.close()`、`.begin()`（`.begin_nested()` 允许） | 文件 I/O、阻塞等待、动态调用、另开会话或取原始驱动连接、脚本自行提交 |
| R5 | 不得 `except BaseException`、裸 `except:`、捕获 `CancelledError` / `GeneratorExit` | 吞掉 run_sync 抛进脚本的取消，让被取消的任务继续发 SQL（§4.1） |
| R6 | 全仓只有 `database/uow.py` 可以导入 `sqlalchemy.ext.asyncio` 与 `database.engine`；例外：`database/engine.py` 建引擎要用前者，组装根可导入后者（它只把引擎交给网关） | 第二种数据库访问方式 |
| R7 | 数据层模块里没有 `async def`、`await`、`async for`、`async with` | 「把数据层函数写回 async」，这是 I1 唯一的语法级缺口 |
| R8 | 只管交给网关的脚本：写脚本返回注解必须是 `Outcome[...]`，任何脚本的返回注解里不得出现 ORM 实体（继承 `Base` 的类，含 SessionMessage 这类不带 Record 后缀的）；网关在提交之前再查一遍实际交回的值（读脚本的返回值，写脚本的 `Outcome.value` 与事件），见到映射实例即抛 TypeError、事务回滚 | ORM 实例离开会话：网关关闭会话之后读到未加载属性、误以为改了实例会落库（§4.1 最后一行） |

上线时按现状计数建白名单（`tests/fixtures/transaction_rule_allowlist.py`），计数只许减少，第 10 步清零（§18）。
第 2 步的 `run_sync` 过渡写法由同一文件的过渡计数器登记：网关以外 `.run_sync(` 调用点的「模块 → 个数」，登记与实际必须相等，
增减都要同步修改，第 10 步清零。**第 10 步已清零**：白名单文件删除，检查器改为「没有白名单、违规恒为零」
（`test_transaction_rules_have_no_violations`），过渡计数器改为「网关以外没有 `.run_sync(`」（`test_run_sync_only_in_gateway`）；
R6 的例外是规则定义本身（`_R6_OWNERS`：database/uow.py；database/engine.py 用 sqlalchemy.ext.asyncio 建引擎；组装根导入
database.engine 只为把 AsyncSessionLocal 交给网关），不是白名单。

- 事务型工具模块按「定义了继承 `TransactionalTool` 的类」识别，不靠登记。
- R8 的脚本按调用点识别：`.write(fence, script, …)` 的第二个实参、`.read(script, …)` 的第一个实参能静态解析到的模块级函数
  （首参为同步 Session），违规记在脚本所在的模块；解析不到的（lambda、partial 等）由网关在运行时检查。
- R8 不管 Service 方法：同一事务内 Service 返回 ORM 给另一个 Service 取出再改，是 CLAUDE.md「架构与职责」第 14 条允许的
  内部编排；实例只在会话关闭之后才不可靠，边界在「脚本 → 网关」。
- 运行时检查遍历 tuple、list、set、frozenset、dict 的键与值、SQLAlchemy Row、dataclass 与 Pydantic 模型的字段，
  下探至多 6 层、按对象身份去重防环，原子值走快速路径，只在发现时才拼位置；1 万个带嵌套字段的值对象约 30 毫秒。
  由实例经 `from_attributes` 构造的 Pydantic 值对象照常通过。

### 3.3 运行时守卫

| 编号 | 做法 | 拦住什么 |
| --- | --- | --- |
| G1 | 网关进入 run_sync 前先 `await session.connection()` 检出本会话的连接，再置工作单元标记（contextvar；greenlet 继承调用任务的 context，`_concurrency_py3k.py:79-82`）；连接池 `checkout` 事件见到标记即抛错 | 静态规则漏掉的「脚本里再开一条连接」 |
| G2 | 网关给每个脚本计时，超过 100 毫秒记告警（脚本名、耗时、行数） | 只观测：定位 CPU 密集或返回大结果集的脚本 |

### 3.4 静态规则拦不住的，与处理

| 剩余项 | 例子 | 处理 |
| --- | --- | --- |
| CPU 密集 | 大 JSON 序列化、token 估算、密码哈希、长文本渲染 | 在动作层算好再作为参数传入；脚本只做 SQL 与轻量规则；G2 定位 |
| 允许库的内部 I/O | SQLAlchemy 事件监听里做 I/O | 白名单只放无 I/O 的库；项目内监听只改语句（`database/engine.py:35-57`） |
| 日志 | handler 同步写 | 允许：handler 统一写 stdout，与现状一致；网络类 handler 必须挂在 QueueHandler 后面 |
| 大结果集、慢查询 | 一次取上万行 | statement_timeout 限单条语句；repository 查询带上限；G2 |
| 通过对象属性拿到驱动连接 | `db.connection().connection.driver_connection` | R4 禁 `.connection()`；G1 兜底不了驱动层，靠 R1 禁 `sqlalchemy.util` 断掉 await_only |

## 4. 执行机制：AsyncSession.run_sync

### 4.1 源码核实

路径相对 `.venv/lib/python3.14/site-packages/sqlalchemy/`，只读查看。

| 问题 | 源码 | 结论 |
| --- | --- | --- |
| run_sync 是什么 | `ext/asyncio/session.py:335-397`：`greenlet_spawn(fn, self.sync_session, *arg, _require_await=False, **kw)` | 脚本拿到的是同一个 AsyncSession 背后的同步 Session，在调用任务里执行 |
| 怎么做 I/O | `util/_concurrency_py3k.py:167-211`：新建 greenlet 跑脚本；脚本里驱动调用 `await_only`（`:109-132`）切回调用方，调用方 `await` 真正的协程（`:196`），结果再切回脚本 | 脚本里的每次 SQL 都让出事件循环，其他任务照常调度；脚本自己写不出 await |
| 驱动 | `.env` 的方言为 `postgresql+psycopg`；`create_async_engine` 选 `PGDialectAsync_psycopg`（`dialects/postgresql/psycopg.py:500-501`、`:800-801`）；连接适配器的 execute、commit、rollback 都是 `await_only(...)`（`:705-731`）；游标在 execute 内 fetchall 预取（`:641-650`）；池为 AsyncAdaptedQueuePool（`:813-820`） | 与现有异步驱动、连接池直接配合；结果在一次 await 里取完，脚本迭代结果没有额外 I/O；等连接也让出事件循环 |
| contextvar | `_AsyncIoGreenlet` 的 gr_context 取驱动 greenlet 的 context（`_concurrency_py3k.py:79-82`） | 脚本读得到调用任务的 contextvar，G1 的标记可用 |
| 被取消、asyncio.timeout 到点 | CancelledError 在 `await result` 处抛出，经 `context.throw(*sys.exc_info())` 抛进脚本当前的 await_only 位置（`:197-201`）；脚本的 except / finally 照常执行。若脚本吞掉它并继续发 SQL，循环继续（`:191-203`），取消被吞 | 取消会打断脚本里正在执行的语句；R5 禁止吞掉；asyncio.timeout 内部同样是 CancelledError |
| 语句或提交中途被打断 | CancelledError、TimeoutError 被视为 exit exception（`_concurrency_py3k.py:61-66`），`Connection._handle_dbapi_exception` 据此标记断连并 invalidate 本连接，不作废整个池（`engine/base.py:2246-2259`、`:2363-2371`）；commit / rollback 走同一路径（`:1129-1132`、`:1146-1149`） | 连接被关闭而不是带着事务回池，服务端随断连回滚，不留无主的 idle in transaction；但提交中途被打断时提交结果未知 |
| 关闭与归还 | `AsyncSession.__aexit__` 在新任务里 close 并 shield（`ext/asyncio/session.py:1068-1070`）；`async_sessionmaker.begin()` 退出时 shield 提交或回滚与关闭（`:1797-1803`） | 外层被取消也会完成关闭、归还连接 |
| 实例在会话关闭后 | `Session.close` → `expunge_all`（`orm/session.py:2592-2611`）；本项目 `expire_on_commit=False`（`database/engine.py:27-31`） | 已加载的列在脱离后可读；未加载的关系与延迟列访问抛 DetachedInstanceError，async 上下文里的懒加载本来就抛 MissingGreenlet。所以脚本返回值一律是值对象（R8） |
| 只读事务 | psycopg 方言支持 `postgresql_readonly` 执行选项（`dialects/postgresql/psycopg.py:835-839`，`base.py:3301`） | read 用连接特性开只读事务，不多发语句 |

**结论**：没有推翻「用 run_sync」的证据。两处发现进了设计：取消会打断脚本内的语句且可能让提交结果未知 → 网关延后取消
（§5.4）与 R5；脚本外的 ORM 实例不可靠 → R8。

### 4.2 为什么不用线程池

| 问题 | 线程池（HugAgentOS） | run_sync（本设计） |
| --- | --- | --- |
| 并发模型 | 两套：事件循环 + 线程，线程数、连接池、限流器要同源配置（`src/backend/core/db/threads.py:10-12`；`src/backend/core/db/engine.py:95-97`） | 一套：只有事件循环 |
| 同步数据库代码忘了丢进线程 | 直接跑在事件循环上，等锁时冻住整个进程；注释记录过这类事故（`src/backend/core/chat/compaction_snapshots.py:25-34`、`src/backend/core/chat/runtime/completion.py:156-166`），至今仍有 async 函数直接同步调用日志（`src/backend/core/chat/runtime/chunks.py:24-33`） | 不存在：同步 Session 只在网关的 run_sync 里出现（R6），async 代码手里没有可以同步调用的会话 |
| 等数据库时 | 占一个线程 | 不占线程 |
| 取消 | 线程不能取消：协程被取消后线程里的事务照常提交，需要 shield 后等线程结束再善后（调研报告 run-transactions.md §4 第 8 条） | 由网关显式决定（§5.4） |
| ORM 实例 | 跨线程传递 | 不跨线程 |
| 驱动与池 | 同步 psycopg2、QueuePool | 沿用现有 psycopg 3 异步驱动与 AsyncAdaptedQueuePool |
| 连接池大小 | 按线程数推导 | 按并发执行数推导（§14） |

### 4.3 对「有争议」的回应

SQLAlchemy 文档（asyncio.rst「Running Synchronous Methods and Functions under asyncio」，rel_2_0_55）说这种用法
「can probably be considered "controversial"」：asyncio 的核心约定是「可能触发 I/O 的语句必须带 await」，run_sync 把一串同步 I/O
打包成一个 awaitable，I/O 处看不到 await。本地 docstring 同样提示脚本里只该有经 SQLAlchemy 适配的数据库 I/O（`ext/asyncio/session.py:378-383`）。

本设计要的正是这样一个区域：**只允许数据库 I/O，不允许 await 任何别的东西**。在 async 数据层里，`await db.execute(...)` 与
`await llm.stream(...)` 语法上一模一样，「事务里等模型、等另一个事务」写得出来、看不出来，这就是死锁文档的根因。
run_sync 把 I/O 分成两类：带 await 的（模型、MCP、Redis、Hook、另一个事务）只能出现在脚本外；脚本里的 I/O 只能是 SQL，
其余由静态规则排除。文档担心的「看不到 await」，在这里是要强制的性质。

## 5. 工作单元网关

### 5.1 接口

```python
# harness/app/uow_port.py：端口与值类型。Session 只在 TYPE_CHECKING 下导入（先例：harness/domain/tool.py 的 ToolContext.db）
@dataclass(frozen=True)
class Outcome[T]:
    value: T
    events: tuple[BusEvent, ...] = ()   # 提交成功后按序 emit；回滚时丢弃
    wake: tuple[WakeHint, ...] = ()     # 提交成功后交给本进程调度器（§9）

@dataclass(frozen=True)
class RunFence:
    kind: Literal["turn", "activation"]
    run_id: UUID                        # 子代理、Workflow 成员用根运行的 ID
    owner: str
    lock: Literal["checkpoint", "terminal"] = "checkpoint"
    allow: frozenset[str] = frozenset({"running"})

class UnitOfWork(Protocol):
    async def write[**P, T](
        self, fence: RunFence | None,
        script: Callable[Concatenate[Session, P], Outcome[T]], /, *args: P.args, **kwargs: P.kwargs,
    ) -> T: ...
    async def read[**P, T](
        self, script: Callable[Concatenate[Session, P], T], /, *args: P.args, **kwargs: P.kwargs,
    ) -> T: ...
```

- `WakeHint(kind, run_id)`、`BusEvent` 都是 core 里的纯值类型，数据层可以导入。
- 实现 `SqlUnitOfWork` 在 `database/uow.py`，由组装根按执行构造（持 session_factory、本执行的 bus、调度器提示口、围栏注册表）。
  围栏函数由所属域提供并在组装根注册：turn → session 域 `fence_turn`，activation → team 域 `fence_activation`，
  网关因此不导入任何 feature 包。
- 实现中的形状：围栏函数 `FenceCheck = Callable[[Session, RunFence], None]`，所属域在 repository 里锁行并读出
  `RunLease(status, owner, expires_at, clock)`，三项校验集中在 `RunFence.verify`（失租原因写进 LeaseLostError 的 details，
  LeaseLostError 沿用 `core/errors.py`）；调度器提示口 `SchedulerHints.hint(wake)` 是同步方法，只置位；网关持有的事件出口
  是 `core.event_bus.RunBus`（emit 加 mark_lease_lost）。组装根的 `sql_unit_of_work(sessions, bus=, hints=)` 是唯一实例化
  SqlUnitOfWork 的地方，围栏注册表 `run_fences()` 进程级缓存，网关构造时校验运行种类齐全。
- 不属于任何执行的进程级组件（MCP OAuth 存储、调度器认领）用另一个端口 `DetachedUnitOfWork`（组装根 `detached_unit_of_work(sessions)`，
  实现 `DetachedSqlUnitOfWork`）：`write(script, *args)` 不收围栏，写脚本 `def x(db: Session, *args) -> T` 直接返回值，产生不了事件与唤醒提示；
  交回 Outcome 由 R8（独立网关的写脚本不得注解为 Outcome）与网关运行时检查（提交前报错回滚）双重拒绝。两种网关共用私有实现，
  属于执行的 `SqlUnitOfWork` 的 bus、hints 必填：初稿（第 4 步）让 bus、hints 可空表示「不属于任何执行」，靠运行时检查拒绝围栏与事件，
  一个本该属于执行的网关漏传 bus 只有运行到交回事件的脚本才报错，违反「不变量由结构保证」，第 5 步前拆成两个类型。
- HTTP 请求（第 10 步）：接口经 `api/deps.py` 的 `get_uow` 拿到不属于任何执行的 `DetachedUnitOfWork`（组装根 `Harness.detached_uow()`），
  接口不代表任何运行，写脚本产生不了事件与唤醒提示。请求里要唤醒运行的写（建会话、人工交互的决定与取消）用第三种端口
  `RequestUnitOfWork`（组装根 `request_unit_of_work(sessions, hints=)`，实现 `RequestSqlUnitOfWork`，运行时经 `AgentRuntime.requests` 持有）：
  不带围栏，写脚本交回 Outcome，唤醒提示提交后交给调度器；请求路径没有事件流的写入权（事件流的 offset 由执行在租约内分配），
  写脚本交回事件即在提交前报错回滚。第 8 步决定与取消用的 `unit_of_work(NullStreamBus)` 会把交回的事件静默丢弃，与 a4ee902 的
  「出口必填、不退化成没有出口」相违，第 10 步改为这一端口；这几个脚本要发的事件（取消的 run_end、提问被取消的会话快照与
  turn_end）本来就由清租约的同一事务预留 offset、提交后补写进该轮次的事件流，出口不变。
- 设成端口是因为它是需要替身的 I/O：黄金测试用记账替身执行真实脚本（§17）。

### 5.2 一次 write

| 步 | 内容 | 区域 |
| --- | --- | --- |
| 1 | 取会话；`await session.connection()` 立即检出连接；置工作单元标记（G1） | async |
| 2 | `run_sync` 进入同步区 | — |
| 3 | fence 非空：锁运行行，checkpoint 用 `FOR NO KEY UPDATE`、terminal 用 `FOR UPDATE`；校验 `lease_owner == owner`、`lease_expires_at > clock_timestamp()`、`status ∈ allow`，任一不满足抛 LeaseLostError（照 HugAgentOS `_locked_owned_run`，`src/backend/core/runs/journal.py:175-197`）。到期判断用加锁之后另取的 `clock_timestamp()`：加锁 SELECT 里算出的表达式可能早于等锁（持锁方没改这一行时不会重算），等锁期间到期的租约会被误判有效 | 同步 |
| 4 | 执行脚本；校验返回值是 Outcome、value 与事件不含 ORM 实例（R8）；flush | 同步 |
| 5 | commit；关闭会话、归还连接 | async |
| 6 | 按序 `bus.emit(event)`；`scheduler.hint(wake)` | async |
| 7 | 返回 `outcome.value` | — |

- 失租：第 3 步抛 LeaseLostError → 回滚 → `bus.mark_lease_lost()`（`core/event_bus.py:183-190`）→ 重抛，执行体走现有失租分支停止。
- 任何异常：回滚、关闭，事件与提示一条不发。
- 提交之后某条事件发出失败只记日志、不抛：数据已经提交（I9），抛出会让调用方把成功当失败、去重试非幂等的脚本。
- fence 为空：不代表任何运行的写（HTTP、调度器认领、取消、回收），由脚本按业务规则自行加锁。
- 锁级别：checkpoint 只改运行行的普通列，NO KEY UPDATE 与外键检查的 KEY SHARE、入队握手的 KEY SHARE 都兼容（§8.3）；
  terminal 要写 `completed_message_id`（非部分唯一索引列，`session/models.py:291-301`），这类 UPDATE 本身就要 FOR UPDATE 级锁，
  所以一开始就取 FOR UPDATE，不在事务里升级。死锁文档 8.5「轮次行改不改」由此定论。

### 5.3 一次 read

- 隔离级别 REPEATABLE READ + 只读（`isolation_level` 与 `postgresql_readonly` 执行选项）：一个脚本一个快照，
  「快照 + 其后的消息」「目录 + 近期原话」这类多查询组合读到一致状态；误写由数据库拒绝。
- 读脚本结束时网关 flush 一次：未 flush 的 ORM 改动同样被只读事务拒绝，而不是在关闭会话时被静默丢弃；读脚本返回 Outcome 直接报错。
- 不校验租约：读没有副作用，失租后最多白读一次，紧接着的写或 offset 校验（`execution.py:230-243`）会发现。
- 返回值是值对象，不是 Outcome；读脚本产生不了事件。含 ORM 实例即抛 TypeError（R8）。

### 5.4 取消、超时与时限

- **取消延后到工作单元结束**：网关把一个工作单元（write 的围栏、脚本、提交、发事件；read 的脚本）放进内部任务，外层 `asyncio.wait` 等它；外层被取消时
  先等内部任务结束，再重抛 CancelledError。理由：不延后时取消会打断脚本里的语句或提交，连接被作废、提交结果未知（§4.1）；
  延后后取消只发生在两个工作单元之间，提交了的一定发出了事件，没提交的一定回滚了。被延后的时长由下表的数据库超时封顶。
  内部任务的结局只由网关取走：外层已被取消时，失租（围栏拒绝，常见于执行体刚从事件总线发现失租、取消了自己）记信息日志，
  其余异常记告警。不用 `asyncio.shield` 等：Python 3.14 起外层先被取消时，shield 会把内部任务随后的异常另报给事件循环的
  异常处理器（exception in shielded future），失租这一预期结局会被报成未处理异常。
- 调用方不得用 `asyncio.timeout` 包工作单元来限时；工作单元的时限由数据库给出。
- 网络断开等原因造成的提交结果未知仍然存在：网关抛出，执行体按失败处理；终态脚本在锁内按库重读收敛，不盲目重试非幂等脚本。
- **撞上时限与锁冲突**（第 11 步实现）：服务器回了带 SQLSTATE 的错误，事务一定没有提交（与上一条的「结果未知」不同）。网关按 SQLSTATE
  识别（55P03 等锁超时、40P01 死锁、57014 语句超时、25P03 事务内空闲超时），加上等连接超时与事务总时长，统一转成
  `core.errors.DatabaseTimeoutError`（消息是可展示的中文，details 只有 reason，不含 SQL、参数与连接信息；日志只记脚本名与原因）。
  锁冲突换新事务重做一次：脚本只有数据库副作用（R1～R4）、不就地修改入参（第 11 步按 AST 扫过数据层），事件与唤醒提示提交后才发出，
  重做与第一次执行没有区别；其余几种出自脚本本身或进程过载，立即重做无益，直接报错。执行体按失败处理（回合 failed，错误事件照原文展示
  这条中文消息、标可重试）；Memory Job 按未预期异常可重试；HTTP 返回 503，外壳与 AgentException 相同。
  它**不继承 AgentException**：鉴权依赖把业务错误改写成 401 / 403，记忆任务把模型解析的业务错误归为不可重试，若继承，一次数据库超时
  就会让客户端当作登录失效、让记忆任务永久失败；作为基础设施故障单列一类，所有按业务错误归类的 `except AgentException` 结构上接不住它。

| 时限 | 机制 | 值（§14） |
| --- | --- | --- |
| 等连接 | pool_timeout | 10 秒 |
| 等锁 | lock_timeout | 5 秒 |
| 单条语句 | statement_timeout | 30 秒 |
| 事务内空闲 | idle_in_transaction_session_timeout | 10 秒 |
| 整个事务 | 网关在每条语句之前核对截止时间（不用 PostgreSQL 17 的 transaction_timeout，见 §14） | 60 秒 |
| 脚本的 Python 耗时 | 数据库约束不了 | §3.4；G2 告警 |

### 5.5 事件与唤醒提示

- 数据层没有 bus：产生通知的 Service 方法把事件值放进返回值交回（如 `TaskService.update` 返回带 task_snapshot 事件的结果），
  脚本汇总进 `Outcome.events`。CLAUDE.md「跨域事件推送责任属数据所属域」的实质不变：事件值仍由所属域构造，只是交回而不是 emit。
- 第 2 步起 `TaskService` 的 create / update / claim_task 交回 `snapshot_event` 构造的快照（TaskChange、TaskClaim），调用方（任务工具、队友运行器、`task/actions.py` 的
  TaskSnapshots）在原位置发出（TeamService 只转交 TaskClaim），推的仍是当前事务里未提交的数据；目标架构里快照随 Outcome.events 在数据提交之后到达。
- 事件 offset 仍在 emit 时由 RunStreamBus 经独立短写预留（`runtime/execution.py:217-243`），emit 顺序就是 offset 顺序。
- WakeHint 只 set 本进程调度器的 Event；丢了只多一个轮询周期的延迟（§9）。

### 5.6 HTTP 请求路径

| 现在 | 目标 |
| --- | --- |
| `get_db` 给整个请求一个 AsyncSession，成功 commit、异常 rollback（`database/engine.py:60-76`） | 删除；`api/deps.py` 提供 `get_uow`，经组装根构造 |
| 鉴权依赖用请求会话查用户与成员（`api/deps.py:23-89`） | `await uow.read(...)` 鉴权读脚本 |
| 跨 Service 的多步写入靠请求事务原子（注册建 user + workspace + member） | 写成一个组合脚本，原子性由脚本边界表达 |
| 准入在请求事务里做完再推流（`agent.py:233-297`） | 一个准入脚本：建会话、预建 Team 名单、入队、建 queued 回合（§8.3），返回 turn_id 与唤醒提示 |
| 夹着外部 I/O 的接口（模型探测、MCP 探测、UserPromptSubmit hook） | 读脚本 → 动作 → 写脚本，写脚本按读到的版本条件写回 |
| SSE 期间请求会话一直开着（`agent.py:385-387` 靠先提交规避） | 请求没有会话；SSE 跟随事件流，必要的读用读脚本（`turn_follow.py:44-46` 的短会话即此形状） |

全仓只剩一种数据库访问方式：动作层 `await uow.read / write`，数据层同步脚本。HugAgentOS 踩过的「请求会话活过 SSE，
把锁钉住整个回合」（`src/backend/core/chat/compaction/service.py:42-58`，引自调研报告）在结构上不存在。

**第 10 步前半（10A）已实现**：

| 项 | 实现 |
| --- | --- |
| 网关依赖 | `get_uow` 给出 `DetachedUnitOfWork`（§5.1），各接口一个读脚本或写脚本，脚本放发起域 service.py 末尾，交回响应 Schema 或值对象；依赖 ORM 关系的响应组装挪进脚本 |
| 鉴权 | `auth.service.authenticate`（交回值对象 `AuthenticatedUser`，含 /users/me 的 profile）、`workspace.service.check_active_member` / `check_workspace_role` 三个读脚本；401 / 403 的改写与文案不变 |
| 组合脚本 | 注册 `register_account`（用户、个人工作区、owner 成员）；发言前置校验 `check_message_target`（写权限、不能切换 Agent / Workflow / Team、新会话 Workflow 可运行）；权限规则的工具名校验与按作用域鉴权合进 `upsert_rule` / `delete_rule` / `list_rules` |
| 条件写回 | 模型服务保存与手动测试：锁行后比较读到的可编辑字段（保存）或连接参数（手动测试），不符 409；MCP 重新探测 `record_probe` 按探测所用的 `config_rev`（新增 base_rev），更新沿用 `apply_update` 的核对；Skill 的 JSON 更新按读到的内容哈希（锁内核对）。zip 覆盖、市场安装与审核按原文取解析结果（`SkillMdParses`，拆分前已有）|
| SSE | 鉴权读脚本读完事务即结束，请求不持有会话；跟随期间的探测（轮次与激活的执行状态、发言由哪个回合负责）是 `runtime/scripts/follow.py` 的读脚本，跟随函数收请求给的读入口 |
| 启动 | 内置工具目录与官方预置同步各是一个写脚本，经组装根的独立网关提交 |
| 未迁（10B） | 发言准入（`AgentRuntime.start` / `WorkflowRuntime.start` 的 admit_message、UserPromptSubmit 前的读、回合配置解析、`admit_and_hint`）与轮次取消（`runtime/execution.cancel_turn`）仍借请求会话，`get_agent_service` 仍依赖 `get_db`（均已在 10B 迁移，见下表） |

**第 10 步后半（10B）已实现**：

| 项 | 实现 |
| --- | --- |
| 执行包装层的租约 | `TurnLeases`、`ActivationLeases` 收组装根交来的不属于任何执行的网关（`Harness.turn_leases()` / `activation_leases()`，运行时与团队运行时经构造参数注入、`launch_*_execution` 必填 `leases`），心跳、offset 预留、只读校验、持有者收尾与清租约各是 `runtime/scripts/execution.py` 的一个事务脚本；租约归属由脚本按 owner 条件写校验、不经运行围栏（收尾只看持有者、不看到期，与之前一致）。删除 `lease_store(db)`、`run_in_session` 与模块级 `TURN_LEASES` / `ACTIVATION_LEASES` |
| 轮次取消 | `cancel_turn(requests, session_id, turn_id)`：读脚本 `read_turn_execution` 看执行状态 → 本进程持有时让任务自己收尾、请求不持有事务地等（以前要显式提交请求会话的只读事务）→ 跨进程或等待超时时，事务之外先从事件流快照取半截回答 → 写脚本 `cancel_turn_execution`（锁轮次行、按落库水位过滤补写、清租约、终态、后继回合）经请求网关提交，唤醒提示提交后交给调度器 → 补写 run_end。`get_agent_service` 改收 `get_request_uow` 给的请求网关 |
| 发言准入 | 每一步一个工作单元，经请求网关（`runtime/scripts/admission.py`）：新会话写脚本 `open_session` → 读脚本 `preview_message`（`SessionService.preview_message`：按准入规则校验目标与模型选项，交回本次生效的模型选项与会话视图，不写库）→ 事务之外按会话视图解析回合配置与模型（`read_turn_config` 与模型解析器各一次读）、执行 UserPromptSubmit → 写脚本 `admit_message`（复检、入队、写模型选项，唤醒提示随 Outcome 交回、网关提交后交给调度器）。`message_mode` 由 `preview_message` 取代；模型选项的校验与求值拆成不写库的 `model_option_values`，`apply_model_options` 用它写入。准入的提交与提示由网关负责，`admit_and_hint`（显式 commit 请求会话再交提示）删除，句柄由 `admitted_handle` 构造 |
| 回合配置 | `configure_turn(read, session, ...)` 收读脚本入口：Agent 绑定、可委派目录与 Team 名单是一个读脚本 `runtime/scripts/config.py` 的 `read_turn_config`（一个快照），执行内经本执行的网关、请求路径经请求网关；`load_delegate_catalog` / `load_team_roster` 删除，目录渲染留作纯函数 `render_delegate_catalog` |
| 运行时不持有会话 | `AgentRuntime`、`WorkflowRuntime` 不再收 `db`、`sessions`、`session_factory`、`rebuild`，收请求网关 `requests`；调度器认领的运行由 `TeamRuntime` 按会话所有者现建运行时、就地绑定执行（不再「独立会话里重建」）。`TeamRuntime` 收不属于任何执行的网关，`_prepare` 读会话所有者是读脚本 `read_session_owner`，`teammate_launch` 的会话、最新回合与成员 Agent 配置是一个读脚本 `read_teammate_source`。`Harness.sessions` 字段删除，`session_factory` 只交给网关 |
| 端口退役 | `harness/app/session_port.py`（SessionStore、MessageWriter、TurnStateStore、TurnLeaseStore、StoredSession、StoredMessage、AdmittedMessage、PartialLoader）与转发器 `session/actions.py`（DatabaseSessionStore）删除；仍有用的值类型 TurnExecutionState、TurnTermination、MessageDraft、drafts_after 并入 `session/service.py`。`api/deps.py` 的 `get_db`、`DatabaseSession` 与 `database/engine.py` 的 `get_db` 删除。§3.1 列出的第 2 步过渡转发器到 10B 全部不在：InteractionRecords、PlanRecords、ToolCallRecords、PermissionRules、LeadInbox / TeamMailbox 实现已在第 5～8 步删除，McpServerRequestRegistry 在 10A 换成经网关的 McpServerGatewayRegistry，DatabaseSessionStore 在本步删除；仍在的 McpServerCatalog、McpOAuthCatalog、PermissionReads、TaskSnapshots 等动作层类都经网关执行脚本，不再转发会话 |
| Memory Worker | 每一段一个事务脚本（`memory/jobs/service.py` 末尾），经不属于任何执行的网关提交；端点解析在事务之外（§3.1 批次 D 的说明） |
| 建表开关 | `AGENTOS_CREATE_TABLES` 与 main.py lifespan 里的 `Base.metadata.create_all` 删除（`.env`、`.env.example`、`Settings.create_tables`、README 三处同步）。理由：表结构的唯一来源是 Alembic 迁移，`tests/test_migration_drift_pg.py` 在只由迁移建出的测试库上比对 ORM 防漂移；create_all 只建缺表、不改已有表，开着它会在开发库上悄悄建出迁移历史里没有的结构（迁移 0030 的注释记录过这类事故：一张只由 create_all 建出的表让迁移不得不用 IF EXISTS），关着它又没有用途——等于给「迁移漏写」留了一条静默兜底，违反「无静默兜底」。它也不能改走网关：建表是 DDL、不是事务脚本，没有正当的运行时用途。两份 PG 测试在临时 schema 里用 create_all 建隔离表属于测试搭法，不受影响 |

## 6. 运行、写者槽与执行阶段

### 6.1 运行表与写者槽

| 运行 | 表 | 写者槽（部分唯一索引） | 围栏锁的行 |
| --- | --- | --- | --- |
| lead / Workflow 回合 | session_turns | `(session_id) WHERE status IN ('queued','running','awaiting_interaction') AND is_deleted = false` | 轮次行 |
| 队友激活 | team_activations | `(member_id) WHERE status IN ('queued','running') AND is_deleted = false` | 激活行 |
| 一次性子代理、Workflow 成员 | subagent_runs | 无，隶属根运行 | 根运行行 |

- session_turns、team_activations 加同形的执行列：`phase`、`attempt`、`end_reason`，沿用已有的 lease_owner、lease_expires_at、
  last_event_offset；status 增加 `queued` 与 `needs_attention`（改 `ck_session_turns_status`、`ck_team_activations_status`）。
  phase、end_reason 可空并各有 CHECK：迁移前的运行没有阶段记录，未结束的运行没有终态原因；取值常量在 `core/runs.py`
  （迁移 0037，§18 第 3 步）。
- 不合并成一张 runs 表：轮次带起止消息与记忆上下文，激活属成员，分属 session、team 两个域；执行列同形，围栏、租约、
  调度按 kind 分派给所属域。tool_calls.run_id 因此是多态 ID，不建外键（§7.1）。
- 状态列进部分索引谓词不会让 UPDATE 升级成 FOR UPDATE（PostgreSQL 只把可被外键引用的非部分唯一索引列当键列），
  检查点改 status 之外的列时 NO KEY UPDATE 仍然够用。

**会话行不再是互斥锁**。现在准入、取消、回收、恢复、唤醒都先锁会话行再看 `sessions.status`（`session/service.py:396-450`），
死锁的热点正是这一行。目标架构里「同一会话同一时刻至多一个写者」由上面的索引直接表达，任何路径都不需要锁会话行；
会话行只在改标题、模型选项、归档时被更新，另在建回合、挂起、决定与终态时刷新 `last_active_at`（会话列表的排序键，
接口原样返回；它不是状态，不参与互斥判断，加锁顺序在轮次行之后）。

| sessions.status 现在的取值 | 目标 |
| --- | --- |
| created、idle、running、awaiting_interaction、failed | 派生，读时由最近的回合（按起始消息倒序）算出：无回合 → idle；最近回合 queued / running → running；awaiting_interaction → awaiting_interaction；最近回合的终态原因 failed / crash_loop / needs_attention → failed（阶段记录上线前结束、没有终态原因的按轮次状态 failed / needs_attention 判断）；否则 idle |
| archived | 列只存生命周期：`lifecycle`（`active` / `archived`），原 `status` 列删除 |

第 12 步按此实现（`session/service.py` 的 `derive_session_status`，迁移 0041）。与初稿的出入：无回合派生为 idle 而不是
created——建会话一直写 idle，created 只是从未生效的列默认值，按 P4「旧取值靠派生得到」以实际存过的值为准；终态的
interrupted 分用户停止（idle）与执行中断（failed）两种，所以判据是终态原因而不是轮次状态；列改名为 `lifecycle`，
读到旧属性名的代码在导入与校验时就失败，不会静默把生命周期当运行态返回（结构保证）。列表查询经 LATERAL 按新索引
`(session_id, started_message_id)` 每个会话取一行（2000 个会话、每个 25 轮时约 5 毫秒）。

- 理由：运行态的事实在 session_turns，会话列是第二份副本，每次迁移要同事务改两处并锁会话行；F11 也是两者共用一列造成的。
  接口字段 `status` 名称与取值不变（`session/schemas.py:75`）。
- 终态的原因记在 `end_reason`：completed、user_cancelled、interaction_cancelled、failed、crash_loop、needs_attention。
  回收不再产生「中断」终态：孤儿要么续跑，要么直接完成，要么 needs_attention（§6.3）。
- `sessions.auto_turns_since_user` 删除，改派生（§8.4）。
- team_members：只存生命周期 `lifecycle`（`active` / `shutdown`），working / idle 由「有无活跃激活」派生（第 12 步实现；
  初稿的「或未读」不对：自主周期用尽的成员有未读也停在 idle，只有 lead 的消息唤醒它）；`activation_id` 列删除，当前激活由
  部分唯一索引唯一确定，团队接口与 TeamList 的 activation_id 取最近一次激活（按创建倒序、同时刻活跃的在前）；`history`
  列删除（第 5 步起历史在 team_member_messages）。`autonomous_cycles` 是业务计数，保留。
- 模型选项「执行中不能改」（`session/service.py:288-289`）改为按派生状态判断，不加锁：运行在 preparing 阶段读一次配置并持有，
  之后的修改只影响下一个回合，这条检查是体验约束，不是数据一致性约束。

### 6.2 执行阶段

| 阶段 | 含义 | 写入它的脚本（同一事务里的数据） |
| --- | --- | --- |
| queued | 已建，待认领 | 建运行脚本：起始消息、轮次行（§8.3） |
| preparing | 已认领：读配置、解析作用域工具、召回记忆 | 调度器认领脚本：owner、租约、attempt + 1（§9） |
| model | 本轮模型调用已发出 | 轮次边界脚本：认领输入入史（§8.2）、轮数 + 1 |
| tools | assistant 消息含 tool_use，工具执行中 | assistant 消息脚本；之后每个工具的意图、结果脚本（§7.3） |
| finalizing | 最终 assistant 消息已落库，待 Stop hook 与终态 | assistant 消息脚本（无 tool_use） |
| awaiting_interaction | 挂起等人（status 同值） | 挂起脚本（§11.1） |
| — | 终态 completed / failed / interrupted / needs_attention | 终态脚本 |

- 每次推进是一次 write，阶段与它概括的数据同一次提交，永远一致；轮次边界脚本每轮都写（即使没有输入），因为它同时推进阶段。
- 队友激活用同一组阶段，按工作周期循环，周期开头的收件就是轮次边界。
- 子代理与 Workflow 成员在 subagent_runs 上只记状态（running / succeeded / failed / interrupted）与结束时的落库水位，不记阶段：回收由根运行按账本与子运行记录决定（§6.3、§13.1），子运行的阶段没有读者（第 9 步按此实现，初稿写的「记阶段只作观测」不做）。

### 6.3 孤儿回收

租约过期的运行（进程崩溃、失联）由调度器的认领脚本按最后提交的阶段处理（§9）：

| 阶段 | 动作 | 理由 |
| --- | --- | --- |
| queued、preparing | 续跑 | 还没发起模型调用，没有副作用 |
| model | 续跑：从已落库历史重新发起本轮调用 | 模型调用没有外部副作用；工具效果只在 assistant 消息提交、意图记账之后才会发生，本轮未落库输出里的 tool_use 不可能已执行 |
| tools | 看本运行的悬空意图（账本 status=running）：没有 → 续跑；全是 safe → 重新执行后续跑；有 reconcile → 对账，结论确定则补结果续跑，否则 needs_attention；有 never → needs_attention | §7.2 |
| finalizing | 直接完成：以已落库的最终消息走终态脚本，不再调模型，不重跑 Stop hook | 结果已持久化；Hook 不重放 |
| awaiting_interaction | 不处理 | 挂起本来就不持租约 |
| 任意，attempt 已达上限 | failed（end_reason=crash_loop） | 防止毒丸运行反复拖垮进程 |

- 续跑 = 新的执行尝试认领同一运行（新 owner，attempt + 1）；事件流 offset 接着 `last_event_offset` 递增，先发
  `run_resumed(attempt, 落库水位)`，前端据此丢弃水位之后已流式显示的内容（P3）；Workflow 回合另按成员子运行给出各自的水位
  （`sub_run_watermarks`，§13.1）。
- needs_attention 是终态：终态脚本给悬空 tool_use 写配对结果「执行中断，结果未知，未自动重试」，账本改 unknown，写者槽释放（P2）。
- 进程正常关闭不再把运行收尾成 interrupted / failed（现状 `runtime/execution.py:443-455`、`:582-594`）：只交还租约
  （`lease_expires_at` 置为当前时间），其他进程或重启后按上表接手。
- 与 HugAgentOS 不同：它把 model_inflight 与工具结果之后的阶段都转 needs_attention，原因是「续写游标没有持久化，重放原始提示
  可能产生新的 tool_call id、重复副作用」（`src/backend/core/runs/journal_recovery.py:148-182`）。我们按消息落库，
  已落库历史本身就是续写游标，重新发起的只是一次没有副作用的模型调用。

### 6.4 不加操作日志表

HugAgentOS 有只追加的 chat_run_operations（`(run_id, operation_seq)` 唯一，`src/backend/core/db/models/chat_runs.py:150-167`）。我们不加：

- 回收只需要「最后提交的阶段」，它在运行行上、与数据同一次提交；
- 每一步的数据本身已在只追加的表里（session_messages、team_member_messages、tool_calls），再记一份操作日志是第二个事实来源，
  两者要互相印证，却不提供新的决策依据；
- 排障与审计用事件流和结构化日志。

## 7. 工具效果账本

### 7.1 tool_calls 新列

| 列 | 类型 | 注释 |
| --- | --- | --- |
| `run_id` | UUID，建索引 | 根运行：lead / Workflow 回合 ID 或队友激活 ID；子代理与 Workflow 成员取根运行 |
| `caller_key` | VARCHAR(160) | 发起方：`lead`、`subagent:{subagent_runs.id}`、`teammate:{成员名}` |
| `tool_use_id` | VARCHAR(128) | 模型侧工具调用 ID |
| `replay` | VARCHAR(16) | 记意图时的重放策略快照：safe / reconcile / never |
| `attempt` | INT，默认 0 | 执行次数；safe 重放、审批后执行时加一 |

- 唯一索引 `(run_id, caller_key, tool_use_id) WHERE 三者非空`；另有 CHECK 要求三列同有同无（`ck_tool_calls_ledger_key`），
  不会出现只写了一部分的账本键漏过唯一索引。replay 可空（账本上线前的记录），有值时只取三档（`ck_tool_calls_replay`）。
- 键里要有 caller_key：子代理与 Workflow 并行成员共用根运行的 run_id，不同模型会话的 tool_use id 只在各自会话里唯一；
  部分 OpenAI 兼容网关给顺序 id（推断），测试替身也常复用固定 id，只按 `(run_id, tool_use_id)` 会误撞。
- 键还要求同一发起方在同一运行的多轮模型调用之间 tool_use id 不重复。若某个 OpenAI 兼容网关每次响应都从 `call_0` 编号（推断），
  第二轮的意图会撞键，§7.4「冲突即不执行」会把一次新调用当成已有记录跳过。第 6 步上线意图 INSERT 前，要在模型输出入史处保证
  本运行内 id 唯一（发现重复即改写），不能只靠网关。已实现（0e505a5）：`runtime/stream_assembler.py` 的 ToolUseIds，撞上本运行
  已用过的 id 改写为「原 id_序号」，续跑与恢复先登记已落库的 id。
- 状态：`awaiting_interaction` →（意图）`running` → `succeeded` / `failed` / `rejected` / `unknown`。新增 `unknown`：
  结果未知、未自动重试（现有取值见 `tools/repository.py:153-185`）。
- run_id 不建外键：它在两张运行表之间多态。挂到哪个运行由围栏保证——只有持租约的运行能用自己的 run_id 写账本。
- replay 存快照：恢复时代码可能已改、MCP server 可能已删，按记意图当时的声明处理。
- `started_at` 是最近一次执行开始的时间（前端契约整理时修正，P2 提示卡的「开始时间」）：新意图 INSERT 时取当前时间，审批后执行与
  safe 重放的 CAS（`claim_ledger`）同一语句改写为当前时间；修正前审批后执行的记录保留挂起时插入的时间，结果未知时显示的开始
  时间早于真正执行。

### 7.2 重放策略

| 策略 | 含义 | 恢复动作 |
| --- | --- | --- |
| safe | 重复执行没有额外副作用 | 重新执行，attempt + 1 |
| reconcile | 能查询外部状态判断是否已生效 | 调工具的 `reconcile(arguments, ctx)`：已生效 → 补结果；未生效 → 重新执行；判断不了 → needs_attention |
| never | 默认值 | 账本 unknown，运行 needs_attention |

- **放在 ToolPolicy**（`harness/domain/tool.py:62-78`）：`replay: ReplayPolicy = NEVER`，与 `requires_approval` 并列。重放策略是工具效果
  契约的一部分，与工具定义放在一起，新工具不声明就是 never（失败即关闭）。HugAgentOS 用按工具名注册的独立表
  （`src/backend/core/runs/tool_effects/registry.py:1-36`），名字与定义分离会漂移。声明 reconcile 的工具必须实现 `reconcile`，
  ToolSet 构造时校验。tool_spec 黄金随之变化，按 CLAUDE.md 第 12 条重新生成（§17）。
- 已实现（§18 第 3 步）：`ReplayPolicy`（safe / reconcile / never，值随意图快照进 tool_calls.replay）；对账接口 `Reconcilable.reconcile(arguments, ctx)
  -> Reconciliation`，结论三选一：`applied(output)` 带补写的结果、`not_applied()` 可重新执行、`unknown()` 判断不了；ToolSet 装配时
  拒绝声明 reconcile 却没实现 `Reconcilable` 的工具。
- MCP 工具恒为 never：注解（readOnlyHint、idempotentHint）是 server 自报的提示，不作为重放依据，管理员也不能按 server 改（P5，已定）。

| 工具 | 类别 | replay | 理由 |
| --- | --- | --- | --- |
| TaskCreate、TaskGet、TaskUpdate、TaskList、WritePlan、TeamList、ListMessages、TeamCreate、TeamSpawn、SendMessage | 事务型 | safe（由类别决定，不可声明别的） | 业务写入与结果同一次提交：有结果 ⇔ 已生效。WritePlan 第 5 步仍是 I/O 型、留在 lead 事务里（见 §7.3 过渡期） |
| Skill、SkillResource | I/O 型，只读，经 `ctx.read` | safe | 只读。不能做成事务型：正文要按 YAML 解析剥离 frontmatter、附属文件要按路径推断 MIME，两者都属动作层（R1 禁 yaml、R2 禁 mimetypes，§3.1 批次 E）；读脚本取原文，解析在脚本外（第 5 步） |
| Read、Glob、Grep、echo、Weather | I/O 型 | safe | 只读（文件工具经会话沙箱，docs/sandbox-design.md 8.3 节） |
| BashOutput、BashStop、BashList | I/O 型 | safe | 只读，或只停本会话的命令；停止已结束的命令没有副作用（docs/sandbox-design.md 8.2 节） |
| Write | I/O 型 | safe | 整文件覆盖，幂等 |
| Edit | I/O 型 | reconcile | 读文件：old_string 已不在且 new_string 已在 → 已生效；old_string 在且 new_string 不在 → 未生效，重新执行；删除（new_string 为空）只看 old_string；其余（new_string 包含 old_string 的追加、两者都不在、读不到文件）判断不了 → needs_attention。原稿只写了「已生效」一条，追加式编辑在已生效后两者都在，按「未生效」重放会写两遍 |
| Agent | I/O 型 | reconcile（第 9 步起；第 3 步先声明 never） | subagent_runs 已 completed → 取回报告；否则子运行账本（caller_key=subagent:{id}）里没有 safe 以外的已执行效果 → 重新执行，有则 needs_attention。前提是能从父调用找到子运行：第 9 步补了指回父调用的列（run_id、caller_key、tool_use_id，迁移 0040），实现见 §13.1「第 9 步已实现」 |
| Bash、SkillRun | I/O 型 | reconcile（会话沙箱起） | 命令 ID 由账本键推导（uuid5），沙箱里的命令助手按 ID 幂等启动：命令账本没有这一行 → 未执行；终态 → 按行补结果；沙箱里没有 → 未执行，重新执行仍用同一个 ID；仍在运行 → 按已转后台补结果；沙箱不在了 → needs_attention（docs/sandbox-design.md 8.1 节） |
| MCP 工具 | I/O 型 | never | 任意副作用 |
| EnterPlanMode、ExitPlanMode、AskUserQuestion | 交互型 | never（默认，不声明） | 不执行，走挂起（§11）；账本里只会是 awaiting_interaction 或终态，不会悬空 |

TeamCreate、TeamSpawn、SendMessage 由「自开短事务 + 后台唤醒」（`runtime/team.py:151-263`）改为事务型：写入在结果脚本里，
唤醒以 WakeHint 交回；TeamMailbox 端口与 `_wake_in_background` 随之删除（第 5 步已实现）。

### 7.3 两类工具的执行

| 步骤 | 事务型 | I/O 型 |
| --- | --- | --- |
| 审核 | 读脚本取 Plan 与权限规则，审核员在脚本外跑（审核链不动） | 同 |
| 被拒、被 PreToolUse 拦截 | 一个写：账本 rejected / failed + 结果消息 | 同 |
| PreToolUse hook | 脚本外 | 脚本外 |
| 执行 | 一个写：意图 → `apply(db, args, ctx)` → 账本终态 → 结果消息 → 事件 | 意图写（running，attempt + 1）→ 脚本外 `run(args, ctx)` → 结果写（账本终态 + 结果消息 + 事件） |
| PostToolUse hook | 脚本外，看到的是已提交的记录 | 同 |

- 事务型工具实现 `TransactionalTool.apply(db: Session, args, ctx) -> ToolOutput`（同步），所在模块属数据层（R1～R8）。
- `ToolContext` 删除 `db` 与 `team`（`harness/domain/tool.py:151`、`:174`），新增 `read`（运行时用 `uow.read` 实现）与 `fence`。
  I/O 型工具要读库（SkillRun 读脚本 `skill/service.py:342`、Agent 读委派配置 `builtin/agent.py:152`）经 `ctx.read(script, ...)`。
- 结果写的围栏失败（执行期间失租）：效果已经发生，改为只按账本 CAS（`status='running' AND attempt=本次`）记一笔迟到结果，
  不写结果消息；配对由接手者或终态脚本负责，迟到结果保留供核对。
- lead、子代理、队友共用这套编排（现在在 `tools/service.py:341-561` 的单个事务里），差异只在「结果写进哪张消息表」。

**第 5 步的实现与过渡期**（`harness/domain/tool.py` 的 TransactionalTool、`tools/actions.py`、`runtime/teammate.py`）：

- 事务型工具：`builtin/task.py`、`builtin/team.py` 里的全部工具（含只读的 TaskGet、TaskList、TeamList、ListMessages：它们所在模块属
  数据层，R7 禁 async；队友也调它们，必须在激活的工作单元里执行）。`apply(db, args, ctx) -> Outcome[ToolOutput]`，任务快照与唤醒
  提示随 Outcome 在提交后发出；`TransactionalTool.__init_subclass__` 拒绝声明 safe 以外的重放策略。
- 工具执行器把落库交给 `CallLedger`：队友是 `runtime/teammate.py` 的 TeammateCalls，每个落库动作一个带激活围栏的工作单元——
  事务型工具的调用记录、业务写入、记录收尾与结果行同一次提交；I/O 型工具「记 running」一次写、脚本外执行、「记录收尾 + 结果行」
  一次写；被审核拒绝、预算耗尽的只写结果行。队友的权限判定经读脚本（`permission/actions.py` 的 PermissionReads）。
- lead 与子代理（第 6、9 步之前仍持长事务）是 `SessionCallLedger`：调用记录随调用方长事务（run_sync 过渡写法），事务型工具在
  **属于本执行、不带围栏**的网关里各自一个短事务提交，提交后发快照、交出唤醒提示。写入立即对队友可见（不必等回合结束），
  调用方长事务从不持有这些行的锁，不会与队友或另一个执行互等（`tests/test_activation_uow_pg.py` 的长事务用例）。
  **过渡期语义**：效果立即提交而调用记录还在长事务里，回合回滚后会出现「有效果、没记录」，任务、团队消息的改动不再随回合失败回滚。
  第 6 步工具改成意图、执行、结果三段（账本）后消除（已消除，见下）。
- WritePlan 留在 lead 长事务里（I/O 型，经 `ctx.db`）：计划行的锁由 lead 的交互流程在同一个长事务里持有（进入、退出 Plan Mode、
  审批都锁计划行，`plan/service.py`），另开短事务改计划会等调用方自己的锁。第 6 步 lead 走网关后改为事务型。
- **第 6 步要收口**：lead 与子代理的调用记录改由账本（意图 → 执行 → 结果）在工作单元里写，`SessionCallLedger`、`SessionBinding`、
  `ToolContext.db` 与 Agent、WritePlan 两处 `ctx.require_db()` 随之删除；WritePlan 改事务型；lead 的审核员改用读脚本判定权限
  （同队友的 PermissionReads），`PermissionRules` 过渡转发器删除。

**第 6 步已收口**（`runtime/calls.py` 的 RunCalls，脚本在 `runtime/scripts/calls.py`）：lead、子代理、队友共用一套账本落库，
差异只在发起方（caller_key：lead / `subagent:{运行}` / `teammate:{成员}`）、结果行写进哪张表与围栏。I/O 型「意图 INSERT（撞键不执行，
按已有记录处理）→ 脚本外执行 → 账本终态与结果行一次写」；事务型「意图、业务写入、账本终态与结果行」一次提交；被审核拒绝、预算耗尽、
入参不合法的只写一条终态记录与结果行。审批挂起时意图记 `awaiting_interaction`，审批后执行 CAS 成 running、attempt 加一。
`SessionCallLedger`、`SessionBinding`、`ToolContext.db` 与 `require_db()`、`PermissionRules` 已删除，WritePlan 改事务型（`builtin/write_plan.py`）。
子代理的调用记在根运行（父回合）名下，第 9 步起写入带根运行的检查点围栏（第 6 步时不带，唯一键保证同一调用至多一条记录）。

### 7.4 至多一次

| 情形 | 闸门 |
| --- | --- |
| 新调用 | 意图 INSERT 带唯一键；冲突说明同一 tool_use 已有记录，不执行，按已有记录处理 |
| 挂起时已记账的调用（审批后执行） | `UPDATE … SET status='running', attempt=attempt+1 WHERE id=? AND status='awaiting_interaction'`，影响 0 行即已执行或已决定 |
| 执行中崩溃 | §6.3 按 replay；never 的调用系统不会执行第二次 |
| 两个执行者 | 租约围栏：失租者的意图写在第 3 步就被拒 |

## 8. 运行输入队列

### 8.1 输入来源

| 消费者 | 输入 | 存放 |
| --- | --- | --- |
| lead | 运行中追加的用户发言 | 新表 `session_inputs` |
| lead | 队友发给 lead 的消息（含空闲通知、关停回应） | `team_messages`（recipient = lead） |
| 队友 | 发给该成员的消息 | `team_messages`（recipient = 成员名） |
| lead | 后台命令的完成通知（lead 与子代理发起的命令） | `sandbox_commands`（recipient = lead、notice_state = pending） |
| 队友 | 该成员发起的后台命令的完成通知 | `sandbox_commands`（recipient = teammate:{成员名}） |

完成通知与队友消息同受自动回合上限约束，认领时随入史标 consumed（docs/sandbox-design.md 9.2 节）。

- `session_inputs`（session 域）：id、session_id、user_id、content、created_at、consumed_at、consumed_turn_id、consumed_message_id；
  部分索引 `(session_id) WHERE consumed_at IS NULL`。前端联调时加 `client_input_id`（客户端发言ID，迁移 0042）与部分唯一索引
  `uq_session_inputs_client_input (user_id, client_input_id) WHERE client_input_id IS NOT NULL`（幂等键，§8.5）。
- 不把用户发言并进 team_messages：team_messages 是团队通信记录（ListMessages、团队面板读它），带消息类型与协议请求；
  用户发言是对话输入。两者共用一个认领函数与同一组限额。
- UserPromptSubmit hook 在提交发言的 HTTP 动作里、入队之前执行，被拦截则请求失败；注入的发言因此同样经过 hook
  （现在只对回合起始消息执行，`agent.py:440`）。
  **第 8 步前置提交已实现**（第 7 步时仍只对回合起始消息执行，注入的发言漏执行、续跑又重新执行一次，都违反 hook 的契约
  「用户输入提交时、进模型前」）：`AgentRuntime.start` 先按准入的规则读一次目标会话（`SessionService.message_mode`，校验不通过
  直接报错、不执行 hook；新建 Team 会话的名单也在这之前读）并结束读事务，在事务之外对这条发言执行一次 hook（极速模式不执行；
  由哪个回合认领要到轮次边界才定，不带 turn_id），附加上下文作为该输入的数据随入队脚本落库（`session_inputs.additional_context`，迁移 0038）。组装模型请求时读脚本按本轮消息取出它们认领的输入的附加
  上下文（`SessionRepository.input_contexts`），追加在各自入史的那条 user 消息之后（一条消息认领多条输入时按到达先后、段间空一行），
  只进本回合的请求，之后的回合把它们当历史、不再拼；续跑不再执行 hook，挂起的续跑状态也不再冻结附加上下文。Workflow 会话与
  队友消息触发的自动回合不执行（与之前一致）。hook 现在没有拦截能力（HookOutcome.block 只用于 PreToolUse）。
  极速模式已删除（迁移 0044），上文「极速模式不执行」不再适用。
  **第 9 步前置修正**：前置提交让新会话首条发言的 `HookContext.session_id` 为 None，把判空推给每个 hook 作者，削弱了「所有事件
  都带归属会话」的契约。改为新会话先由写脚本 `runtime/scripts/admission.py` 的 `open_session` 建会话并提交（Team 会话先取名单、
  同一事务预建运行时团队与 idle 成员，不可用时报错、不建会话），拿到会话 ID 后再按上面的顺序读目标、在事务外执行 hook、入队；
  `HookContext.session_id` 恢复为 int。执行 hook 这一步失败（回调自身出错按 fail-open 放行，这里指请求在等 hook 时被取消等）
  或其后的准入失败时会话已建、没有输入，与「会话已建、首回合失败」同类，可见、可在其中重发。

### 8.2 认领即入史

- 轮次边界脚本（每次模型调用前）：按 created_at 合并两类未消费输入，`FOR UPDATE SKIP LOCKED` 取前 20 条，按正文累计 2 万字截断
  （首条总取，超长的一条不会卡住队列），渲染成一条 user 消息写入当前运行（队友消息仍是 `<team-inbox>` 块，用户发言原文），
  标记已消费，同一次提交。超出的留给下一个边界或终态脚本。参照 `src/backend/core/chat/steer_queue.py:341-356`。
- 一经认领就在历史里：失败、取消、崩溃都不重投递，也不会丢。HugAgentOS 的 steer 多一段认领租约，是因为注入与入史分两步
  （`src/backend/core/chat/runtime/steering.py:132-136`）；我们的入史就是注入，不需要那段租约。
- 限额是 session 域与 team 域的常量：保护性上限，不是部署参数。队友侧第 5 步已实现：`team/service.py` 的 INBOX_CLAIM_LIMIT（20）、
  INBOX_CLAIM_MAX_CHARS（20000），认领在轮次边界脚本 `TeamService.begin_round` 里。lead 一侧第 7 步已实现：会话域的 INPUT_CLAIM_LIMIT（20）、INPUT_CLAIM_MAX_CHARS（20000），
  `SessionService.claim_round_inputs` 合并认领用户发言与 lead 收件（团队域交出 `LeadMail` 值、按 ID 标已读），按到达先后渲染：
  用户发言原文、相邻的队友消息合成一个 `<team-inbox>` 块，段间空一行。
- **认领的信号（前端契约整理时补，P3「未认领的发言显示为排队中」）**：修正前边界认领不发事件、消息上没有输入 ID、刷新后读不到
  还没认领的发言，前端只能等流结束再刷新。补齐三处，都只增不改：
  - 事件 `input_claimed`（会话级事件，`{type, data: {session_id, turn_id, message_id, input_ids}, sequence}`）：边界认领到用户发言时
    由 `begin_turn_round` 交回，提交后发出；offset 预先留好、同时记作入史消息的 stream_offset（§13.2 的不变量）。一条消息可合并多条
    发言，所以是 `input_ids` 列表（按到达先后）；只认领到队友消息时不发。reducer 把它折叠进快照的 `inputs`
    （`[{message_id, input_ids, sequence}]`），晚到的订阅者从 `run_snapshot` 也能知道；`run_resumed` 不丢弃它（不大于水位）。
    回合的起始发言（准入建回合、终态建后继时认领）没有这个事件：新回合的流从 `run_started` 开始，发言接口的流有 `run_switched`。
  - 消息列表的每条消息多 `input_ids`（`session_inputs.consumed_message_id` 反查，起始发言也有；其余消息与输入表上线前的旧消息为空列表）。
  - `GET /api/sessions/{session_id}/pending-inputs`：可读会话里还没被认领的用户发言（`input_id`、`session_id`、`turn_id` 为负责它的
    活跃回合、`content`、`created_at`，按到达先后），认领之后不再列出。
  - **客户端发言ID的回显（前端联调时补，只增）**：凡是对外给出 input_id 的地方都带上客户端发言ID（§8.5，没传时为 null）：
    `input_queued`、`run_switched` 的 `client_input_id`；`input_claimed` 的 `client_input_ids`（与 `input_ids` 平行）与快照 `inputs`
    的同名字段（带它之前写下的事件折叠时按「没有提供」补 null，保持平行）；排队发言接口条目的 `client_input_id`；消息列表每条
    消息的 `client_input_ids`（与 `input_ids` 平行）。

### 8.3 入队与终态的握手

入队脚本（用户发言、队友 SendMessage 与空闲通知共用 `enqueue_lead_input`）：

1. 插入输入；
2. `SELECT 活跃轮次 … FOR KEY SHARE`：有 → 结束，它必然认领这条输入；
3. 没有 → 判断准入（Workflow 会话不收队友消息、极速模式不收队友消息（该模式已删除）、纯队友输入且自动回合到上限 → 停放，结束）；
   在 SAVEPOINT 里认领输入建起始消息、插入 queued 轮次；撞部分唯一索引 → 回滚到 SAVEPOINT，回到第 2 步（至多 3 次，否则抛错）；
4. 返回 `Outcome(value=提交结果, wake=[新轮次])`。

终态脚本（terminal 围栏 = 轮次行 FOR UPDATE）写完本轮次终态后，同一事务认领未消费输入；有则建后继轮次
（`id = uuid5(命名空间, f"{本轮次 id}:next")`，`INSERT … ON CONFLICT (id) DO NOTHING`，queued），返回其唤醒提示。

| 交错 | 结果 |
| --- | --- |
| 入队先拿到 KEY SHARE | 终态的 FOR UPDATE 等它提交；终态随后的认领是新语句，看得到这条输入 → 建后继 |
| 终态先拿到 FOR UPDATE | 入队的 KEY SHARE 等终态提交；读已提交下对被更新的行重新判定条件，轮次已非活跃 → 第 2 步落空 → 第 3 步：终态若建了后继，插入撞唯一索引 → 回到第 2 步锁住后继，由后继认领；终态没建后继则入队自己建 |
| 没有活跃轮次，两个入队并发 | 部分唯一索引只让一个插入成功；输家回滚 SAVEPOINT（它认领的输入恢复未消费），回到第 2 步锁住赢家的轮次 |
| 运行在轮次边界认领 | 检查点锁（NO KEY UPDATE）与 KEY SHARE 兼容，入队不被挡；未提交的输入对边界不可见，留给下一个边界或终态 |

- 证明要点：活跃运行存在时，入队与终态都要锁同一条运行行（KEY SHARE 与 FOR UPDATE 冲突），后到者一定看到先到者的结果；
  不存在时，部分唯一索引让建运行串行化。没有第三种状态，所以没有「消息已提交但没人负责认领」的窗口（I6）。
- 确定性 ID：终态脚本因提交结果未知被重跑、或接手者对同一轮次再收尾时，后继收敛到同一个 ID。
- **第 7 步已实现**（`session/service.py`）：入队脚本是 `SessionService.admit_message`（用户发言，HTTP 准入）与 `ensure_lead_turn`
  （团队域写入发给 lead 的消息之后在同一事务调用），共用 `_ensure_lead_turn`（第 2～3 步，至多 `ENQUEUE_ATTEMPTS` 次）。所有终态
  （完成、失败、需要人工处理、用户取消、交互取消、调度器就地收尾、Workflow 回合）都经 `_close_turn`：轮次行 FOR UPDATE → 写终态与
  会话状态 → `_open_successor`（`successor_turn_id`）。与初稿的出入：后继不用 `ON CONFLICT (id) DO NOTHING`，先按 ID 查、再在
  SAVEPOINT 里插入，撞写者槽（另有活跃回合会认领这些输入）就不建，语义相同；用户发言一律写 session_inputs（新回合的起始发言也是
  一条立即消费的输入），§8.4 的「最近一次用户输入」才有统一的事实来源。
  **前端联调时补**：`_close_turn` 交回建出的后继回合 ID（没建时为空），收尾结果 `TurnTermination.successor_turn_id` 带着它，
  交给调度器的唤醒提示（`TurnTermination.wake`）由它派生（另加「挂起那次执行收尾时决定已先提交、本轮次回到待认领」的
  `requeued`），对外返回的后继回合与调度器收到的提示出自同一个值，不从提示反推。
- **加锁顺序**：轮次行在会话行之前。入队对活跃轮次持 KEY SHARE 之后才可能写会话行（建回合、准入时写模型选项），终态持轮次
  FOR UPDATE 之后写会话状态；人工交互的请求路径与恢复前半段（第 8 步前仍以会话行互斥，`SessionService.lock_required`）
  改为先锁会话的活跃轮次（FOR UPDATE）再锁会话行，否则「交互路径持会话行等轮次、带模型选项的入队持轮次 KEY SHARE 等会话行」成环。
  **第 8 步起**人工交互路径不再靠会话行互斥（`lock_required` 删除）：决定与取消先锁暂停点所属的轮次行（决定 FOR NO KEY UPDATE，
  与入队的 KEY SHARE 兼容；取消与提问被取消要写终态，FOR UPDATE），再锁暂停点行、请求行，最后才写会话行，同样是「轮次行 → 会话行」
  （§11.2）。
  入队本身不锁会话行：插入输入与回合只对会话行持外键的 KEY SHARE，与其他事务的 NO KEY UPDATE 兼容。
- 终态原因不影响后继判断：用户取消后若还有未消费输入，同样建后继（与现状一致：取消后 sweep 会为未读起自动回合）；
  停止按钮是否同时停放已排队的输入属 P1。
- 取代：提交后 kick_lead（`agent.py:474-477`、`:664-666`）、`lock_for_team_turn` 的 SKIP LOCKED 会话行（`session/service.py:428-450`）、
  sweep 对 lead 的兜底；也取代旧稿「最后一轮有未读就再跑一轮」：边界只在模型调用前，越过最后一个边界才到的输入一律交给后继回合。
- 队友同构：激活终态脚本（激活行 FOR UPDATE）检查该成员未读，有则建后继激活；发给成员的入队脚本对其活跃激活取 KEY SHARE，
  没有则建 queued 激活。成员已关停时不建（发给已关停成员的消息照旧被拒）。单次激活的周期上限
  （TEAMMATE_MAX_CYCLES_PER_ACTIVATION）到达时同样以后继激活交接，取代 `ActivationEnd.HANDOVER` 后的 wake_members（`runtime/team.py:348-349`）。

### 8.4 回合来源与自动回合上限

- origin：认领到的输入里有用户发言 → user，否则 team（决定回合完成时是否写记忆、记忆选择器是否取本回合原话，team-mailbox-design §4.4）。
- 自动回合数派生：最近一次用户输入（session_inputs.created_at）之后新建的 origin=team 回合数。到 `AGENTOS_TEAM_MAX_AUTO_TURNS`
  时纯队友输入不建回合，停放到用户下次发言，由用户发言建的回合（或注入的运行）一并认领。
- 删除 `sessions.auto_turns_since_user`（`session/models.py:68-73`）：计数是回合与输入两张表的函数，存一份就要在两处同步。
- **第 7 步已实现**：`SessionRepository.team_turns_since_user`，「最近一次用户输入」取 session_inputs 与 origin=user 回合的创建时间
  较晚者（第 7 步之前的会话没有输入记录）；列已在第 12 步删除（迁移 0041）。停放只针对纯队友输入：有排队的用户发言时队友消息
  一并认领；Workflow 会话、极速模式（已删除，迁移 0044）、已归档会话不收队友消息。

### 8.5 用户发言撞上运行中的回合

这是产品语义，P1 已定为注入（停止按钮显式取消）。两种语义用同一套机制：

| 语义 | 提交发言的动作 |
| --- | --- |
| 注入（推荐默认） | 入队脚本；活跃回合在下一个轮次边界认领；等待审批时发言排队，不替代审批，决定之后的第一个边界认领 |
| 取消 | 动作层先从事件流取在途内容（§13.2），再一个脚本：中断活跃回合（终态，partial 按水位过滤）+ 入队；终态脚本照常建后继回合 |

第 7 步之前：用户回合执行中返回 409（`session/service.py:396-405`）；自动回合先取消再准入（`agent.py:251-254`）。

**第 7 步已实现（注入）**：准入不再按会话状态拒绝（已归档仍 409），发言入队；有活跃回合（queued、running、awaiting_interaction）
就注入它。HTTP 响应形状只增不改：仍是 SSE；新回合与原来一样第一帧 `run_started`；注入时执行句柄带 `input_id`，第一帧是
`input_queued`（session_id、turn_id、input_id），随后按订阅接口的语义跟随该回合（`run_snapshot` → 之后的事件 → `run_end`）。
发言越过了该回合的最后一个边界时由后继回合认领。**第 8 步前置提交**：发言接口的流按 input_id 跟随
（`runtime/turn_follow.py` 的 `_follow_input`）：读到的 run_end 是终态而输入不是这个回合认领的，按库里的事实
（`SessionService.input_turn`：已认领取认领它的回合，还没认领取会话的活跃回合，它或它的后继必然认领，I6）切过去，推一帧只增的
`run_switched`（session_id、turn_id 为新回合、previous_turn_id、input_id），再按订阅语义（快照 → 之后的事件 → run_end）跟随，
直到认领该输入的回合结束；没有回合负责（会话已归档）时结束。run_end 一定在终态提交之后写出，读到它时认领关系已是终态之后的事实。
挂起等人（run_end 为 awaiting_interaction）不是终态，但流照常在这里结束，与新回合的流一致：排队的发言在决定之后由同一回合
认领，由决定接口的流跟随（§11.2）。停止按钮是轮次取消接口：
用户取消、交互取消与调度器就地收尾都不停放队列，排队的发言由同一事务建的后继回合处理；还没被认领的 queued 回合也可以取消。
**前端契约整理时补**：租约过期、等调度器续跑的 running 回合（持有者崩溃、失联或进程关闭交还）之前一律 409「该轮次没有执行中的
任务」，现在与执行中的回合同一条路停止：取消脚本锁轮次行（FOR UPDATE，与调度器认领的 SKIP LOCKED 互斥），按落库水位补写事件流里
的在途内容、悬空 tool_use 补「已取消」，清残留租约、写终态并补写 run_end(interrupted, cancelled)；残留持有者之后的写在围栏处失租，
调度器不再认领它。可停止的是 queued（含已决定待认领）与 running（不论租约）；awaiting_interaction 一律 409「轮次正在等待人工交互,
请使用交互取消接口」（之前没有残留租约时报的是「没有执行中的任务」），已结束的 409「该轮次没有执行中的任务」。
**2026-11-20 用户拍板：停止按钮对任何未终结的回合都有效**——queued（含已决定待认领）、running（执行中，或执行中断、租约过期待续跑）
与 awaiting_interaction（等审批、等回答）；只有已结束的回合 409「该轮次没有执行中的任务」。等人的回合之前的 409 取消：取消脚本
（`cancel_turn_execution`）锁轮次行之后按锁内看到的状态分派，等人的交给与暂停点取消同一条收尾（`runtime/scripts/interaction.py` 的
`stop_waiting_turn` → `_cancel`，§11.3）：暂停点与待处理的请求取消（回应者是回合发起人，停止接口只有会话创建者能调）、等待中的
调用配对「已取消」（与停止执行中回合的文案一致）、账本 rejected，轮次 interrupted（user_cancelled），有排队的发言时同一事务建后继
回合（响应的 `session_status` 为 running），提交后补写会话快照、turn_end(user_cancelled) 与 run_end(interrupted, cancelled)。
HTTP 响应形状不变（`{turn_id, status: "interrupted", session_status}`）。**前端联调时补（只增）**：停止接口的响应多
`successor_turn_id`——收尾的同一事务为排队发言建了后继回合时是它的 ID（与库里认领那条发言的回合一致，此时 session_status 为
running），否则为 null；前端不必再查 active-turn 才知道接手的回合。暂停点取消接口同样补上（§11.3）。会建后继回合的接口只有
这两个直接返回 JSON；提问被取消走决定接口，返回的是 SSE（按订阅语义），归档、删除不收尾回合。挂起已提交、那次执行还没收尾（残留租约）时同样停掉，
残留持有者收尾时失租；停止赶上本进程执行挂起（读状态时还在执行，本进程收尾按挂起写了 run_end）时不把 awaiting_interaction 当结果
交回，接着走取消脚本。与用户的决定同时到达时按轮次行的锁先后收敛（§11.2）。
准入带的模型选项在入队握手之后写入，执行中同样生效于之后的回合（§6.1，「执行中不能改」只剩会话 PATCH 接口的体验约束）。

**客户端发言ID（前端联调时补，只增）**：本页连发两条时，前一条的流可能在收到 `input_queued` 之前断开，拿不到 input_id，只能按
正文对上（正文可能重复）。按正确性，关联不应依赖流是否送达：发言接口的请求体新增可选 `client_input_id`（客户端生成，建议 UUID；
1～64 个字母、数字、下划线或连字符，首字符不能是符号），落库到 `session_inputs.client_input_id`，同时是幂等键：
- 幂等范围是发起用户（`(user_id, client_input_id)` 的部分唯一索引）：新会话的请求没有会话 ID，按会话就覆盖不了「新会话首条发言的
  重试」；客户端 ID 是 UUID，按用户已足够区分。已软删除的输入（随会话删除）仍占着它，重复提交得到「会话不存在」，不会重新执行。
- 重复提交（与已入队的那条正文、会话一致；新会话的请求不比会话，会话由第一次提交建出）不建第二条输入，返回与第一次等价的流，
  按订阅语义：那条发言是某回合的起始消息时订阅这个回合（`run_snapshot` → 之后的事件 → `run_end`），还在排队或已在轮次边界认领的
  与注入时同形（`input_queued` 带原 input_id 与 client_input_id → 按这条输入跟随）。同一 ID 而会话或正文不同（或工作区不同）是
  另一条发言误用了它：409「客户端发言ID已用于另一条发言」，details `{client_input_id}`，什么都不改。
- 判定与 hook：动作层在一切之前先读一次（`replay_client_input`）；已入队就不建会话、不执行 UserPromptSubmit、不再入队。没有才走原来的
  准入（新会话 → 读目标 → 事务外执行 hook → 入队写）。入队写里输入的插入在 SAVEPOINT 里，撞唯一索引按约束名识别（`violated_constraint`，
  不先查后插）：PostgreSQL 让后到的插入等先到的事务提交后才报冲突，此时回滚到 SAVEPOINT（Workflow 新会话在准入写里建，一并撤回），
  本次请求先建的新会话（Agent、Team 由 `open_session` 先提交）还没有输入与回合、ID 也没交给客户端，同一事务软删除，再按先入队的那条
  返回。所以 hook 对同一条输入只执行一次：顺序的重试（常见情形：第一次已提交）不执行；只有两个请求都在对方入队之前读过（重试在
  第一次还在执行 hook 时到达）才各执行一次，后入队的一方丢弃自己的附加上下文。不做「入队之前先占位」：占位要给输入加一个不可
  认领的中间态，还要处理占位后崩溃的悬空占位（超时接管又会重跑 hook）；hook 是事务外的外部调用，对外部副作用本来就只能做到
  「已识别的重复不再执行」，与已有的「hook 已执行、随后准入失败」同类。
- 新回合的起始发言没有 `input_queued`：发言接口的流就是这次请求的响应，`run_started` 的 turn_id 由客户端按自己的 client_input_id
  对上；流在 `run_started` 之前断开时，用同一 ID 重发拿到等价的流（订阅那个回合，`run_snapshot` 带 turn_id），刷新后消息列表的起始
  发言带 `client_input_ids` 与 turn_id。不在发言接口的流里再补一帧：新回合的流第一帧是 `run_started` 是既有契约，前面插帧是改不是增，
  而上面两条路已能对上。

## 9. 调度器：唤醒只是提示

| | 现在 | 目标 |
| --- | --- | --- |
| 启动 lead 回合 | 准入事务里认领租约，提交后本进程启动（`agent.py:374-397`） | 准入只建 queued 回合并给提示；调度器认领后启动 |
| 唤醒 lead | 后台任务 wake_lead（`runtime/team.py:225-263`），登记在 `_pending_wakes`（`:49-86`） | 入队或终态脚本建 queued 回合（§8.3），提示 |
| 唤醒队友 | wake_members 认领 working 成员（`runtime/team.py:274-286`） | 同上，建 queued 激活 |
| 兜底 | sweep 每 15 秒（`runtime/team.py:372-381`，`core/config.py:141`） | 1 秒轮询 |
| 孤儿回收 | run_reaper_loop（`runtime/recovery.py:22-115`） | 同一个认领脚本按阶段处理（§6.3） |

`RunScheduler`（`runtime/scheduler.py`，随 lifespan 启停，每进程一个）：

```text
循环：
    等 Event，或 run_scheduler_poll_seconds 超时
    额度 = run_max_local_executions − 本进程执行中的数量
    claimed = await uow.write(None, claim_runs, owner 前缀, 额度)
        # queued 或租约过期的运行，FOR UPDATE SKIP LOCKED，按 created_at；过期的就地按 §6.3 决策
    逐个启动本地执行（launch_turn_execution / launch_activation_execution）
```

- 提示只 set Event，不建任务：工具、终态、HTTP 路径里没有任何唤醒协程（参照 `src/backend/core/memory/outbox/worker.py:129-134`）。
- 多进程：任一进程都可能认领；SSE 按 run_id 跟随 Redis 事件流，与执行在哪个进程无关。
- 额度是背压：进程只认领跑得动的运行，连接池按它推导（§14）。
- 新增部分索引：session_turns、team_activations 各 `(created_at) WHERE status = 'queued'`；过期扫描沿用 `ix_session_turns_lease_expires_at`
  （`session/models.py:240-244`）与激活表的同类索引。
- 删除：`_pending_wakes`、`wait_pending_wakes`、`_wake_in_background`、`_after_delivery`、`TeamRuntime.wake_lead / wake_members / sweep`、
  `run_reaper_loop`、`AGENTOS_RUN_REAPER_INTERVAL_SECONDS`；`main.py:60-76` 的 reaper 任务与 `wait_pending_wakes` 换成调度器启停。
- 关停：先停认领，再停本地执行并交还租约（§6.3），其他进程 1 秒内可接手。
- **第 5 步已实现（只认领激活）**：`runtime/scheduler.py` 的 RunScheduler（组装根 `run_scheduler()`，进程级；lifespan 启停），
  认领脚本 `runtime/scripts/activation.py` 的 `claim_activations` 经不属于任何执行的网关执行：待认领与执行中但租约过期（含没有租约）
  的激活，`FOR UPDATE SKIP LOCKED` 按创建先后；尝试次数到 `run_max_attempts` 的转 failed（crash_loop）、成员转空闲并通知 lead
  （前端契约整理时与 lead 回合对齐：同一事务清残留租约并为 run_end 分配 offset，`ActivationClaims.terminations` 交回，调度器补写
  run_end(failed)；修正前激活的事件流没有 run_end，订阅方要空等三轮约 15 秒才合成）；
  其余就地认领（新 owner、attempt + 1、待认领的阶段推进到 preparing，续跑的保留最后提交的阶段），由执行体按阶段续跑（§10.1）。
  新配置 `AGENTOS_RUN_SCHEDULER_POLL_SECONDS`、`AGENTOS_RUN_MAX_LOCAL_EXECUTIONS`、`AGENTOS_RUN_MAX_ATTEMPTS`。
  已删：`_pending_wakes`、`wait_pending_wakes`、`_wake_in_background`、`_after_delivery`、`TeamRuntime.wake_members / sweep`、
  `reap_orphan_activations`、run_reaper_loop 与 sweep 的成员部分；关停不再把激活收尾成 interrupted，只交还租约。
- **第 7 步已实现（回合进入调度）**：准入、入队与终态只建 queued 回合并交回 `WakeHint("turn", …)`；认领脚本 `claim_turns`
  （`SessionService.claim_turns`，`SessionRepository.lock_claimable_turns` 只锁轮次行、连同会话锁定的 Workflow）认领 queued 回合
  （进入 running、阶段 preparing，`TurnClaim.fresh`）与租约过期的 running 回合（按阶段续跑）；就地收尾的（补写 run_end，收尾建出
  后继时置位提示）：尝试到上限的 failed（crash_loop）、没有持有者的遗留 running 回合与租约过期的 Workflow 回合 interrupted
  （Workflow 编排不逐步落库，第 9 步之前不续跑；第 9 步起续跑，见 §13.1）、恢复人工交互中途失联的 awaiting_interaction 回合只清租约（第 8 步改续跑）。
  `TeamRuntime.launch_turn` 按会话分派给主运行时或 Workflow 运行时的 `launch_turn`。执行包装层在进程关闭时交还 lead 回合的租约
  （`finish_turn_execution(hand_back=True)`，到期时间置为当前、持有者不变、不写 run_end）。已删：`TeamRuntime.wake_lead / sweep_leads`、
  `LeadWake`、`LeadWaker`、`LeadInbox` 与 `TeamLeadInbox`、`runtime/recovery.py`（`reap_orphan_turns`、`run_reaper_loop`）、启动时的
  一次回收、`AGENTOS_RUN_REAPER_INTERVAL_SECONDS`、`start_team_turn`、`lock_for_team_turn`、`running_team_turn`、准入里的租约认领与
  直接启动。
- **第 8 步已实现（交互回合进入调度）**：人工交互已决定的回合是 queued、阶段 awaiting_interaction，认领时进入 running、阶段推进到
  tools（`TurnClaim.interaction`），由执行体接着执行挂起时那一批工具（§11.3）；它的执行中途失联是普通的租约过期 running 回合，
  按阶段续跑，执行体看到暂停点仍在 resuming 就从本批接着执行，账本保证已批准的工具至多一次。等人的 awaiting_interaction 回合
  租约过期只可能是挂起已提交、持有者写出 run_end 之前失联：只清租约、补写 run_end（挂起本来就不持租约），不再有「恢复中途失联」这一类。
  执行包装层收尾时轮次已是 queued（挂起提交之后、收尾之前用户已决定）：run_end 仍按挂起写，清租约之后再交出这个回合的提示；
  所有收尾的提示都改在清租约之后交出，调度器随即认领得到。

## 10. 队友

### 10.1 历史追加表

`team_member_messages`（team 域）：id、session_id、member_id、activation_id、role、content（中立形状，与 session_messages.content 同构）、
stream_offset、token_estimate、provider、model、created_at；索引 `(member_id, id)`。

- 每一步写一行（收件 user 消息、assistant、工具结果、「[认领任务]」），不再每个周期整体重写 `team_members.history` 的 JSON 文本
  （`team/models.py:100-104`）。整体重写的问题不只是 TOAST 开销：历史只能在周期末一次写回，与「每步提交」矛盾。
- 读：按 `(member_id, id)` 顺序加载，读时修复配对（I8），还原复用 `messages_from_rows`。
- 迁移回填现有 history JSON 为行，读路径切换后删列（§18 第 12 步，迁移 0041 已删）。
- 第 3 步起双写（读仍走 history，第 5 步切换）：`TeamService.finish_cycle` 写回 history 的同一事务里，由数据层解析同一份
  history 与追加表对齐——已落库的行是新历史的前缀则只追加其后的部分（记本次激活）；不是前缀（给缺身份块的旧历史补身份块）
  则软删旧行整段重写、激活 ID 留空。双写在 SAVEPOINT 里，新表收不下（JSONB 不收 `\u0000`，TEXT 里的 history 收得下）时
  回到 SAVEPOINT 记告警、旧字段照常写回；provider、model、stream_offset 双写期不填（history 里没有）。
- 第 5 步已切换：读写都只走 team_member_messages，每一步追加（轮次边界的身份块、初始任务、收件与「[认领任务]」，assistant
  带 provider、model，工具结果），`team_members.history` 不再读也不再写。不保留双写：第 12 步删列之前它只是第 3 步迁移回填的来源，
  新的写入没有读者，继续写只会让两份事实分叉，且双写要求周期末整段写回、与每步提交矛盾。缺身份块的旧历史在读出时补上身份块
  （只进请求、不落库），不再整段重写。stream_offset 仍不填（§13.2 随第 6 步）。`\u0000` 已定（第 5 步前）：
  领域消息的值类型（`harness/domain/messages.py` 的 UserMessage、TextBlock、ThinkingBlock、ToolCall 入参、ToolResult）在构造时把
  U+0000 换成 U+FFFD，入史的 user 文本一律经 UserMessage 构造；落库的与模型下一轮看到的是同一份，session_messages 同样适用。
- 被续跑的激活从已落库的行接着跑；末尾已是不带工具调用的 assistant 文本且没有新收件时，直接以该文本收尾、不调模型
  （Anthropic 会把末尾的 assistant 消息当续写前缀）。第 5 步实现（`runtime/teammate.py`）：按最后提交的阶段——preparing、model
  从已落库的历史开新周期（model 阶段重新发起本轮调用）；finalizing 以末尾的最终答复直接走周期收尾；tools 阶段从最后一条 assistant
  里第一个没有结果的调用接着执行（循环逐个顺序执行工具，它之后的调用一定没执行过）：它若是事务型工具，效果与结果同一次提交，
  缺结果即没执行，直接执行；若是 I/O 型工具按重放策略——safe 重新执行，reconcile 先对账（已生效补结果、未生效重新执行、判断不了），
  never 与判断不了的转 needs_attention：这个调用配对「执行中断，结果未知，未自动重试」，同一条消息里其后的配对「未执行：本次激活已结束」，
  成员转空闲并通知 lead（「[需要人工处理] …」）。第 6 步账本上线后「结果未知」按账本判断（续跑时第一个缺结果的调用在账本里是 running
  即结果未知），队友历史行写 stream_offset；`run_resumed` 只在 lead 续跑时发（P3），队友续跑沿用激活事件流。

### 10.2 激活的工作单元

| 时点 | 脚本 |
| --- | --- |
| 认领 | 调度器 `claim_runs` |
| 周期开头、第 2 轮起每轮 | 轮次边界脚本：收件认领入史；收到 lead 的消息时 autonomous_cycles 置 0 |
| 认领任务 | 一个写：任务条件 UPDATE + 「[认领任务]」行，任务快照事件进 Outcome（修 F3：行锁只持续这一次写） |
| assistant、工具 | 同 lead（§7.3），结果写进 team_member_messages |
| 周期收尾 | 写：autonomous_cycles + 1；到上限或无事可做时走终态 |
| 激活终态 | terminal 围栏（激活行 FOR UPDATE）：终态、给 lead 的空闲或失败通知（经 lead 的入队握手，§8.3）、检查本成员未读建后继激活 |

第 5 步的实现（脚本在 `runtime/scripts/activation.py`，数据规则在 `team/service.py`）：

| 时点 | 工作单元 |
| --- | --- |
| 认领 | 不属于任何执行的网关 `claim_activations`（§9） |
| 准备 | 短会话读运行边界、模型、继承的记忆（第 9 步前沿用 run_sync 过渡，读完即结束事务；作用域工具的解析在读事务之外） |
| 现场 | 读脚本 `load_activation`：成员快照、全部历史、最后提交的阶段 |
| 每轮开头（含第 1 轮） | `begin_activation_round`（checkpoint 围栏）：没有历史时先写身份块与初始任务；收件认领（至多 20 条、2 万字）与可认领任务一并入史，阶段 → model；任务快照随 Outcome。任务认领合进轮次边界，不单独一次写：两者都在模型调用之前、同属「这一轮的输入」，行锁一样只持续这一次写 |
| assistant | `append_activation_step`（checkpoint）：一行，阶段 → tools 或 finalizing |
| 每个工具 | 见 §7.3 第 5 步：事务型一次写；I/O 型两次写（之间在事务外执行） |
| 周期收尾 | `end_activation_cycle`（terminal 围栏）：锁成员行，autonomous_cycles + 1；已关停 → 结束；还有该处理的未读（lead 的总要处理，别人的在自主周期没用尽时处理）→ 同一激活继续（阶段回到 preparing），本激活周期数用尽时结束本激活并建确定性 ID 的后继激活（`successor_activation_id`）；否则转空闲、结束激活并给 lead 发空闲通知 |
| 失败、需要人工处理、尝试到上限 | terminal 围栏（尝试到上限在认领脚本里）：补齐悬空 tool_use 的配对结果，成员转空闲、记终态与 end_reason，通知 lead |

- 投递（`TeamService._deliver`）与周期收尾、终态都锁成员行，彼此串行；投递在成员 working 且没有活跃激活（写者槽）时建 queued 激活
  并交回 WakeHint，周期收尾在锁内看未读——两者谁先提交，后到者都看得到对方，没有「消息已到、没人认领」的窗口（I6 的队友一侧）。
  加锁顺序「激活行（围栏）→ 成员行」，投递只锁成员行，不成环。
- 已读不再回滚：一经轮次边界提交就在历史里，激活失败、被取消、崩溃都不重投递（原「周期回滚重回未读」的至少一次语义取消）。
- 自主周期用尽时 lead 的未读仍让本激活继续（原实现此时转空闲，激活期间到达的 lead 消息会滞留到下一条消息才被处理）。

- 队友回 lead 的 SendMessage、空闲通知都走 lead 的入队握手，lead 空闲时在同一事务里建 queued 回合。死锁文档里
  「工具里同步等唤醒」那条 Python 边不再存在，也不需要后台任务兜着。

## 11. 审批挂起与恢复

### 11.1 挂起

审核结论 ask → 一个挂起脚本（terminal 围栏：轮次行 FOR UPDATE，允许 running）：

- 账本：需审批的调用记为 awaiting_interaction（唯一键已占）；
- 暂停点（runtime_suspensions）存续跑状态：本批剩余调用、预算；交互请求（interaction_requests）；
- 轮次 status = phase = awaiting_interaction，清租约；
- 事件：交互请求。

挂起的回合仍占写者槽：历史里有未配对的 tool_use，新回合不能排在它前面。挂起不占执行资源与连接，任何进程都能恢复它。

**第 8 步已实现**：第 6 步的挂起脚本（`runtime/scripts/turn.py` 的 `suspend_turn`）按上面写：terminal 围栏、账本 `record_awaiting`（唯一键
已占）、暂停点与请求（同一暂停点上再次挂起时追加请求，暂停点回到 pending）、轮次与阶段 awaiting_interaction、执行尝试次数清零、
交互请求事件随提交发出。租约由执行包装层写完 run_end(awaiting_interaction) 之后清除。续跑状态不再冻结 UserPromptSubmit 的附加
上下文（第 8 步前置提交起它随输入落库，§8.1）。

### 11.2 决定（HTTP）

一个写脚本，首个有效决定生效：`UPDATE interaction_requests … WHERE id=? AND status='pending'`，影响 0 行 → 已被决定，返回现状。

| 决定 | 同一脚本里 |
| --- | --- |
| 拒绝 | 账本 rejected，写配对结果 |
| 提问回答、Plan Mode 进出 | 写结果 |
| 批准 | 账本保持 awaiting_interaction，由执行体 CAS 成 running；选「总是允许」时同时写权限规则 |

之后暂停点改 resuming，轮次 status 改 queued（phase 保留），返回唤醒提示。HTTP 立即返回并跟随该轮次事件流，请求里不执行任何工具（修 F1）。

**第 8 步已实现**（`runtime/scripts/interaction.py` 的 `decide_interaction`，经属于请求的网关、不带围栏执行；第 10 步起是 `RequestUnitOfWork`，§5.1）：

| 步 | 内容 |
| --- | --- |
| 1 | 按请求找到所属轮次，锁轮次行：只改状态的决定 FOR NO KEY UPDATE，提问被取消要写终态 FOR UPDATE；轮次不属于该会话 / 不是发起人 403 |
| 2 | 锁暂停点行；`normalize_decision` 规范化响应（改参数按平台工具 schema 校验、作用域工具不许改参数 422、MCP 工具的全局「始终允许」要工作区 owner / admin） |
| 3 | `InteractionService.decide`：`UPDATE interaction_requests … WHERE id=? AND status='pending'`；0 行时相同响应按重放返回现状（什么都不改），不同响应 409，已取消或失效报错；暂停点下请求都已回答进入 resuming |
| 4 | 目标调用：拒绝、回答、Plan Mode 进出写配对结果（账本 `awaiting_interaction → rejected / succeeded` 的 CAS，0 行即已执行或已决定）；批准只把审批后的入参记进续跑状态，账本保持 awaiting_interaction |
| 5 | 轮次 queued、会话 running，唤醒提示随提交交给调度器 |

- 「总是允许」不在决定脚本里写：执行体核对挂起时冻结的路由快照没变之后、执行这次调用之前才写（`grant_always_allow`），路由已变的
  调用记为拒绝、不写规则，与第 8 步前一致。
- 决定脚本不发事件（请求路径没有事件流的写入权）：拒绝、回答等写下的结果由接着执行的执行体在事件流里补发一次 tool_result。
- 提问被取消与交互取消（§11.3）同一写法：回合在这个脚本里中断，HTTP 提交后补写 run_end。提问被取消时脚本另交回会话快照（session_ready）与 turn_end(user_cancelled) 两个事件值，清租约的同一语句把它们的 offset 紧排在 run_end 之前分配，
  请求路径提交后按「会话快照 → turn_end → run_end」补写（第 8 步前由恢复执行补发，前端据此离开等待交互状态；P3 事件契约只增不改）。
  2026-11-20 起暂停点取消与停止按钮走同一条收尾，三个入口补写的帧相同；收尾事件随终态（`TurnTermination.closing`）交回，
  条数与事件由同一个值带着，不会对不上。
- 决定与停止同时到达（2026-11-20）：两者都先锁轮次行（决定 FOR NO KEY UPDATE、提问被取消与停止 FOR UPDATE，互相冲突），按先后收敛。决定先到：
  回合已回到待认领，停止按 queued 的路径停掉（已批准的调用配对「已取消」、账本 rejected，暂停点随终态 failed，只补写 run_end）。
  停止先到：请求已取消，决定的 CAS 落空后读到 cancelled，409「人工交互已经取消，不能再提交决定」（失效的 409「人工交互已经失效，
  不能再提交决定」），details `{request_status}`，什么都不改；之前是未指定状态码的 500「人工交互请求已处理或已失效」。
- HTTP 跟随：事件流游标在决定之前取，`ExecutionHandle.follow="next_run"` 跟随决定之后接着执行的那次运行；挂起那次执行晚于决定写出的
  run_end(awaiting_interaction) 在下一次 run_started 之前不下发（决定之后回合一定会继续：被认领执行，或被停止并另写终态的 run_end）。
  同一决定的重放与提问被取消按订阅语义返回现状。

### 11.3 恢复

调度器认领 → 执行体读暂停点 → 已批准调用走意图写（CAS awaiting_interaction → running）→ 锁外执行 → 结果写 → 本批剩余调用 →
暂停点 resolved → 主循环。执行中崩溃按 §6.3 的 tools 阶段处理，never 的已批准工具不会被执行第二次。
取消交互：一个脚本，请求 cancelled、配对结果「用户取消」、账本 rejected、轮次 interrupted（end_reason=interaction_cancelled）。

**第 8 步已实现**：

- 认领：`claim_turns` 认领 queued 且阶段 awaiting_interaction 的回合（进入 running、阶段 tools、`TurnClaim.interaction`），
  `AgentRuntime._produce_interaction` 准备执行体（按会话解析作用域工具与回合配置，与新回合同一条路），`LeadExecution.continue_interaction`
  经读脚本 `load_interaction_batch` 取续跑状态（本批调用、挂起前已完成的、已批准的目标调用与「总是允许」范围、预算、路由快照）。
- 执行本批：目标调用账本仍是 awaiting_interaction 即已批准，`execute_one(existing=…)` 的意图写 CAS 成 running、attempt 加一，
  落空不执行；其余调用照常审核执行，可能在同一暂停点上再次挂起（挂起脚本追加请求）；处理完由 `resume_turn_running` 完结暂停点、
  阶段推进到 tools，再以冻结的预算回到主循环。
- 续跑：恢复中途失联是普通的租约过期 running 回合（§9），`LeadExecution.resume` 先看暂停点是否仍在 resuming，是则从本批接着执行：
  目标调用账本已是 running 时按 §6.3 处理（never → needs_attention，safe 重新执行），仍是 awaiting_interaction 时照常 CAS 执行。
- 取消交互：`cancel_interaction` 脚本，锁轮次行（FOR UPDATE）→ 暂停点与请求 → 目标调用配对「用户取消」、账本 rejected → 本批其余
  悬空调用补「已取消」配对（第 8 步前不配对，违反 I8）→ 轮次 interrupted、会话 idle、有排队的发言时建后继回合 → 清残留租约并为
  run_end 分配 offset；只对等人的回合有效，已决定的回合用轮次取消接口停止。前端契约整理时修正：已决定（回合待认领或执行中）
  再调交互取消由未指定状态码的 500「会话当前没有待处理的人工交互」改为 409「人工交互已经决定，不能再取消；要停止本轮执行，请使用
  轮次取消接口」，回合已结束的 409「人工交互所在的轮次已经结束」，details 都是 `{turn_id, turn_status}`，什么都不改（与 1bdd462
  「用户操作能撞上的冲突一律 4xx」一致）。前端联调时补（只增）：响应在原有暂停点字段之后多 `session_status`（与停止接口一致）
  与 `successor_turn_id`（收尾的同一事务建出的后继回合，没有排队发言时为 null），取自同一个收尾结果（`CancelledInteraction`
  的暂停点与终态）。
- 终态收尾暂停点：`_close_turn` 在同一事务里把轮次还没完结的暂停点（pending、resuming）改 failed、未回答的请求 expired，
  已决定但被停止、失败、转需要人工处理的回合不会留下挡住之后挂起的暂停点（`create_suspension_with_request` 要求会话没有未完结的暂停点）。
- 停止：已决定、待认领的回合可以用轮次取消接口直接中断（悬空调用补「已取消」配对）；执行已批准工具期间取消与任何执行中的回合一样，
  工具在锁外执行，取消接口不等它（修 F1）。**2026-11-20 用户拍板**：等人的回合同样可以用轮次取消接口停止，与暂停点取消只有一条
  收尾（`_cancel`），入口差异只有目标调用的配对文案与终态原因（`_WaitEnd`：暂停点取消「用户取消了运行暂停点。」/ interaction_cancelled，
  提问被取消「用户取消了问题交互。」/ interaction_cancelled，停止按钮「用户取消了本轮执行，该工具调用未完成，结果未知。」/ user_cancelled）；
  三者都补写「会话快照 → turn_end(user_cancelled) → run_end(interrupted, cancelled)」。暂停点取消接口因此在 run_end 之前多两帧
  （之前只有 run_end；按 P3 只增不改与一致性定：提问被取消已有的两帧不能删，补齐到另两个入口），接口本身保留、其余行为不变。
- 删除：`AgentRuntime.prepare_interaction_response`、`_launch`、`_produce_resume`、`_apply_interaction_response`、`_fence_lease`、
  `_emit_resume_end`、`runtime/interaction_flow.py`（InteractionFlow、ResumeBatch、ResumePoint、RESUME_*）、`interaction/actions.py`
  （InteractionRecords）、`plan/actions.py`（PlanRecords）、`tools/actions.py` 的 ToolCallRecords、`SessionService.lock_required`、
  `ensure_interaction_resumable`、`claim_turn_lease`、`resume_turn`、`InteractionService.resolve_request`、`ToolService.get_interaction_call_required`、
  `complete_call`、`reject_awaiting_call`、`ToolRepository.succeed`、`reject_awaiting`、`InteractionRepository.lock_pending_request`、
  `resolve_request`，会话存储端口与转发器的 `lock_required`、`ensure_interaction_resumable`、`claim_turn_lease`、`lock_owned_turn`、
  `cancel_interaction_turn`、`release_turn_for_detached_end`，`lock_active_turn` 的 exclusive 形态，执行体围栏的 resuming 形态。

### 11.4 保留我们优于 HugAgentOS 的做法

HugAgentOS 在工具前置 hook 里原地 await 审批（`src/backend/core/llm/tool_permissions/service.py:258`），决定放共享 TTL 存储 CAS
（`src/backend/core/llm/runtime/interaction_store.py:79-93`）；等待中的回合协程一直活着，绑在进程上，重启即丢，等待时长受进程寿命约束。
我们挂起落库、释放租约与执行资源，任意进程可恢复；照搬的只是「决定 CAS 首个有效者胜」与「批准与执行共用幂等键」。

## 12. 事务外调用：读脚本 → 外部调用 → 条件写回

| 场景 | 读脚本 | 事务外 | 条件写回 |
| --- | --- | --- | --- |
| 上下文压缩（`harness/app/compaction.py:79`） | 快照基线（最新快照 ID、覆盖到的消息 ID）与待压缩消息 | 压缩模型 | 带围栏写快照，条件：会话最新快照仍是基线；快照只覆盖本回合之前的历史，回合失败也有效 |
| 记忆召回（`memory/recall/service.py:198-281`） | 本轮次已冻结则直接返回（续跑幂等）；否则取目录与近期原话 | 选择器模型（`memory_selector_timeout_seconds`） | 冻结：插入上下文，`UPDATE session_turns SET memory_context_id=? WHERE id=? AND memory_context_id IS NULL`，0 行则读回已冻结的；热度回写同一事务 |
| 记忆继承（子代理、队友） | 父回合冻结结果 | — | — |
| 回合完成写记忆 | — | — | 终态脚本里调同步的 `MemoryProvider.on_turn_completed(db, turn)`，内置实现登记提取 Job；提交后 `after_commit` |
| 记忆提取 Job | 认领（SKIP LOCKED + 租约）与准备（`memory/jobs/service.py:309-318` 已是此形状） | 提取模型 | 条件：Job 租约仍属本 Worker |
| Workflow 路由（`workflow.py:568`） | 配置、历史 | 路由模型 | 带围栏写路由结果与阶段 |
| Workflow 成员 | — | 每个成员是子运行（§13.1） | 各自带根围栏的写 |
| Workflow 汇总 | 成员产出 | 汇总模型 | 终态脚本：最终消息、完成、后继检查 |
| 作用域工具解析（`agent.py:433`；A1） | server 列表（`mcp_server/source.py:30-33`） | 建连、列工具 | 工具快照按 config_rev 条件写回（`mcp_server/source.py:91-97` 已是） |
| 模型连通性探测（`model_service/service.py:336`、`:593`） | 端点配置 | HTTP | 按配置版本条件写回探测结果 |

MemoryProvider 端口新形状（外部记忆框架的接入点，签名变化要同步 docs/agent-architecture.md 第 5 节）：

| 方法 | 现在（`harness/app/memory_port.py:22-46`） | 目标 |
| --- | --- | --- |
| `recall(turn)` | 在调用方事务里执行，调用方提交 | async，自管：读脚本 → 选择器 → 冻结写 |
| `inherited(turn)` | 调用方会话里只读 | async，自管读脚本 |
| `on_turn_completed` | async，在调用方事务里、提交前 | 同步 `on_turn_completed(db: Session, turn) -> MemoryWriteTicket \| None`，在终态脚本里执行，属数据层；外部实现在这里登记 outbox 行，保证可靠投递 |
| `after_commit(ticket)` | 提交后自管 | 不变 |

### 12.1 MCP OAuth 刷新

第 4 步之前 `McpServerService.refresh_token_locked` 持 token 行 FOR UPDATE 跨一次 OAuth HTTP 往返（`mcp_server/service.py:707-750`），违反 I1；
第 2 步只换颜色，把加锁读与写回拆成两段同步调用，仍在同一事务里持锁。第 4 步（已实现）改为刷新租约：`mcp_server/actions.py` 的
`McpOAuthCatalog.refresh_token_leased` 经不属于任何执行的网关（`detached_unit_of_work`，§5.1）执行 `mcp_server/service.py` 末尾的脚本，
下表每一段都是独立的短事务或事务外调用。

| 步 | 内容 |
| --- | --- |
| 1 读 | token 未临近过期（`mcp_oauth_refresh_skew_seconds`）直接用（适配层 TokenCell）；进入刷新后库里已不是调用方手里那份（别处刷新过、重新授权）直接用 |
| 2 取刷新租约 | 脚本 `claim_oauth_refresh`：`SELECT … FOR NO KEY UPDATE SKIP LOCKED` 锁 token 行，再 `UPDATE mcp_oauth_tokens SET refresh_lease_owner=?, refresh_lease_expires_at=clock_timestamp()+ttl WHERE id=? AND version=? AND is_deleted=false AND (refresh_lease_owner IS NULL OR refresh_lease_owner=? OR refresh_lease_expires_at < clock_timestamp())`；行被锁着或 0 行 → 别人在刷：脚本外每 200 毫秒重读，token 变了就用新的，租约过期则接手，总等待不超过 ttl，超过抛 `McpTokenRefreshTimeout`（判为需要重新授权） |
| 3 刷新 | 事务外 OAuth HTTP，限时 `AGENTOS_MCP_OAUTH_REFRESH_TIMEOUT_SECONDS`（默认 10 秒）；失败、超时、取消都放手租约（`release_oauth_refresh` 只清自己的租约） |
| 4 写回 | 脚本 `finish_oauth_refresh`：`… SET token…, version=version+1, refresh_lease_owner=NULL, refresh_lease_expires_at=NULL WHERE id=? AND refresh_lease_owner=? AND version=? AND is_deleted=false`；0 行 → 丢弃本次结果、回到 2 重读；授权服务器明确拒绝 → 同条件软删 |

- ttl = HTTP 时限 + 5 秒余量（`REFRESH_LEASE_MARGIN_SECONDS`），活着的刷新者不会失租。「按用户串行刷新，防 refresh_token 轮换互相作废」的语义不变，
  串行化从「持行锁」换成「持租约」。
- 删除 `REFRESH_LOCK_TIMEOUT_SECONDS`、`McpTokenLockTimeout`、`lock_token_for_refresh`；端口 `McpOAuthStore.refresh_token_locked` 改为
  `refresh_token_leased(server_id, user_id, stale_access_token, refresh)`，回调 `McpTokenRefresh` 只做换 token，「已被别处刷新」由第 1、2 段判断。
- 与初稿的出入（按正确性定）：
  - 取租约先 `SKIP LOCKED`：初稿的 CAS 是单条 UPDATE，行被别的事务锁着时会等锁。完成授权的请求事务软删旧 token 行后、提交前还要拉快照
    （夹着 MCP HTTP），刷新路径若在其中等这把锁，等待环有一条边在 Python 里；改为不等锁、按别人在刷轮询，等待由 ttl 封顶。
  - 写回落空后重读，token 未变且租约空闲（接手者没拿到结果就放手了）时用已拿到的结果写回，不发第二次 HTTP：refresh_token 可能已被本次轮换，
    再发一次只会被拒、把 token 软删。token 已变或已撤销时照初稿丢弃本次结果。
  - 刷新没有结果时放手租约（初稿未写），等待者不必等到期；放手经网关，调用方被取消时也会跑完（§5.4）。
  - 标记失效（调用中 401 且刷新失败，`invalidate_oauth_token`）改为条件写：库里仍是被拒那份、且没有未过期的刷新租约才软删，
    不误删刷新者即将写回的那一行；不再持行锁、不再 `SET LOCAL lock_timeout`。
  - 外层事务：调用方可能处在外层事务里（回合事务、请求事务），这几段短事务在另一条连接上，提交不依赖外层事务。回合事务不写 token 表；
    完成授权的请求（`McpAdminService.complete_oauth`）请求事务持有本人旧 token 行锁时拉快照，快照改用 `GrantedToken`（只用刚换到的 token，
    不读库、不刷新），刷新路径因此不在持有 token 行锁的外层事务里走。该请求本身「请求事务跨 MCP HTTP」属 §5.6，第 10 步已处理：请求不再持有事务，token 写入是独立提交的写脚本。

## 13. 子运行、取消与失败语义

### 13.1 一次性子代理与 Workflow 成员

- 先排并发闸门再建 subagent_runs（修 F4）；建记录一次写，caller_key = `subagent:{id}`。
- 围栏沿用根运行：`SubAgentLauncher.run`（`harness/app/ports.py`）加 `fence: RunFence`，Agent 工具从 `ctx.fence` 取；
  子运行每次写都锁根运行行（checkpoint）并校验，根失租后子运行的下一次写即抛 LeaseLostError
  （同 HugAgentOS 子代理沿用父 run 的 owner，`src/backend/core/llm/subagents/execution.py:250-268`，引自调研报告）。
- `IsolatedSubAgentLauncher` 不再开会话（`harness/bootstrap.py:428`）。Workflow 顺序、路由成员不再复用回合会话（修 F5，`workflow.py:384`、`:576`）。
- 子代理的消息历史只在内存里，子代理本身不续跑；根运行恢复时 Agent 工具按 reconcile 处理（§7.2）。
- 根运行的终态脚本把其下 running 的 subagent_runs 改 interrupted，悬空意图按 §6.3 处理。

**第 9 步已实现**（`runtime/subagent.py`、`runtime/scripts/subagent.py`、`runtime/workflow.py`、`runtime/scripts/workflow.py`，迁移 0040）：

| 项 | 实现 |
| --- | --- |
| 闸门与建记录 | `SubAgentRunner.run` 先进并发闸门，闸门内读继承的记忆、一次写 `open_subagent_run` 建记录并提交，再跑 ReAct 循环；结束一次写 `finish_subagent_run`（只在仍是 running 时写，记报告或错误与结束时的落库水位）。排队期间不建记录、不占连接（运行器没有数据库会话） |
| 不开会话 | `SubAgentRunner` 不再持有数据库会话：会话的模型选项经读脚本 `read_session_options`（值对象 `ModelOptionsView`），模型解析经组装根的 `Harness.model_resolver()`（每次独立短会话查完即关）；`IsolatedSubAgentLauncher` 与队友准备、Workflow 成员都按父执行的事件出口装配运行器（`Harness.subagent_runner(bus=...)`） |
| 根围栏 | `SubAgentLauncher.run` 收 `bus: RunBus`、`fence: RunFence`、`parent: ToolCallKey`，父回合即 `fence.run_id`；`ToolContext` 加 `fence` 与 `call`（这次调用的账本键），工具网关从绑定（`CallBinding.fence()`、`key_of()`）注入，Agent 工具缺任一抛中文异常。建记录、账本、结束都带根运行的检查点围栏 |
| 失租 | 子运行的写在根围栏上失败即抛 LeaseLostError；网关随即让父执行的事件出口失租、执行包装层取消执行，调用方多半收到的是取消（取消延后到工作单元结束，§5.4）。工具自身抛失租时 ToolExecutor 不记结果（效果是否完整未知），Agent 的意图保持 running，交给接手者对账；子运行记录保持 running，由根运行的终态或续跑时的重新执行收尾 |
| 父调用键 | subagent_runs 新列 run_id、caller_key、tool_use_id（同有同无，`ck_subagent_runs_parent_key`）与 stream_offset，状态加 interrupted（`ck_subagent_runs_status`）；部分唯一索引 `uq_subagent_runs_parent_running` 保证同一父调用至多一条 running。Agent 工具的父调用是它在根运行账本里的键（lead / tool_use id），Workflow 成员是 `ToolCaller.workflow(turn_id).key("member:{agent_id}")` |
| 重新执行 | 同一父调用再建记录前，先把上一次还在 running 的打断（interrupted），它账本里执行中的意图改 unknown（`ToolService.close_caller`） |
| 终态 | `_close_turn` 在同一事务里 `TeamService.interrupt_subagent_runs(turn_id)`；lead 的悬空意图照旧由 `_pair_dangling` → `close_run` 收尾，Workflow 的失败与需要人工处理（`end_workflow_turn`）同样 `close_run` |
| Agent 对账 | `AgentTool.reconcile`：读脚本 `team.service.read_parent_call` 取父调用的子运行现状——最近一次 succeeded → 按报告重建结果（verification 重算判定，委派取运行标识）补上；否则历次子运行的账本里有 safe 以外、已开始执行（attempt > 0）的调用 → unknown（needs_attention），没有 → not_applied（重新执行）。对账上下文由 `resolve_dangling` 带上这次调用的账本键 |

Workflow 回合逐步落库与续跑：

| 时点 | 工作单元 |
| --- | --- |
| 现场 | 读脚本 `load_workflow_turn`：会话、起始发言、已冻结的计划、各成员步骤的子运行现状（同 Agent 对账的 `ParentCallState`）、落库水位 |
| 冻结计划 | 计划还没冻结时 `freeze_workflow_plan`（checkpoint）：可运行校验、模式与按 (sort_order, agent_id) 排好的成员及当时的名称写进新表 `workflow_turns`（一回合一行），阶段 → tools。续跑不再读 Workflow 定义 |
| 成员 | 每个成员是沿用回合围栏的子运行，完成即记录结果（同上）；成员配置经读脚本 `read_runtime_config` |
| 路由 | 加载全部成员配置 → 脚本外调路由模型 → `record_workflow_route`（checkpoint）落库决策 → 发 routing/done → 执行选中成员 |
| 汇总 | 成员都结束后 `record_workflow_merge`（checkpoint）落库参与汇总的成员（按计划顺序）→ 脚本外调汇总模型 |
| 终态 | 最终回复与完成同一个终态脚本 `complete_workflow_turn`（terminal）；失败、需要人工处理 `end_workflow_turn`（terminal） |

- 续跑：租约过期的 running Workflow 回合由调度器认领续跑（`claim_turns` 不再就地中断它），先发 `run_resumed`。成员按子运行现状：
  已成功的取回报告、不重跑、不补发进度事件；已失败的是「带失败结果的已完成」——顺序编排照旧中止、并行不参与汇总；进行中
  （running、interrupted）的按 Agent 的对账规则——账本里没有 safe 以外的已执行效果就重新执行，有就抛 `WorkflowNeedsAttention`，
  回合转需要人工处理。路由已落库时按决策继续、不再调路由模型；汇总输入已落库时直接汇总。顺序编排交接提示里的上一步成员名
  取冻结计划里的名称。Workflow 不挂起：认领到人工交互已决定的回合（`TurnClaim.interaction`）报错。
- 落库水位：回合的水位取已成功成员结束时的水位与编排步骤落库时的水位里最大的，编排者自己的内容按它丢弃。并行成员交错写
  事件流，回合的水位分不开它们：`run_resumed` 另带 `sub_run_watermarks`，按成员子运行的 sub_run_id（`run-{subagent_runs.id}`）
  给出各自的水位，覆盖这些子运行的回合水位——已结束（succeeded / failed）的取结束时的水位（结果已落库、不重跑，流出的内容保留），
  没结束的（running、interrupted）为 0（续跑重新执行或放弃，整段丢弃）。前端按协议丢弃之后看到的与库里一致：留下内容的
  恰好是 succeeded / failed 的成员子运行。第 9 步把并行成员的半截当作可接受的展示边界，第 10 步前置修正（P3 字段只增不改，
  旧前端只认 `watermark` 时行为与修正前相同）。
- 删除：会话存储端口与转发器的 `runtime_model_options`（`SessionOptionsReader`）、`get_turn`、`get_turn_required`、`started_text`、
  `complete_workflow_turn` / `fail_workflow_turn`（owner 形态）与 `StoredTurn`；`runtime/calls.py` 的 `emit_only`；
  `TeamService.create / succeed / fail_subagent_run`、`SubAgentRunRepository.succeed / fail`；`WorkflowRuntime._mark_failed`、
  `_complete_turn`；编排器的 db 与 session_factory。

### 13.2 落库水位与半截回答

- session_messages、team_member_messages 加 `stream_offset BIGINT NULL`：写消息时记下事件流已折叠到的 offset
  （`RunStreamBus.state.last_offset`）。一次模型调用结束时它的建块事件都已写出（非增量事件不进合并缓冲，`core/delta_coalescer.py:49-51`）。
- 在途内容 = 本运行里 sequence 大于「本运行消息的最大 stream_offset」的主代理块，至多一次在途模型调用；其中的 tool_use 一律补「已取消」结果
  （沿用 `cancel_partial.py:120-135`）。
- 只有取消需要补写在途内容：回收时 model 阶段续跑会重新调用，tools、finalizing 阶段的模型输出已经落库。取消的终态脚本收 partial 草稿作参数：
  同进程取执行体内存，跨进程由动作层先读事件流快照（Redis 读在脚本外）。
  草稿带 offset，脚本在锁内读水位、丢弃不大于水位的草稿；同进程也以库里的水位为准，因为被打断前最后一次写可能已提交。
- `PartialLoader`（`harness/app/session_port.py:54`）随会话存储端口退役；过滤规则作为纯函数留在 `cancel_partial.py`。
- 补写尽力而为：事件流缺失、过期或还原失败时只记日志，照样收尾（I9；同 `src/backend/core/runs/journal.py:1-4` 的取舍）。
- 不选按 tool_use id 与末条消息比对去重：Stop hook 续跑的两次纯文本调用会被 `_split_rounds` 并成一轮（`cancel_partial.py:53-64`），比对规则说不清。
- **不变量（前端契约整理时修正）**：水位 w 以内的事件都已体现在库里，库里内容对应的事件 sequence 都不大于 w。修正前工具结果行
  先落库、提交后才发 tool_result，结果行记的是发事件之前的折叠位置，水位小于 tool_result 的 sequence；续跑不重发它，前端按
  `run_resumed` 折叠时把已落库的结果清掉了（人工交互决定写下、接着执行时补发的结果同理，那时结果行没有水位）。修法按结构：
  内容与事件对应同一件事时，先在本执行的事件出口为事件预留 offset（`RunBus.reserve`），写脚本把它记作这条内容的 stream_offset、
  交回带这个 sequence 的事件，网关提交后照常发出；写库失败时释放（`release`）。预留写出之前，之后分配的事件在总线里按 offset
  排队，事件流始终按 offset 有序（订阅方与 reducer 丢弃不大于已见最大值的事件，乱序会让预留的事件被当成迟到）；执行收尾关闭
  总线时放行。成对的路径：工具结果行与 tool_result（lead、队友共用 `runtime/scripts/calls.py`，事件由结果写的脚本给出，执行者
  不再另发；子代理没有结果行，照旧由执行者发出）、决定写下的结果补发（写脚本 `publish_decided_result` 给结果行记水位）、
  轮次边界认领的发言与 `input_claimed`（§8.2）。
  事务型工具的 tool_result 因此排在它交回的事件（如任务快照）之前。
  其余成对写都是「先发事件、后落库」（assistant 消息、子运行结束、Workflow 编排步骤），或事件不受 `run_resumed` 折叠影响
  （交互请求、错误、任务快照、进度），不需要改。

### 13.3 语义对照

| 情况 | 现在 | 目标 |
| --- | --- | --- |
| lead 回合失败 | 除起始消息外全部回滚 | 已落库部分保留；终态补配对；下一回合重建上下文时在该回合之后加一句未完成标记，只进请求不落库（文案在 `harness/domain/prompts/`，参照 `src/backend/core/llm/runtime/model_steps.py:29`、`:323`） |
| 用户取消 | 从事件流还原全部内容补写，thinking 丢失 | 已落库的原样保留（含带签名的 thinking），只补写水位之后 |
| 进程崩溃 | 回收后本回合输出全部丢失，会话 failed | 按阶段续跑、直接完成或 needs_attention（§6.3） |
| 进程正常关闭 | 回合 interrupted、会话 failed | 交还租约，其他进程续跑 |
| 队友周期失败 | 回滚，消息重回未读 | 历史保留，成员空闲并通知 lead，下次激活接着历史 |
| 子代理被取消 | 运行记录随回滚消失 | interrupted |
| 审批后执行中崩溃 | 回滚，重放同一响应会再次执行已批准工具 | 按 replay 处理，never 不再执行 |

### 13.4 执行中对读者可见

| 读者 | 目标 |
| --- | --- |
| 消息列表接口（`session/api.py:218-233`） | `SessionMessageResponse`（`session/schemas.py:137-146`）加 `in_flight` 与 `stream_offset`；in_flight 按所属运行的租约现算，不落库（同 `src/backend/core/chat/inflight.py:1-12`）；死掉的运行留下的消息读作终稿 |
| 模型重放、上下文压缩 | `load_context_for_turn`（`session/service.py:669-712`）跳过其他执行中运行的消息；当前运行不跳过。写者槽保证正常不会命中，作为纵深防御 |
| 记忆召回 | 只取 origin=user 回合的起始消息（`memory/recall/repository.py:57-90`），同样跳过其他执行中运行 |
| 任务快照 | 只在提交后推送（§5.5） |
| 前端 | in_flight 的运行以订阅快照为准；契约变化见 P3 |

## 14. 数据库兜底

| 项 | 目标值 | 理由 |
| --- | --- | --- |
| lock_timeout | 5 秒 | 合法的锁持有者都是脚本，持锁毫秒级；等 5 秒说明出了错，报错回滚即可打断数据库看不到的等待环 |
| statement_timeout | 30 秒 | 持有者正在执行语句时 idle 超时管不到它，单条语句必须有上界；余量留给列表、统计类查询 |
| idle_in_transaction_session_timeout | 10 秒 | 目标架构里事务只在脚本的两条语句之间短暂空闲（含事件循环调度其他任务的间隙）；抓连接泄漏与漏网的跨 I/O |
| 事务总时长 | 60 秒 | 整个事务的总上界；由网关核对，不用 PostgreSQL 17 的 transaction_timeout（见下） |
| pool_timeout | 10 秒 | 等连接也是等待 |
| pool_size / max_overflow | 10 / `run_max_local_executions`（默认 32） | 见下；常驻条数为推断，按连接池指标校准 |

- **设置方式**：`database/engine.py` 的 `build_engine(settings)` 建生产引擎，`connect_args(settings)` 把三项数据库时限按毫秒放进
  psycopg 的启动参数 `options`（`-c lock_timeout=… -c statement_timeout=… -c idle_in_transaction_session_timeout=…`），对引擎的所有连接生效。
  不用 `ALTER ROLE / ALTER DATABASE … SET`：开发库与测试库在同一台服务器、同一个角色上，角色级与库级设置会改到同一角色的其他库、
  其他工具与共享服务器的状态；时限是应用的契约，跟着应用的连接走。事务模式的连接池（如 Supabase pooler 的事务模式）可能不转发
  启动参数，接入时用 `SHOW` 核对，不转发就改在连接池上配置；不在代码里探测后回落。alembic 用自己的引擎，迁移不受这组值约束。
- **事务总时长由网关核对**：网关在每个工作单元开始时记截止时间，`before_cursor_execute` 事件在脚本的每条语句执行之前核对，过了就抛出、
  整个事务回滚。在语句边界核对即可封顶：执行中的语句由 statement_timeout 打断，语句之间的空闲由 idle 超时断开，事务最长持续
  「总时长 + 一条语句的上限」。服务器是 PostgreSQL 16.15，没有 transaction_timeout；即使升到 17 也不用它：网关是唯一开事务的地方，
  在这里核对与服务器版本无关，脚本声明的放宽也由网关一处执行。初稿的「低于 17 时配 0 表示不设」因此取消：这项总是生效。
- **配置取值必须为正**：PostgreSQL 里 0 表示不限，配置不接受 0（I10）；并须满足等锁 < 单条语句 <= 事务总时长（Settings 启动时校验），
  否则锁等待会先被语句超时打断、被当成语句超时报出而不再重做。
- **个别脚本需要更长时限**：脚本以 `harness.app.uow_port.script_limits(statement_seconds=…, transaction_seconds=…)` 装饰声明，网关在事务开头
  `SELECT set_config('statement_timeout', …, true)`（即 SET LOCAL，事务结束即恢复，连接归还时不留痕迹），并按声明的总时长核对；等锁与
  事务内空闲不放宽。默认不允许：生产代码里用 `script_limits` 的脚本必须登记在 `tests/test_database_limits.py` 的 `_WIDENED_SCRIPTS`，
  静态检查逐个比对。全仓批量 DML（AST 扫描数据层的 update / delete / insert 构造）逐一判断后，放宽的三处：

  | 脚本 | 语句 / 总时长 | 理由 |
  | --- | --- | --- |
  | `memory.jobs.service.cleanup_retention`（Memory Worker 保留清理） | 120 / 300 秒 | 一条 DELETE 最多删 `memory_retention_batch_size`（上限 1 万）条 Item 并级联；按 Space 分页扫到额度用完，语句数随 Space 数增长 |
  | `memory.service.purge_memories`（彻底删除记忆空间） | 120 / 180 秒 | 逐类计数再级联物理删除，冻结上下文按该用户全部轮次删除，耗时随用户数据量增长 |
  | `session.service.delete_sessions`（批量删除会话） | 120 / 180 秒 | 请求里的会话个数不设上限，级联软删各子表的 UPDATE 随所选会话的数据量增长 |

  其余不放宽：单个会话的删除、Agent / MCP / 工作流的绑定软删、OAuth 令牌、账本与租约各列的更新都是单行或按单个父行的小集合；
  Memory Job 认领按 `memory_job_claim_batch_size`、Dream 按 `memory_dream_max_operations` 限量；记忆导出读一个空间（活跃条目上限 200）。
- **撞上时限的处理**见 §5.4：锁冲突重做一次，其余转 `DatabaseTimeoutError`，执行体按失败处理，HTTP 503。
- **连接池按并发执行数推导，不按线程数**：每个本地执行任一时刻通常只有一个主工作单元在途，另有心跳与 offset 预留两个偶发的短写；
  单个工作单元毫秒级，执行绝大部分时间在等模型与工具，不占连接。溢出条数取 `run_max_local_executions`：所有本地执行同时落在工作单元里
  也各有一条连接，不必等别的执行；常驻 `db_pool_size` 条承载请求、调度器与 Memory Worker 的稳态。并行子运行（Workflow 并行成员、
  并发子代理）、心跳与 offset 预留让瞬时需求偶尔更高，在 pool_timeout 内排队吸收。工作单元不会持着连接去等另一条连接（G1 禁止脚本内
  再检出），池满只会排队、不会死锁。溢出条数不单独配置：两个必须一致的旋钮是约定，推导是结构，调大本地执行上限时连接池随之放大。
  服务端 `max_connections ≥ 进程数 × (db_pool_size + run_max_local_executions) + 管理余量`（本地开发库 max_connections=100，
  开发后端 42、测试进程 42 加 NullPool 测试引擎，够用）。
- 唤醒路径的 SKIP LOCKED（死锁文档 8.1）与当时建议的唤醒路径 `SET LOCAL lock_timeout`（死锁文档第 6 节第 3 条）都不再需要：唤醒路径不再锁会话行。
- **测试连接与生产同源**：PG 测试的引擎一律经 `tests/fixtures/pg_engine.py` 建（`connect_args` 与生产相同，`tests/test_database_limits.py`
  静态禁止测试里直接 `create_async_engine`）；共享连接的夹具故意持有长外层事务，在 10 秒 idle 超时下全量通过，不需要为测试单独放宽。
  用例需要短时限时改 Settings 的副本或 monkeypatch 后再建引擎，没有「测试时关掉超时」的分支。迁移漂移检查与 alembic 一样用同步引擎，不受约束。

新配置，按「配置同步规则」同时改 `.env`、`.env.example`、`core/config.py`，放在 Settings「数据库」组（第 11 步）；调度与执行三项已在第 7 步加入：

| 环境变量 | Settings 字段 | 默认 | 用途 |
| --- | --- | --- | --- |
| `AGENTOS_DB_POOL_SIZE` | `db_pool_size` | 10 | 常驻连接；溢出按 `run_max_local_executions` 推导 |
| `AGENTOS_DB_POOL_TIMEOUT_SECONDS` | `db_pool_timeout_seconds` | 10 | 等连接上限 |
| `AGENTOS_DB_LOCK_TIMEOUT_SECONDS` | `db_lock_timeout_seconds` | 5 | 等锁上限 |
| `AGENTOS_DB_STATEMENT_TIMEOUT_SECONDS` | `db_statement_timeout_seconds` | 30 | 单条语句上限 |
| `AGENTOS_DB_IDLE_IN_TRANSACTION_TIMEOUT_SECONDS` | `db_idle_in_transaction_timeout_seconds` | 10 | 事务内空闲上限 |
| `AGENTOS_DB_TRANSACTION_TIMEOUT_SECONDS` | `db_transaction_timeout_seconds` | 60 | 事务总时长上限，网关核对，与 PostgreSQL 版本无关 |
| `AGENTOS_RUN_SCHEDULER_POLL_SECONDS` | `run_scheduler_poll_seconds` | 1 | 调度器轮询间隔 |
| `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS` | `run_max_local_executions` | 32 | 本进程同时执行的运行上限；也是连接池溢出条数 |
| `AGENTOS_RUN_MAX_ATTEMPTS` | `run_max_attempts` | 3 | 单个运行的执行尝试上限（§6.3） |

删除 `AGENTOS_RUN_REAPER_INTERVAL_SECONDS`（`core/config.py:141`），三处同步删除（第 7 步已删）。

**第 11 步已实现**，与初稿的出入：

| 初稿 | 实现 | 理由 |
| --- | --- | --- |
| 整个事务用 PostgreSQL 17 的 transaction_timeout，低于 17 时配 0 表示不设 | 网关在语句边界核对，总是生效；配置不接受 0 | 服务器是 16.15；总时长上界不该随版本有无，网关是唯一开事务的地方 |
| `AGENTOS_DB_MAX_OVERFLOW`（默认 20） | 不设这项，溢出取 `run_max_local_executions` | 两个必须一致的旋钮是约定；初稿的 10 + 20 也少于 32 个执行同时落在工作单元里的需求 |
| 事务模式连接池不转发启动参数时改 `ALTER ROLE … SET` | 只走建连参数，接入此类连接池时在连接池上配置 | 角色级设置会改到同一角色的其他库与工具 |
| 个别脚本「以属性声明」只放宽语句时间 | `script_limits` 同时声明语句与总时长，放宽的脚本逐个登记并静态比对 | 批量脚本的总时长同样会超过 60 秒；放宽是逐个审过的例外 |
| 未写超时之后怎么处理 | 锁冲突重做一次，其余转 `DatabaseTimeoutError`（不继承 AgentException），HTTP 503 | 见 §5.4 |

## 15. 对照 HugAgentOS

证据路径相对 HugAgentOS 仓库根目录（c0e4bc5f），行号已逐条对源码核对。

### 15.1 跟随的

| 问题 | HugAgentOS 做法与证据 | 本设计 |
| --- | --- | --- |
| 事务体是同步函数 | async 代码不碰 Session，「网络等待只发生在两次调用之间」（`src/backend/core/db/threads.py:1-13`、`:49-56`） | §3；执行机制不同（§15.2） |
| 写事务形状 | 开会话 → 锁 run 行验租约 → `commit_effect(db)` → 提交（`src/backend/core/runs/journal.py:254-281`） | `uow.write(fence, script)`（§5.2） |
| 租约三项校验 | FOR UPDATE 后比 owner、未过期、状态活跃（`src/backend/core/runs/journal.py:175-197`） | §5.2 第 3 步；检查点降为 NO KEY UPDATE |
| 先提交再投影 | 终态提交后才起后继、投影终态事件（`src/backend/core/chat/runtime/completion.py:193-200`）；工具结果先落库再 emit（`src/backend/core/chat/runtime/chunks.py:84-96`） | Outcome.events 提交后发（§5.5） |
| 单写者约束 | `(chat_id, writer_slot)` 唯一约束（`src/backend/core/db/models/chat_runs.py:86`），终态事务里释放写者槽（`src/backend/core/runs/journal_lifecycle.py:35-46`） | 部分唯一索引（§6.1）；状态离开活跃集合即释放 |
| 工具意图与幂等键 | hash(run_id, 工具名, tool_call_id)（`src/backend/core/runs/tool_effects/arguments.py:44-46`），唯一约束（`src/backend/core/db/models/logs.py:90-92`） | §7.1 |
| 重放策略 | replay_safe / reconcile / never_replay，未声明按 never（`src/backend/core/runs/tool_effects/registry.py:1-36`） | §7.2，放进 ToolPolicy |
| 按阶段回收 | 准备阶段重跑、已存快照直接完成、副作用不确定转 needs_attention（`src/backend/core/runs/journal_recovery.py:84-198`） | §6.3，续跑范围更大（§15.2） |
| 执行中不落库 | 「是否仍在执行」按 run 存活现算（`src/backend/core/chat/inflight.py:1-12`） | §13.4 |
| 每批注入上限 | 20 条、2 万字，首条总取（`src/backend/core/chat/steer_queue.py:341-356`） | §8.2 |
| 确定性后继 | uuid5 派生 ID（`src/backend/core/chat/runtime/handoff.py:80-89`），在完成事务里交接（`src/backend/core/chat/runtime/completion.py:145-154`） | §8.3 |
| 唤醒只是提示 | 随生命周期的消费者 + Event，不建孤儿任务（`src/backend/core/memory/outbox/worker.py:129-134`） | §9 |
| 全局等锁上限 | 所有连接 `lock_timeout`，注释写明防「互相干等的死结」（`src/backend/core/db/engine.py:95-105`） | §14，另加 statement / idle 超时与网关核对的事务总时长 |
| 父行用 NO KEY UPDATE | 普通 FOR UPDATE 撞外键 KEY SHARE 致全进程停摆（`src/backend/core/chat/compaction_snapshots.py:25-34`） | 与死锁文档 8.3 同结论；目标架构不再锁会话行 |

### 15.2 有意不同的

| 问题 | HugAgentOS | 本设计与理由 |
| --- | --- | --- |
| 事务体怎么执行 | 线程池（`src/backend/core/db/threads.py:29-56`） | run_sync（greenlet）：一套并发模型，不存在「同步代码忘了丢进线程冻住进程」（§4.2） |
| 人工审批 | 前置 hook 里原地 await，回合绑在进程上（`src/backend/core/llm/tool_permissions/service.py:258`） | 挂起落库，任意进程恢复（§11.4） |
| 模型调用中、工具结果后崩溃 | 一律 needs_attention，续写游标没持久化（`src/backend/core/runs/journal_recovery.py:148-182`） | 续跑：按消息落库，历史就是续写游标（§6.3） |
| 操作日志表 | chat_run_operations（`src/backend/core/db/models/chat_runs.py:150-167`） | 不加：阶段在运行行上，数据在只追加表里（§6.4） |
| 工具的业务写入 | 所有工具自开短会话，业务写与结果不原子，靠对账 | 事务型工具业务写入与结果同一次提交，天然 safe（§7.2） |
| 重放策略放哪 | 按工具名的独立注册表 | ToolPolicy，与工具定义同处（§7.2） |
| steer 认领 | accepted → claimed（租约）→ applied 两步（`src/backend/core/chat/steer_queue.py:277-339`） | 认领即入史一步完成（§8.2） |
| 超时 | 只有 lock_timeout，没有 statement / idle 超时 | 四项全开（§14） |
| 读一致性 | 读路径普通读 | 读脚本 REPEATABLE READ 只读，一个脚本一个快照（§5.3） |

### 15.3 调研报告核对出入

- run-transactions.md §0 第 3 条「没有 advisory lock」只对执行互斥成立：记忆副作用按 scope 持 `pg_advisory_xact_lock` 跨外部 I/O
  （`src/backend/core/memory/effect_lane.py:69-73`），collab-locks.md §2.4 已列出。它是全仓唯一有意跨 I/O 持事务的写法，对应我们的 M1，本设计不照搬。
- HugAgentOS 的锁超时注释在 `src/backend/core/db/engine.py:98-100`（中文），池大小来自线程预算 `:95-96`；其余引用行号核对无误。

## 16. 端口、约定与文档的变化

### 16.1 端口与组装根

| 项 | 现在 | 目标 |
| --- | --- | --- |
| UnitOfWork、DetachedUnitOfWork、RequestUnitOfWork、Outcome、RunFence、RunLease、SchedulerHints；WakeHint | — | 新增，端口在 `harness/app/uow_port.py`，WakeHint 是 `core/wake.py` 的纯值；实现 `database/uow.py`（SqlUnitOfWork、DetachedSqlUnitOfWork、RequestSqlUnitOfWork），只在组装根实例化。RequestUnitOfWork 第 10 步加入（§5.1） |
| SessionStore 及窄端口（`harness/app/session_port.py`） | 运行时经它读写会话，绑定 AsyncSession | 已退役（第 10 步，模块与转发器 DatabaseSessionStore 删除）：运行时经网关执行 `runtime/scripts/` 的脚本，脚本直接用各域 Service；测试替身挪到网关层（内存工作单元按脚本名解释到内存现场）。第 8 步：人工交互路径改走事务脚本，`lock_required`、`ensure_interaction_resumable`、`claim_turn_lease`、`lock_owned_turn`、`cancel_interaction_turn`、`release_turn_for_detached_end` 从端口删除；前置提交加了 `message_mode`（发言提交前的读）与 `input_turn`（发言接口按输入跟随）。第 9 步：Workflow 执行体与子代理运行器改走工作单元网关，`runtime_model_options`（`SessionOptionsReader`）、`get_turn`、`get_turn_required`、`started_text`、`complete_workflow_turn`、`fail_workflow_turn` 与 `StoredTurn` 从端口删除 |
| LeadInbox、TeamMailbox（`harness/app/ports.py`） | 收件随调用方事务；团队写入自开短事务 + 后台唤醒 | 退役：收件是轮次边界脚本，团队写工具是事务型工具。第 5 步已删 TeamMailbox（`Harness.team_mailbox`）；第 7 步已删 LeadInbox 与过渡的 LeadWaker（`Harness.lead_inbox`、`Harness.lead_waker`） |
| MemoryProvider | 见 §12 | recall / inherited 自管；on_turn_completed 同步、在终态脚本里 |
| ModelResolver | 按会话构造（`harness/bootstrap.py:194`） | 不绑会话：resolve 内部用读脚本取工作区模型配置，再建客户端。第 9 步：组装根加 `model_resolver()`（每次独立短会话查完即关），子代理运行器用它；请求路径与 lead 准备阶段仍按会话构造。第 10 步统一成唯一形态：`DatabaseModelResolver(read)` 收读脚本入口，经读脚本 `model_service.service.select_model_endpoint` 取端点值对象（`ProviderEndpoint`，构造器 `build_resolved_model` 随之改收它），读完事务即结束、建客户端在事务之外；Harness.models 是 `Callable[[ScriptReader], ModelResolver]`，`Harness.model_resolver()` 用不属于任何执行的网关的 read 构造，回合配置、准入校验、子代理、记忆选择器与 Memory Job 共用。删除 `_ShortSessionModels` 与 `ModelLookup`（记忆选择器改收 ModelResolver） |
| SubAgentLauncher.run | 无围栏 | 加 `fence: RunFence`；第 9 步实现时另加 `bus: RunBus`（子运行的写失租时经它停止父执行）与 `parent: ToolCallKey`（父调用，运行记录指回它），去掉 `parent_turn_id`（即 `fence.run_id`） |
| CompactSnapshotWriter | 绑会话的写入器 | 运行时交给 ContextCompaction 的条件写回回调（§12） |
| Harness 字段（`harness/bootstrap.py:190-204`） | sessions、memory、models、permissions、lead_inbox 是 `Callable[[AsyncSession], …]`；`rebuild(db)` 闭包 | 不再收 AsyncSession；加 `unit_of_work(bus)`、`scheduler`；删 `rebuild`。第 10 步实际形状：字段 `session_factory`（只交给网关）、`scheduler`、`memory: (UnitOfWork, DetachedUnitOfWork, ModelResolver) → MemoryProvider`、`models: ScriptReader → ModelResolver`；方法 `unit_of_work(bus)`、`detached_uow()`、`request_uow()`、`model_resolver()`、`turn_leases()`、`activation_leases()`；运行时工厂 `agent_runtime(requests, …)` / `workflow_runtime(requests, …)` / `agent_service(requests, …)` 收请求网关；`sessions` 与 `rebuild` 已删 |
| ToolContext（`harness/domain/tool.py:149-174`） | db 必填；team | 删 db、team；加 read、fence。第 5 步：team 已删，read 已加（ScriptReader），db 改可空（队友没有长事务，只剩 lead 专用的 Agent、WritePlan 经 `require_db()` 用，第 6 步删）。第 6 步：db 与 `require_db()` 已删；fence 不进 ToolContext，账本写的围栏由 RunCalls 持有。第 9 步：fence 进 ToolContext（Agent 工具交给子运行），另加 call（这次调用的账本键），bus 改为 RunBus，三者都由工具网关从绑定注入 |

导入禁令照旧成立：runtime 不导入 repository 与 memory 包（`runtime/scripts` 只调 Service，记忆经端口），网关不导入 feature 包（围栏函数在组装根注册）。

### 16.2 CLAUDE.md 改写的约定（用户已确认，§18 第 12 步落地到 CLAUDE.md 与 AGENTS.md）

按第 1～11 步的实际结果整理，逐条「原文 → 新文」。未列出的条目不变。落地前逐条对照代码核实，下表已是按代码修正后的新文；落地时的行宽、断句按 CLAUDE.md 原有风格调整，不改含义。按代码修正的有：架构与职责第 1 条（三层单列成子列表，动作层的 harness/adapters 除去事务型工具）、第 4 条（请求网关经 get_agent_service 拿到，另含建会话）、第 5 条（保留编号，改为陈述「提交只在网关」，文档里对后续条号的引用不受影响）；Agent 核心约定第 3 条（mcp_port.py 另有 OAuthStateStore）、第 7 条（运行时也执行各域 service.py 末尾的脚本，如 Workflow 读 `agent.service.read_runtime_config`）、第 9 条（R3 另禁进程执行 core.executor；R8 里不属于任何执行的网关的写脚本不得返回 Outcome）、第 13 条（memory/recall/actions.py 已不直接使用适配器）；命名与类型第 2 条（同 R8）；初稿的「Agent 核心约定第 6 条」与数据与工具第 6 条是同一段文字（压缩快照在数据与工具第 6 条），删去重复行，共 27 条；另按代码补「多 Provider LLM 配置」第 5 条（第 10 步起构造器收端点值对象 ProviderEndpoint，不再收 ModelProviderRecord）。配置与本地环境的两条新增排在第 12、13 条，不改已有编号。

**开头技术栈**

- 原文：主要技术栈为 FastAPI、Pydantic v2、SQLAlchemy 2 Async、PostgreSQL、Alembic……
- 新文：主要技术栈为 FastAPI、Pydantic v2、SQLAlchemy 2（数据层同步 Session，经 AsyncSession.run_sync 由工作单元网关执行）、PostgreSQL、Alembic……

**架构与职责**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 1 | 保持 API -> Service -> Repository -> ORM Model 的分层依赖关系……业务域按 feature 包组织，每个域一个顶层包，内含 models.py、schemas.py、repository.py、service.py、api.py……runtime/ 是 Agent 运行时的编排层（循环策略、子代理、Workflow、后台执行与租约），只认端口。 | 保持 API / actions -> Service -> Repository -> ORM Model 的分层依赖关系，Schema 与 ORM 分离。业务域按 feature 包组织，内含 models.py、schemas.py、repository.py、service.py、api.py，有非数据库 I/O 时另有 actions.py。两种组织之上按事务分三层（docs/short-transaction-design.md §3.1，单列成子列表）：**数据层**是同步的事务脚本（各域除 api.py、actions.py 外的模块、runtime/scripts/、事务型工具模块），只做 SQL 与业务规则；**动作层**是 async 的（api.py、actions.py、runtime/ 除 scripts、harness/app、harness/adapters 除事务型工具、hooks/），调模型、MCP、Hook、文件、进程、Redis，数据库只经网关；**网关** database/uow.py 是唯一持有 AsyncSession 并提交的地方。runtime/ 是 Agent 运行时的编排层（循环策略、子代理、Workflow、后台执行与租约），不持有数据库会话，只认端口与网关。（harness 分层、组装根与导入检查的文字不变） |
| 2 | API 层保持轻薄……业务校验与跨模块编排放在 Service，SQL 查询和持久化放在 Repository。 | API 层保持轻薄：负责路由、Depends 注入、认证/权限入口、Schema 转换和响应包装。一个接口操作 = 一个写脚本，或「读脚本 → 事务外 I/O → 条件写脚本」；不含外部 I/O 的业务校验与跨模块编排写成脚本（Service 方法 + 本域 service.py 末尾的模块级脚本函数），夹着外部 I/O 的编排放 actions.py，经网关依次执行脚本；SQL 查询和持久化放在 Repository。 |
| 3 | Repository 持有 AsyncSession，写操作通常使用 add/flush/refresh，不得自行 commit。 | Repository 与 Service 持有同步 `sqlalchemy.orm.Session`，写操作使用 add/flush/refresh，不得 commit / rollback / close（R4）；SAVEPOINT 用 `with db.begin_nested()`。 |
| 4 | 普通 HTTP 请求由 get_db 统一管理事务：成功 commit，异常 rollback。 | HTTP 请求不持有数据库会话：`api/deps.py` 的 `get_uow` 给出不属于任何执行的网关（DetachedUnitOfWork）；要唤醒运行的写（建会话、发言准入、人工交互的决定与取消、轮次取消）经 `get_agent_service` 拿到的 AgentService，走 `get_request_uow` 的请求网关（RequestUnitOfWork）。每个工作单元一个短事务，由网关提交或回滚。 |
| 5 | 只有流式 Agent 或后台运行时为了增量持久化才能分步 commit，并应注释生命周期原因。 | 原文的例外删除，保留编号改为陈述：提交只发生在 database/uow.py：后台执行的每个时点（轮次边界、assistant 消息、工具意图与结果、终态）各是一个带运行围栏的写脚本（§6.2），没有「分步 commit」的例外。 |
| 6 | 所有数据库、LLM、事件流和工具 I/O 使用 async/await；异步流标注 AsyncIterator。 | 数据库访问是同步脚本、由动作层 `await uow.read / write` 执行；LLM、事件流、工具与其他外部 I/O 用 async/await，异步流标注 AsyncIterator。数据层不得出现 async def / await（R7），也不得做任何非数据库 I/O（R1～R4）。 |
| 7 | ……database/engine.py 已副作用导入 registry，保证「能拿到 session 就一定已注册全部映射」。 | ……database/engine.py 已副作用导入 registry，保证「能拿到会话（只有网关拿得到）就一定已注册全部映射」。表结构只由 Alembic 迁移建立，启动不建表。 |
| 12 | 跨域调用产生的状态变更，其事件推送责任属数据所属域的 Service，调用方按需透传 bus，不自行 emit 别域的事件。 | 跨域调用产生的状态变更，其事件值由数据所属域的 Service 构造、经返回值交回，脚本汇总进 `Outcome.events`，网关在提交之后按序发出；数据层没有 bus（R3 禁止导入 core.event_bus），调用方不自行构造别域的事件。 |
| 14 | 确实需要跨域读模型对象时优先返回本域 Schema；返回别域 ORM 实体仅限内部编排，不要直接透出到 API 响应。 | 保留原文，补：同一事务内 Service 之间传 ORM 是允许的内部编排；交给网关的脚本返回值（读脚本的值、写脚本的 `Outcome.value` 与事件）不得含 ORM 实体，交回值对象或响应 Schema（R8，静态检查加网关提交前的运行时检查）。 |

**Agent 核心（harness）约定**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 2 | runtime/ 与 harness/app 的端口类依赖（reviewer、memory、sessions、models、tools 等）由组装根注入……测试经 tests/fixtures/harness_factory.py 走组装根的同一套工厂。 | runtime/ 与 harness/app 的端口类依赖（reviewer、memory、models、tools、工作单元网关、租约存储等）由组装根注入，构造参数必填，不得写「参数为 None 就现建默认实现」的回落；端口工厂不收 AsyncSession，数据库只经 UnitOfWork 系端口。运行时工厂（agent_runtime / workflow_runtime / agent_service）收请求网关。可选的 llm 只是测试替身的覆盖项（其余原文不变）。测试经 harness_factory 走组装根的同一套工厂，运行时工厂的第一个参数是请求网关（替身或真实网关）。 |
| 3 | 已有端口：ModelClient、ModelResolver、ToolProvider、ScopedToolProvider、ToolCallReviewer、SubAgentLauncher、TeamMailbox、LeadInbox 在 harness/app/ports.py；MemoryProvider 在 harness/app/memory_port.py；SessionStore 及 TurnContextStore、TurnStateStore、TurnLeaseStore 等窄端口在 harness/app/session_port.py；McpServerConnector…… | 已有端口：ModelClient、ModelResolver（不绑定会话，经读脚本取工作区模型配置）、ToolProvider、ScopedToolProvider、ToolCallReviewer、SubAgentLauncher 在 harness/app/ports.py；MemoryProvider 在 harness/app/memory_port.py（`recall(turn, fence)`、`inherited(turn)` 自管工作单元，`on_turn_completed(db, turn)` 同步、在回合终态脚本的事务里执行，`after_commit(ticket)`）；UnitOfWork、DetachedUnitOfWork、RequestUnitOfWork 与值类型 Outcome、RunFence、RunLease、SchedulerHints 在 harness/app/uow_port.py；McpServerConnector、McpServerRegistry（及窄接口 McpServerSource）、McpOAuthStore、OAuthStateStore 在 harness/app/mcp_port.py。SessionStore 族、TeamMailbox、LeadInbox 已退役。端口只为多实现的外部能力和需要替身的 I/O 设立，其余 feature 域照旧 Service 调 Service。 |
| 4 | ……接外部记忆时实现 MemoryProvider，在 harness/bootstrap.py 里替换 Harness 的 memory 字段…… | ……接外部记忆时实现 MemoryProvider，在 harness/bootstrap.py 里替换 Harness 的 memory 字段（工厂收本执行的网关、不属于任何执行的网关与模型解析器）；`on_turn_completed` 是同步的事务内登记，要可靠投递就在这里写 outbox 行、`after_commit` 再投递…… |
| 7 | 运行时对会话的读写只经 SessionStore 端口；runtime/ 里只有 runtime/execution.py 可以构造 SessionService（lease_store(db)）。别域数据经该域 Service 的公开方法读写。 | 运行时不持有数据库会话：请求路径经请求网关、后台执行经属于本执行的网关（写带运行围栏）、执行包装层的租约与调度器认领经不属于任何执行的网关，读写都是事务脚本（runtime/scripts/ 与各域 service.py 末尾的脚本）；runtime/ 的动作层任何位置都不构造 SessionService（runtime/scripts 属数据层，按 Service 调 Service 组合各域）。别域数据经该域 Service 的公开方法读写。 |
| 8 | HTTP 路由经 api/deps.py 的 get_agent_service 拿 AgentService，不得自己构造运行时；Agent 工具经 ToolContext.subagents（SubAgentLauncher）启动子代理，不得导入 runtime。 | HTTP 路由经 api/deps.py 的 get_agent_service（只依赖 get_request_uow 与鉴权）拿 AgentService，不得自己构造运行时；Agent 工具经 ToolContext.subagents（SubAgentLauncher）启动子代理，同时交出 ctx.bus、ctx.fence（根运行的检查点围栏）与 ctx.call（父调用的账本键），子运行的每次写沿用根运行的围栏；不得导入 runtime。 |
| 9 | 分层与导入禁令由 tests/test_import_isolation.py 静态检查……最常踩的几条…… | 原文保留，补：数据层还受 R1～R8 约束，没有白名单——R1 第三方只许 sqlalchemy（不含 ext.asyncio、util）与 pydantic，R2 不得导入事件循环、线程、进程、网络、文件、动态导入的标准库，R3 不得导入引擎、网关、runtime、适配层、Hook、事件总线、进程执行与任何 actions 模块，R4 不得做文件 I/O、阻塞等待、另开会话、取连接或提交，R5 不得吞取消，R7 没有 async；R6（全仓）只有 database/uow.py 可以导入 sqlalchemy.ext.asyncio 与 database.engine（database/engine.py 与组装根交引擎给网关除外），R8（全仓）交给网关的脚本返回注解不含 ORM 实体，执行网关与请求网关的写脚本返回 Outcome，不属于任何执行的网关的写脚本不返回 Outcome；网关以外不得出现 `.run_sync(`。 |
| 13 | 已登记的已知依赖：memory/jobs/*、memory/recall/service.py、model_service/service.py 直接使用模型适配器（create_model_client、resolve_scenario_model、DatabaseModelResolver、build_resolved_model）。memory job 由随 lifespan 启动的 Memory Worker 运行，改成注入要动 Worker 的装配与生命周期…… | 已登记的已知依赖：memory/jobs/actions.py（create_model_client、resolve_scenario_model）与 model_service/actions.py（build_resolved_model）直接使用模型适配器；数据层不导入适配器，.env 场景模型名由动作层传入。Memory Job 与记忆选择器的端点解析用组装根注入的 ModelResolver（start_memory_worker 收网关与解析器），不再直接构造 DatabaseModelResolver。不要以此为先例在别处直接引用适配器。 |
| 14 | 持有数据库事务的执行流（主 Agent 回合、队友工作周期、工具调用）不得 await 另一个事务或它的锁：跨事务的副作用提交后执行或交给后台任务，唤醒类路径取锁用 SKIP LOCKED；只改普通列时对父表行用 FOR NO KEY UPDATE…… | 事务体是同步脚本、经网关执行，脚本里写不出 await（结构保证，不靠约定）：一个工作单元只执行一个脚本，需要原子组合就写组合脚本，夹着外部 I/O 就拆成「读脚本 → 事务外调用 → 条件写脚本」；事件与唤醒提示只随 Outcome 在提交后发出，唤醒只是提示（调度器认领），不需要「唤醒类路径 SKIP LOCKED」。加锁顺序轮次行（或激活行）在会话行之前；只改普通列时对父表行用 FOR NO KEY UPDATE（`with_for_update(key_share=True)`），不要用 FOR UPDATE 挡住外键检查。 |

**命名与类型**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 2 | 沿用语义后缀：*Record、*Repository、*Service、*Request、*Response、*Tool、*Input。 | 原文保留，补：脚本是模块级函数、首参是同步 Session：执行网关与请求网关的写脚本返回 `Outcome[T]`，不属于任何执行的网关的写脚本与读脚本直接返回值。 |
| 3 | 公共方法、数据字段和返回值补齐类型注解…… | 原文保留，补：数据层注解同步 `sqlalchemy.orm.Session`，不出现 AsyncSession。 |
| 6 | 内部协议和值对象优先使用类型化 dataclass…… | 原文保留，补：脚本交给网关的返回值是 frozen 值对象或响应 Schema（R8）。 |

**数据与工具**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 4 | 内置工具继承 PydanticTool……声明自身的 policy（ToolPolicy），通过 ToolContext 获取上下文，实现 async run…… | 内置工具分两类（§7.3）：I/O 型继承 PydanticTool、实现 async run，在事务之外执行，读库经 `ctx.read`（读脚本），没有 ctx.db；事务型继承 TransactionalTool、实现同步 `apply(db, args, ctx) -> Outcome[ToolOutput]`，业务写入与账本、结果行同一次提交，所在模块属数据层（R1～R8），重放策略恒为 safe。policy 声明 replay（safe / reconcile / never，默认 never；reconcile 须实现 Reconcilable）。导出与 BuiltinToolProvider 登记不变。 |
| 6 | ……上下文压缩编排在 harness/app/compaction.py，压缩快照经会话端口 CompactSnapshotWriter 写入。 | ……上下文压缩编排在 harness/app/compaction.py，压缩快照由执行体按基线条件写回（写脚本 `save_turn_snapshot`）。 |

**配置与本地环境**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 新增（第 12 条） | — | 表结构只由 Alembic 迁移建立（`uv run alembic upgrade head`），新增或修改 ORM 必须带迁移；启动不建表，没有建表开关（`AGENTOS_CREATE_TABLES` 在 §18 第 10 步删除）。 |
| 新增（第 13 条） | — | 数据库时限与连接池由 `AGENTOS_DB_*`（`core/config.py` 的 Settings「数据库」组）配置，`database/engine.py` 经建连参数对每条连接生效，事务总时长由工作单元网关核对；取值必须为正（0 在 PostgreSQL 里表示不限）。不得用 `ALTER ROLE / ALTER DATABASE … SET` 或在应用代码里另行设置超时；连接池溢出条数按 `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS` 推导。需要更长时限的脚本用 `script_limits` 在脚本上声明，并登记到 `tests/test_database_limits.py`，不全局放宽。 |
| 4 | 开始开发或测试前先读取项目已有配置，直接使用 `.env` 中配置的数据库连接和 Redis 连接，不要自行修改为其他地址。 | 原文保留，补：测试只连 `AGENTOS_TEST_DATABASE_URL` 指向的专用库（`tests/conftest.py` 在任何模块建引擎之前切换，未配置或与开发库相同即拒绝启动）；PG 测试的引擎经 `tests/fixtures/pg_engine.py` 建，连接参数与生产同源，不在测试里关掉时限，需要短时限时改 Settings 的值再建引擎。 |

**API、错误与日志**

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 2 | 业务错误统一使用 raise AgentException.message("中文消息", details)，不要新增裸 HTTPException 或临时错误响应结构。 | 原文保留，补：数据库时限与锁冲突由工作单元网关统一转成 `core.errors.DatabaseTimeoutError`（基础设施故障，不继承 AgentException，HTTP 503，外壳相同）；调用方不自行捕获驱动的超时异常，也不在 `except AgentException` 里把它当业务结论。 |

**多 Provider LLM 配置**（按代码补）

| 条 | 原文 | 新文 |
| --- | --- | --- |
| 5 | ……工作区模型配置优先（builder.py 按 ModelProviderRecord 构造端点）…… | ……工作区模型配置优先（读脚本 `select_model_endpoint` 取端点值对象 ProviderEndpoint，读完事务即结束，builder.py 在事务之外据此构造客户端）…… |

共 27 条（开头技术栈 1、架构与职责 9、Agent 核心（harness）约定 8、命名与类型 3、数据与工具 2、配置与本地环境 3、API、错误与日志 1），另按代码补 1 条。

### 16.3 其他要同步的文档与注释

`docs/agent-architecture.md` 第 1 节（Harness 字段、rebuild）、第 3 节端口表、第 5 节外部记忆；`docs/team-mailbox-design.md` 4.2～4.4、6、8 节；
`docs/team-wake-lead-deadlock.md` 8.2（「lead 回合事务贯穿整个回合」的前提消失）；`docs/mcp-design.md` 的 OAuth 刷新（第 4 步已同步）；
`database/engine.py:60-69`、`harness/app/session_port.py:10-12`、`harness/app/memory_port.py:6-8`、`runtime/team.py:93-101` 的事务说明。

## 17. 黄金测试影响

按 CLAUDE.md「Agent 核心约定」第 12 条：每次改动先在提交说明写清为什么变，再用改动后代码跑同一驱动的实际产出整体替换
`tests/fixtures/` 下对应的 EXPECTED 并重算 EXPECTED_SHA256，不手改字面量。

| 黄金 | 变不变 | 在哪一步（§18） | 原因 |
| --- | --- | --- | --- |
| `tests/test_react_loop_golden.py` | 变 | 2（只换替身）、5、6、7、8、9、10、12 | 固化了 commit / flush / rollback 的先后与工具记录状态流转（文件头 `:8-12`）。第 6 步写账本列时，两个恢复情况预置的 awaiting 记录替身（`_main_world`）要补账本字段（审批后执行要读写 attempt）。目标架构的落库序列是「工作单元：脚本名、围栏、提交、提交后事件」，另有阶段推进、账本新列、收件认领、队友历史行、task_snapshot 移到提交之后。发给模型的请求与返回值不变。第 8 步：恢复情况改由「决定脚本 + 调度器认领 + 执行体接着执行本批」驱动（journal、事件与日志变），终态脚本多一次收尾暂停点；请求不变。第 9 步前置修正：提问被取消补回会话快照与 turn_end（只这一个情况）；第 9 步：走到终态的主 Agent 情况多一条打断子运行，一次性子代理情况的 journal 换成「先排闸门 → 带根围栏建记录 → 账本带围栏 → 带根围栏结束」；请求、事件、工具记录、返回值不变。第 10 步：运行时不再持有会话，主 Agent 16 种情况的 journal 里准备阶段的 `db.rollback` 换成读脚本 `uow.read read_turn_config`（去掉这两条之后逐条相同），其余观测逐字不变。第 12 步：会话表只存生命周期、运行态由最近一轮派生，替身的 `update_status` 换成只刷新最后活跃时间的 `touch`，派生读一次最近一轮（`latest_turn_state`），会话替身的 status 改为同一个派生函数算出的只读属性；只有 journal 变（17 种情况），请求、事件（含 session_ready 的 status）、日志、工具记录、最终状态与返回值逐字不变 |
| `tests/test_role_context_golden.py` | 变，只在事务动作与队友历史写回 | 2（只换替身）、5、6、7、9 | 记录 `db.commit` 与写回的成员 history；系统指令、消息、工具不变。第 9 步：子代理 run 情况的 journal 换成带根围栏的建记录与结束 |
| `tests/test_memory_port_golden.py` | 变 | 2（只换替身）、5、6、7、8、9、10、12 | 固化了提交、SAVEPOINT 与读写先后；召回改自管三段、on_turn_completed 改同步。第 5 步：队友情况的事务记录变化（周期末整段写回 history 与 db.commit 换成逐个工作单元的记账），记忆的观测（召回与继承的查询参数、系统指令与消息）不变。第 9 步：同 react_loop；删 subagent/run_missing_parent_turn（子运行必有根运行，这种输入已无法表达）。第 10 步：同 react_loop（主 Agent 16 种情况，只有 journal 的这一处）。第 12 步：会话表只存生命周期、运行态由最近一轮派生，替身的 `update_status` 换成只刷新最后活跃时间的 `touch`，派生读一次最近一轮（`latest_turn_state`），会话替身的 status 改为同一个派生函数算出的只读属性；只有 journal 变（16 种情况），请求、事件（含 session_ready 的 status）、日志、工具记录、最终状态与返回值逐字不变 |
| `tests/test_tool_spec_golden.py` | 变 | 3、9 | ToolPolicy 新增 replay：`EXPECTED_POLICY_FIELDS` 与每个内置工具的策略字典变化（观测 `_policy_dict` 要加该字段，`:86-94`）；工具描述与参数不变。第 9 步：Agent 的 replay never → reconcile |
| `tests/test_mcp_tool_golden.py` | 变 | 3 | MCP 工具恒为 never 是新的对外行为，审批推导矩阵的观测补 replay 字段（`:137-149`） |
| `tests/test_agent_service_golden.py` | 变 | 7 | 运行时是替身，HTTP 契约本身不动；P1 定为注入，「运行中再发言」从 409 变为注入，相应情况按新产出生成。第 7 步已重新生成：send/agent_runtime_conflict 换成 send/running_session_injected，其余 50 种情况逐字不变。第 10 步只换替身：`get_uow` 换成把脚本交给同一数据库会话替身的网关，SSE 跟随替身多收一个读入口并忽略，51 种情况 EXPECTED 逐字不变；10B 删 `get_db`，原依赖位置换成 `get_request_uow`（替身给出同一个数据库会话替身、按原口径记 commit / rollback），仍逐字不变。第 12 步前（用户确认的契约修正）：同一次请求同时指定 Agent 与 Workflow 由 500 改为 400，与同时指定 Team 一致，按第 12 条重新生成：只有 send/agent_and_workflow_together 与 …_on_existing_session 的 status 变化，其余 47 种情况逐字不变 |
| `tests/test_model_request_golden.py` | 预期不变，第 6 步复核 | 6、10（只改驱动） | 请求形状不变；若有情况的历史里含失败回合，未完成标记（§13.3）会进请求，届时重新生成。第 6 步已复核：没有情况的历史含失败回合，EXPECTED 未变（只改驱动）。第 10 步只改驱动：模型解析器收读入口、Memory Job 读取段经网关替身、运行时收请求网关，270 种情况逐字不变 |
| `tests/test_tool_review_golden.py` | 审核结论不变；观测会变 | 6 | 审核链不动，只是在读脚本取数后于脚本外调用。但它观测「实际执行时传给网关的参数」，账本键要由调用方把 tool_use id 交给网关（`ToolGateway.run` / `start_call`），executions 与 start_calls 随之多一个参数；替身网关的 start_call 签名也要加参数。随第 6 步的工具执行改造一起重新生成。第 8 步前置提交：挂起的续跑状态不再带 UserPromptSubmit 附加上下文，重新生成 |

**替身替换**：三份黄金的数据库替身（`test_react_loop_golden.py:606`、`test_role_context_golden.py:611`、`test_memory_port_golden.py:418-419`）
与仓储替身是 async 的，文件头写明「替身不许改」（如 `tests/test_memory_port_golden.py:10-11`）。数据层改同步后，async 仓储替身
无法再被同步 Service 调用，所以替身必须换。第 2 步执行流还没有走网关，换成的是：同步的按序记账仓储替身（按类替换的 Service
替身同样改同步，如 `TeamService.claim_task` 按新接口交回 TaskClaim）+ 数据库替身的 `run_sync`（把同步会话替身交给数据层，
自身不记账，commit / flush / rollback 的记账口径不变）；记账网关（执行真实脚本，记下脚本名、围栏、提交与提交后事件）在执行流
改走网关的第 5、6 步引入。第 2 步只换替身、观测口径不变，EXPECTED 逐字不变，以此证明数据层改同步不改行为（已完成，八份黄金的
EXPECTED 在 7aad15f..1627748 期间一处未改）；之后各步才因行为变化重新生成。文件头的「替身不许改」随之改为「替身只在本设计
第 2 步按上述原因替换」。
替身触达已改同步的数据层的其他黄金同样在第 2 步只换替身、EXPECTED 逐字不变：tool_review、tool_spec（批次 A），
model_request（模型选择与连通性测试）、agent_service（Workflow 前置校验，HTTP 契约不动）（批次 B）；mcp_tool 不触达数据层，未改。
`tests/fixtures/in_memory_session_store.py` 原计划随会话存储端口退役删除；第 10 步实际保留：它已不是任何端口的实现，而是内存工作单元（`tests/fixtures/in_memory_uow.py`）按脚本名解释事务脚本时读写的内存现场（准入、本轮上下文、压缩快照、Workflow 计划），删掉它就要把这些现场搬进内存工作单元本身，换来的只是改名；不需要数据库的端到端单测（in_memory、scoped_tools、mcp_runtime、mcp_bindings、workflow）都依赖它。`tests/fixtures/harness_factory.py` 改为提供网关与调度器，运行时工厂的第一个参数是请求网关。

## 18. 分阶段上线

本节只回答按什么顺序上线才安全、每步怎么独立验证。每步独立提交，提交前跑相关测试与全量测试。测试只连专用测试库
（`AGENTOS_TEST_DATABASE_URL`，`tests/conftest.py` 在任何模块建引擎之前切换，会话开始时迁移到 head；第 5 步起调度器会认领
库里排队与租约过期的运行，与开发后端共用一个库时后端会用真实模型跑测试建的会话）。PG 测试沿用
`tests/test_team_wake_deadlock_pg.py` 的搭法（真实提交、结束物理删除、测试连接设 lock_timeout），测试引擎设 `application_name`，
`pg_stat_activity` 断言只查本测试的连接（共享库里另有卡住的连接，按全局计数会误报）。

| 步 | 内容 | 为什么排在这里 | 回归 |
| --- | --- | --- | --- |
| 1 网关与守卫 | `database/uow.py`、`harness/app/uow_port.py`、G1、G2；R1～R8 检查器按现状计数建白名单 | 纯新增，不改任何调用方 | 新 `tests/test_unit_of_work_pg.py`：围栏三项任一不满足抛 LeaseLostError 且脚本不执行；取消方持轮次 FOR UPDATE 时 checkpoint 等其提交后失租；提交后事件按序发出、回滚一条不发；读脚本写入被拒；外层取消时脚本跑完再重抛，之后本连接组无 idle in transaction；脚本内再开连接被 G1 拦；R1～R8 检查器的正反例自测 |
| 2 数据层改同步 | 按域分多次提交：repository、service 改同步；F12 的 Service 拆出 actions；现有 async 调用方在原事务里 `await db.run_sync(...)` 过渡（过渡调用点由过渡计数器按「模块 → 个数」如实登记，第 10 步清零）；Service 交回事件值，调用方暂在原位置 emit | 事务边界一处不动，只换函数颜色，可逐域验证 | 全量测试；三份黄金只换替身、EXPECTED 逐字不变（§17）；每个域提交后 R7 白名单计数下降、过渡计数与实际相等。**已完成**：7aad15f..1627748（含 7aad15f 共 10 个提交，批次 A～E，另有收尾文档提交）；R1～R5、R7、R8 白名单清零，R6 剩 50 处、run_sync 过渡调用点 310 处（含 main 建表开关 1 处）留到第 10 步；七份触达数据层的黄金只换替身，八份 EXPECTED 逐字未改 |
| 3 结构迁移（加法） | 一个 Alembic 迁移，显式 upgrade / downgrade：运行表的 phase、attempt、end_reason、状态取值、写者槽与 queued 部分索引；tool_calls 新列与唯一索引；session_inputs；team_member_messages 并回填；session_messages.stream_offset；mcp_oauth_tokens 刷新租约列。代码开始写新列（账本、replay、队友历史双写） | 只加不删；写者槽索引建立前迁移先查违反行，有则失败并列出，不静默修数据 | 迁移在 PG 上 upgrade / downgrade 往返；同会话第二个活跃轮次插入被拒；tool_spec、mcp_tool 黄金重新生成。**已完成**：迁移 0037、ToolPolicy.replay（P5 已定）、队友历史双写（79c0a0c..2d588a3）；**账本写入移到第 6 步**：唯一键要求运行内 tool_use id 不重复，这个保证第 6 步才在入史处建立，提前写键会让复用 id 的网关第二轮撞键；网关接口第 6 步本来就要改成「意图 → 执行 → 结果」，tool_review 的观测随行为变化只重新生成一次 |
| 4 MCP OAuth 刷新租约 | §12.1 | 与执行流无关，可独立上；必须早于第 11 步（现在的持锁刷新跨 HTTP，会被 idle 超时断开） | 两个并发刷新只发一次 HTTP；HTTP 期间本测试连接没有 idle in transaction；刷新者失联后租约过期由他人接手；授权服务器拒绝时软删。**已完成**：b482811（`tests/test_mcp_oauth_refresh_pg.py`）；新增配置 `AGENTOS_MCP_OAUTH_REFRESH_TIMEOUT_SECONDS`；网关新增不属于任何执行的形态 `detached_unit_of_work`；与初稿的出入见 §12.1 |
| 5 队友激活与激活调度 | 激活走网关（§10.2）；团队写工具改事务型；收件限额；历史读追加表；激活终态建后继激活；调度器上线，先只认领激活；删 wake_members、激活回收与 sweep 的成员部分。lead 一侧暂由提示触发现有 wake_lead | 死锁现场所在的路径，先治；lead 不动，影响面只在队友 | 新 `tests/test_activation_uow_pg.py`：模型、工具替身里断言不在工作单元内且本连接无 idle in transaction；两个队友抢同一任务后到者 2 秒内得到 unavailable（F3）；周期中途杀掉执行并让租约过期，调度器按阶段续跑，历史保留、收件不重复投递；一次 25 条消息分两批入史；`test_team_wake_deadlock_pg.py`、`test_team_mailbox_pg.py`、`test_team_runtime_pg.py`、`test_team_seed_pg.py` 按新语义（已读不再回滚）调整断言后通过；react_loop、role_context 队友情况重新生成。**已完成**：a4ee902..df831b8（a4ee902 网关拆成属于执行与独立两种类型，见 §5.1；4c8449f 领域消息构造时把 U+0000 换成 U+FFFD，见 §10.1；df831b8 本体）。实现见 §7.3「第 5 步的实现与过渡期」、§9、§10.1、§10.2；与初稿的出入：团队与任务工具全部改事务型（含只读的四个），Skill、SkillResource 改只读 I/O 型（§7.2）；lead 与子代理的事务型工具暂在不带围栏的网关里各自提交、WritePlan 留在 lead 事务（§7.3）；任务认领合进轮次边界脚本、不单独一次写（§10.2）；不保留 history 双写（§10.1）；自主周期用尽时 lead 的未读仍让激活继续（§10.2）；memory_port 的队友情况同样重新生成（§17） |
| 6 lead 回合执行体 | LeadExecution 走网关：阶段推进、工具两类执行与账本、轮次边界认领队友收件、记忆召回与压缩改脚本外调用 + 条件写回、stream_offset 与 partial 按水位过滤、in_flight 现算。准入与启动暂沿用现有路径；交互恢复的前半段暂沿用现有事务，进入主循环前提交 | 依赖第 2、3 步；把最长的事务（L2）拆掉 | 新 `tests/test_lead_uow_pg.py`：替身里断言不在工作单元内并查 pg_stat_activity；回合执行中另一连接对本回合改过的任务行、计划行 `FOR UPDATE NOWAIT` 成功，Agent 工具的子代理改父回合刚改过的任务不阻塞（F2）；同进程、跨进程取消时已落库消息不重复、在途文本补写一次、tool_use 成对；事件流被删时仍正确收尾；召回在续跑时幂等；`test_turn_cancel_pg.py`、`test_turn_lease_pg.py`、`test_cancel_partial.py`、`test_runtime_cancel_branch.py` 按新语义更新；react_loop、role_context、memory_port 主 Agent 情况重新生成，model_request 复核。**已完成**：0e505a5..1c42884（0e505a5 入史处改写重复的 tool_use id，见 §7.1；5d71e2a 本体；47f01b5 消息列表 in_flight 与 stream_offset；1c42884 `tests/test_lead_uow_pg.py`）。实现见 §7.3「第 6 步已收口」与 `runtime/lead.py`、`runtime/scripts/turn.py`；tool_review 一并重新生成（§17）；本体一次提交：账本、执行体、过渡层删除互相依赖，拆开的中间状态跑不起来。与初稿的出入：租约过期的 running 回合本步起由调度器认领续跑（初稿放第 7 步）——续跑要的阶段与账本本步已就位，回收器只剩恢复中断的 awaiting_interaction 与启动时的旧式无租约 running，run_reaper_loop 与配置第 7 步删；挂起时执行尝试次数清零，审批多的回合不被误判为 crash_loop；召回的冻结写取轮次行 FOR UPDATE（改 memory_context_id，唯一键列），其余检查点仍是 NO KEY UPDATE；半截回答草稿带所属模型调用最早的建块 offset（工具结果随调用），整次调用要么已落库要么在途；未完成标记只加给 failed 与 needs_attention，取消的回合内容已按水位补齐、不加；子代理的账本写本步不带围栏（第 9 步根围栏）；会话端口的 TurnContextStore、CompactSnapshotWriter 与 `load_context_for_turn` 退役（本轮上下文改读脚本 `turn_context`），PartialLoader 仍随跨进程取消保留到第 10 步；只剩自动回合用 LeadInbox 排空收件（第 7 步删） |

| 7 输入队列、后继回合与回合调度 | session_inputs 与入队握手（§8.3）；终态脚本建后继回合；准入只建 queued 回合；调度器认领回合并按阶段回收（§6.3）；关停改交还租约；P1 定下的发言语义；删 wake_lead、`_pending_wakes`、sweep、run_reaper_loop、`AGENTOS_RUN_REAPER_INTERVAL_SECONDS` | 依赖第 6 步的阶段与账本；唤醒链路整体替换，一次切换 | 两条连接加栅栏分别构造「入队先 / 终态先」两种交错：输入都被认领、没有滞留；空闲会话两个并发入队只建一个回合；每个阶段各杀一次执行，回收动作符合 §6.3；attempt 到上限转 failed；21 条输入分两批；关停后另一进程 2 秒内续跑；agent_service 黄金按 P1 处理。**已完成**：0bed0b9..5cd7d81（前置 ee1af2d 测试专用库；0bed0b9 关停交还 lead 回合租约；42e1dfc 本体；5cd7d81 `tests/test_input_queue_pg.py`）。实现见 §8.2～§8.5、§9 的「第 7 步已实现」。与初稿的出入：后继回合先按确定性 ID 查、再在 SAVEPOINT 里插入（撞写者槽不建），不用 `ON CONFLICT DO NOTHING`；用户发言一律写 session_inputs（新回合的起始发言也是立即消费的一条输入）；加锁顺序定为「轮次行 → 会话行」，人工交互路径的会话行互斥（第 8 步前）先锁活跃轮次；遗留的无租约 running 回合与恢复中途失联的交互回合改由调度器认领时就地收尾（不再只在启动时回收）；租约过期的 Workflow 回合按中断收尾、第 9 步前不续跑；跟随方对 queued 与中断待续跑的回合继续等、不合成 run_end；queued 回合可以取消；UserPromptSubmit 仍只对回合起始消息执行（已在第 8 步前置提交修正，§8.1） |
| 8 审批挂起与恢复 | §11：挂起脚本、决定脚本 CAS、恢复由调度器认领后锁外执行 | 依赖第 7 步的回合调度 | 执行已批准工具期间取消接口 2 秒内返回（F1）；工具执行中杀掉执行，never 工具不再执行、运行 needs_attention；同一决定并发提交两次只生效一次；重复插入意图撞唯一键。**已完成**：ecb1987..6dc71ff（前置 ecb1987 UserPromptSubmit 每条输入恰好执行一次、附加上下文随输入落库（迁移 0038，§8.1）；前置 fe9697c 发言接口的流按 input_id 跟随到认领它的回合（`run_switched`，§8.5）；3fb71cb 本体；6dc71ff `tests/test_interaction_resume_pg.py`，另含决定接口 I/O 期间无 idle in transaction、认领后执行前崩溃只执行一次、挂起与收尾之间的决定）。实现见 §11.1～§11.3、§9 的「第 8 步已实现」。与初稿的出入：「总是允许」规则不在决定脚本里写，改由执行体核对路由快照之后、执行之前写（路由已变不写，与第 8 步前一致）；决定脚本不发事件（请求路径没有事件流的写入权），拒绝、回答等结果由接着执行的执行体补发 tool_result，提问被取消由请求路径补写 run_end；已批准调用的审批后入参记进续跑状态（暂停点 continuation），账本仍是 awaiting_interaction，执行时 CAS 才写入参；认领已决定的回合时阶段直接推进到 tools；终态脚本在同一事务里收尾还没完结的暂停点（初稿未写，已决定但被停止、失败的回合会留下挡住之后挂起的暂停点）；交互取消给本批其余悬空调用补「已取消」配对（初稿与第 8 步前都只配对目标，违反 I8）；执行包装层的唤醒提示改在清租约之后交出（挂起与收尾之间的决定要在租约清除后才认领得到）；决定接口的流用 next_run 跟随，不按探测状态判断 run_end 是否已被取代。**第 9 步前置修正**（按正确性修第 8 步留下的问题，各自独立提交）：78167c5 提问被取消时恢复补发会话快照与 turn_end（第 8 步只写 run_end，删了第 8 步前在同一处补发的两条事件，违反 P3「只增不改」；决定脚本交回两个事件值，清租约的同一语句把它们的 offset 紧排在 run_end 之前，请求路径提交后按序补写，§11.2）；dd3d48c 新会话先由写脚本 `open_session` 建会话（Team 会话同一事务预建名单）再执行 UserPromptSubmit，`HookContext.session_id` 回到 int（第 8 步前置提交为新会话放宽成 None，把判空推给每个 hook 作者，§8.1）；0a943bb 迁移 0039 把迁移历史建不出的 6 处列注释对齐 ORM，新增 `tests/test_migration_drift_pg.py` 在只由迁移建出的测试库上做模型比较防漂移；06cfab3 删除第 6 步起只剩测试替身调用的 `ToolRepository.start / fail / mark_awaiting_interaction` |
| 9 子代理与 Workflow | 闸门前移、建记录即提交、子运行沿用根围栏、Agent 工具传 fence、Workflow 成员各走自己的写、路由与汇总脚本外调用 | 依赖第 6 步的工具账本与围栏 | 闸门占满时排队的子代理不占连接（F4）；顺序成员结束后回合没有未提交写入（F5）；根运行失租后子运行下一次写抛 LeaseLostError；子代理被取消后运行记录 interrupted；react_loop 的子代理、委派情况重新生成。**已完成**：0f4352c..b6261b8（前置修正 78167c5、dd3d48c、0a943bb、06cfab3 见第 8 步一行；0f4352c 本体，迁移 0040；b6261b8 `tests/test_subagent_workflow_pg.py`，另含 Agent 对账三种结论、Workflow 在成员之间与成员执行中各杀一次、路由按已落库的决策续跑）。实现见 §13.1「第 9 步已实现」与 §7.2 Agent 行；黄金见 §17。与初稿的出入：`SubAgentLauncher.run` 另加 `bus: RunBus` 与 `parent: ToolCallKey`、去掉 `parent_turn_id`（父回合即根运行），`ToolContext` 另加 `call`（账本键），对账与建记录都要它；子运行的写失租时网关随即停止父执行，调用方多半收到的是取消而不是 LeaseLostError（§5.4 取消延后），工具自身抛失租时不记迟到结果（Agent 的效果是否完整未知，记成失败会让接手者不再对账）；subagent_runs 只记状态与结束水位、不记阶段（§6.2）；「同一父调用至多一条 running」由部分唯一索引保证，重新执行先打断上一次并把它执行中的意图改 unknown；Workflow 编排状态单独成表 `workflow_turns`（冻结的计划与成员名称、路由决策、汇总输入），成员结果不重复存、取自子运行记录；已失败的成员按「带失败结果的已完成」处理（顺序中止、并行不参与汇总），只有进行中的成员按 Agent 的对账规则；Workflow 回合的落库水位取各步骤水位的最大值，并行成员没完成的半截流式内容不丢弃（当时当作可接受的展示边界，第 10 步前置修正为 `run_resumed` 按成员子运行带各自的水位，§13.1）；模型解析不借用调用方事务（组装根 `model_resolver()`），子代理运行器因此不再持有任何会话 |
| 10 HTTP 路径与唯一入口 | 删 get_db，接口改 `get_uow` 与组合脚本；清零第 2 步的 `run_sync` 过渡写法（过渡计数器登记清空，含 main 建表开关 create_all 的既有 1 处）；R6 白名单清零（R7 已在第 2 步清零）；会话存储、LeadInbox、TeamMailbox 端口退役 | 此前各步仍有请求事务与过渡写法，收口放在所有执行流迁完之后 | 全量测试；R1～R8 无白名单、过渡计数为空通过；全仓 grep 不到 AsyncSession（`database/uow.py` 除外）。**10A（HTTP 路径）已完成**：679cc27..703f91f（679cc27 网关依赖、鉴权读脚本与 auth / user / workspace；e5ebf90 session、interaction、plan、task、team 与 SSE 跟随，决定与取消改经请求网关；2abce44 group、department、agent、workflow、team_definition、tools、permission；95c0e2e memory；b617d0f model_service；fac2b6f mcp_server；99a0479 skill、market 与启动同步；703f91f `tests/test_http_uow_pg.py`）。实现见 §5.6「第 10 步前半（10A）已实现」与 §5.1。R6 39 → 15、run_sync 过渡 213 → 33；agent_service 黄金只换替身（网关替身、SSE 跟随替身多收读入口），51 种情况 EXPECTED 逐字不变，其余黄金只改驱动。与初稿的出入：HTTP 网关是不属于任何执行的 `DetachedUnitOfWork`，要唤醒运行的写另设 `RequestUnitOfWork`（不带围栏、唤醒提示交给调度器、交回事件即报错），取代第 8 步丢弃事件的 `unit_of_work(NullStreamBus)`（§5.1）；模型服务的条件写回比较读到的字段值而不另加版本列（比较的正是保存所依据的内容，不需要迁移）；MCP 的 `load_for_write` 改为不加锁的读，`record_probe` 新增 base_rev 条件；Skill 的 JSON 更新按内容哈希条件写回（拆分前同一事务里也有丢失更新的窗口）；Memory 导出改读脚本，网关读的 REPEATABLE READ 快照取代原来的加锁与读后复查，`memory/actions.py` 删除；SSE 跟随的探测改读脚本，跟随函数收请求给的读入口；启动时的两次同步改经独立网关（初稿只把 create_all 记为遗留）。留给 10B：`get_db` 与 `get_agent_service`（发言准入、轮次取消），`runtime.agent`、`runtime.workflow`、`runtime.execution`、`runtime.team`、`runtime.turn_config`、`runtime.subagent`、`session.actions`（会话存储转发器）、`memory.jobs.actions`（Memory Worker）、`harness.adapters.models.resolver`（按会话构造的 ModelResolver）、`harness.bootstrap` 与 main 的建表开关。**10B 已完成**：d4ffc98..f14527f（前置 d4ffc98 并行成员续跑时 `run_resumed` 按成员子运行带各自的落库水位；c06b0d1 ModelResolver 统一为经读脚本的唯一形态、Memory Worker 改走独立网关；a9adc4a 执行包装层的租约与轮次取消改走网关；e3e05be 准入与回合配置改走网关、运行时不再持有会话、会话存储端口退役、删除 get_db；2e49a66 删除建表开关、白名单清零并删除白名单文件；f14527f 交互取消的 PG 回归）。实现见 §5.6「第 10 步后半（10B）已实现」与 §16.1。R6 15 → 0、run_sync 过渡 33 → 0，R1～R8 没有白名单、恒为零；全仓 AsyncSession 只在 database/uow.py、database/engine.py 与组装根（只为把会话工厂交给网关）。黄金：react_loop、memory_port 主 Agent 情况重新生成（只有 journal 里准备阶段的 `db.rollback` 换成读脚本 `read_turn_config`），agent_service、model_request、role_context 只改驱动、逐字不变，tool_spec、tool_review、mcp_tool 未动（§17）。与初稿的出入：并行 Workflow 成员的半截不再是「可接受的展示边界」，`run_resumed` 只增 `actor_watermarks`（§13.1；后改名 `sub_run_watermarks`，见 docs/stream-attribution-design.md）；准入拆成「读脚本 preview_message → 事务外解析模型与执行 hook → 写脚本 admit_message」，模型配置的校验从「入队之后、同一请求事务里」挪到入队之前的读（失败时不再写入输入后整体回滚，结果相同）；轮次取消的在途内容改为锁外读事件流、锁内按水位过滤（以前持轮次行锁读 Redis）；Dream 的端点解析拆成「只读预检 → 事务外解析 → 加锁冻结」；运行时不再「独立会话里重建」，调度器认领后现建并就地绑定执行；`tests/fixtures/in_memory_session_store.py` 保留为内存工作单元的现场（§17），不按初稿在第 12 步删除；建表开关删除而不是改走网关 |
| 11 数据库兜底 | §14 的超时与连接池配置，三处同步 | 只有第 10 步之后才没有合法的长事务；早开 idle 超时会断开执行中的回合，早开 lock_timeout 会把现存的长锁等待变成报错 | 新连接上 `SHOW` 各项与配置一致；超过 idle 超时的假模型调用期间执行不受影响；故意持锁超过 5 秒的事务让等待方报错而不是挂起；确认 server_version 后再决定 transaction_timeout。**已完成**：16432ed（`tests/test_database_limits.py`、`tests/test_database_limits_pg.py`）。server_version 16.15：事务总时长改由网关在语句边界核对、总是生效；三项数据库时限经建连参数设置（不用 ALTER ROLE / ALTER DATABASE），连接池溢出取 `run_max_local_executions`；撞上时限与锁冲突转 `DatabaseTimeoutError`（不继承 AgentException，HTTP 503），锁冲突重做一次；放宽的脚本三处（保留清理、彻底删除记忆、批量删除会话）；PG 测试引擎统一经 `tests/fixtures/pg_engine.py` 与生产同源，长外层事务的夹具不需要放宽。回归覆盖生产引擎、三种网关、Memory Worker 与测试引擎的 `SHOW`，持锁报错、重做与连接复用，HTTP 与鉴权的 503，语句超时与放宽，事务总时长，事务内空闲断开，两次超过 idle 超时的假模型调用期间回合照常完成，等连接超时。与初稿的出入见 §14「第 11 步已实现」 |
| 12 删除旧结构 | 新迁移删除：sessions.status 的运行态取值（改存生命周期）、auto_turns_since_user、team_members.history、team_members.activation_id、working / idle 存储；文档按 §16.3 同步（`tests/fixtures/in_memory_session_store.py` 第 10 步起已不是端口实现、改作内存工作单元的现场，保留，见 §17） | 读路径都已切到派生值与新表 | 迁移往返；会话列表与详情的 status 取值与切换前一致；CLAUDE.md 按 §16.2 改写（由用户确认后另行提交）。**已完成**：f95709c（CLAUDE.md 与 AGENTS.md 按 §16.2 改写，按代码修正的条目见 §16.2 开头）、458ab40（迁移 0041 删除旧结构）；其间 e7850d1 按用户确认把两处 500 改为 4xx（注册时用户名或个人工作区标识被占用 409、同时指定 Agent 与 Workflow 400，agent_service 黄金两个情况的状态码随之重新生成）。删除：sessions.status（改存 lifecycle）、sessions.auto_turns_since_user、team_members.status（改存 lifecycle）、team_members.activation_id、team_members.history；全仓逐列核对，第 1～11 步过程中不再读写的旧列只有这几项。派生与索引见 §6.1「第 12 步按此实现」；会话行在原写状态的时点只刷新 last_active_at。回归：测试库与开发库各 upgrade / downgrade / upgrade，降级后结构与 0040 逐项相同、两库 alembic check 无差异，开发库 17 个会话、5 个成员的旧值经派生与降级恢复都相同；`tests/test_derived_status_pg.py` 15 种回合状态的会话经真实服务走到该状态，列表、单个、归档与 PATCH 响应、取消返回的 session_status 与改派生前存的值逐一相等；react_loop、memory_port 黄金只有 journal 变 |

## 19. 风险

| 风险 | 说明 | 缓解 |
| --- | --- | --- |
| 脚本里的 CPU 时间阻塞事件循环 | 静态规则管不到 CPU（§3.4） | 大计算移到动作层；G2 告警；repository 查询带上限 |
| greenlet 与驱动版本耦合 | 取消、断连语义依赖 SQLAlchemy 内部实现（§4.1） | 第 1 步的 PG 回归固化这些行为，升级 SQLAlchemy / psycopg / greenlet 时必跑 |
| 续跑重复花费模型调用 | 崩溃后从已落库历史重新调用，输出可能与已流式显示的不同 | run_resumed 事件让前端丢弃水位之后的内容（P3）；attempt 上限 |
| 写者槽索引建立时有脏数据 | 历史异常可能留下同会话两个 running 轮次 | 第 3 步迁移先查违反行并失败，人工处理后再迁（已执行：迁移 0037，开发库无违反行） |
| 跨进程认领 | 回合可能在非接收请求的进程上执行 | SSE 本来就按事件流跟随；本地取消在找不到本地任务时走跨进程路径（现有） |
| 测试替身随数据层换颜色 | 同步 Service 无法再调用 async 仓储替身 | 第 2 步按域分批替换，每批黄金逐字不变作为行为等价证明（已完成） |
| 派生旧列时有不一致的历史数据 | 会话或成员存的状态与回合、激活对不上（如卡在 running 却没有活跃回合） | 迁移 0041 逐行比对派生值与旧列，不一致的记告警、以派生为准（开发库 0 行）；阶段记录上线前因失败中断的最近一轮补终态原因 failed，派生与当时一致 |
| 超时误伤维护任务 | 记忆保留清理等批量语句可能超过 30 秒 | 脚本用 `script_limits` 显式声明更长的语句与总时长，放宽的脚本逐个登记、静态比对（§14，第 11 步：保留清理、彻底删除记忆、批量删除会话） |
| 事务模式连接池 | 启动参数可能不生效 | 接入时用 `SHOW` 核对，不转发就在连接池上配置；不用角色级 `ALTER ROLE … SET`（会改到同一角色的其他库与工具，§14）；第 11 步回归用 `SHOW` 验证了生产引擎、三种网关、Memory Worker 与测试引擎 |
| PostgreSQL 版本 | transaction_timeout 需要 17+ | 已确认 16.15；事务总时长改由网关在语句边界核对，与版本无关、总是生效（§14） |
| 前端契约 | 后端已按 P1～P4 实现，前端尚未对齐：事件 run_resumed（含 sub_run_watermarks）、run_switched、input_queued、input_claimed（快照的 inputs）；消息的 in_flight、stream_offset、input_ids；排队发言接口 pending-inputs；回合列表接口 turns（含结果未知的工具调用）；状态取值 queued、needs_attention（回合）、unknown（工具调用），会话派生的 failed 含需要人工处理；运行中发言注入（不再 409）；发言的 client_input_id（幂等键，各处回显）；停止与暂停点取消响应的 successor_turn_id（暂停点取消另有 session_status）；数据库超时的 503；注册冲突 409、同时指定 Agent 与 Workflow 的 400 | P1～P4 已定（§20）；契约只增不改，旧前端照常可用但会重复显示执行中的运行、看不到排队与人工处理提示，需前端按以上清单适配 |

## 20. 待拍板

只列产品语义与外部契约；架构选择已在正文按正确性定下。P1～P5 均已由用户拍板，全部采用推荐项。

| 编号 | 问题 | 推荐 | 理由 |
| --- | --- | --- | --- |
| P1（已定，2026-11-17；2026-11-20 补定） | 用户发言撞上运行中（含等待审批）的回合：注入还是取消；停止按钮是否同时停放已排队的输入；停止按钮能停哪些回合 | 默认注入，停止按钮显式取消；等待审批时发言排队，不替代审批；停止不停放队列（用户发言随后继回合处理）；停止按钮对任何未终结的回合都有效：queued、running、执行中断待续跑、awaiting_interaction（2026-11-20 用户拍板） | 注入不丢已在进行的工作；取消是另一个明确的意图，应由用户显式表达。两种语义机制相同（§8.5）；等审批的回合与暂停点取消同一条收尾（§11.3） |
| P2（已定，2026-11-17） | 「需要人工处理」怎么展示、提供哪些操作、是否挡住后续对话 | 不占写者槽，会话可以继续；回合上显示提示卡，列出结果未知的工具、参数摘要与开始时间；不提供一键重试 | 系统无法判断副作用是否发生，重试与否只能由人决定；模型已从配对结果得知「结果未知，未自动重试」 |
| P3（已定，2026-11-17） | 消息列表与续播契约：`in_flight`、`stream_offset` 字段，`run_resumed` 事件，排队中的发言如何显示 | 按租约现算 in_flight；执行中的运行以订阅快照为准；收到 run_resumed 丢弃水位之后的流式内容；未认领的发言显示为排队中 | 字段只增不改；旧前端会把执行中运行显示两遍，需前端配合 |

P2 的实现说明（前端契约整理时补）：修正前 tool_calls 不经任何接口暴露，历史回合的状态只能从最新一轮的 active-turn 得到。
新增 `GET /api/sessions/{session_id}/turns`（`ApiResponse[list[TurnSummaryResponse]]`，读权限同消息列表）：按起始消息先后列出会话
的全部回合 `{turn_id, status, started_message_id, created_at, unknown_tool_calls}`，status 原样暴露（含 `needs_attention`，P4）；
`unknown_tool_calls` 是该回合账本里状态为 `unknown` 的调用（含其下子代理、Workflow 成员的），每项 `{tool_use_id, tool_name, source,
status: "unknown", input_summary, started_at, sub_run_id}`。参数摘要 `input_summary` 是入参的紧凑 JSON（`ensure_ascii=False`、
分隔符 `,` `:`、保持键序），超过 200 个字符截断并以「…」结尾（`tools/service.py` 的 `summarize_input`），完整入参按 tool_use_id 在
消息的 tool_use 块里取；`started_at` 是结果未知的那次执行开始的时间（§7.1）；子运行发起的调用带它在 subagent_event 里的 `sub_run_id`
（`run-{子运行ID}`），lead 自己的为空。提示卡挂在 status 为 `needs_attention` 的回合上；失败、用户停止时正在执行的调用同样记
`unknown`、同样列出（事实如此，是否展示由前端定）。配对结果的文案「执行中断，结果未知，未自动重试」同时用于需要人工处理与失败
收尾时正在执行的调用，两处都如实（执行中断、结果未知、没有自动重试），给模型看的文案不改；前端判断需要人工处理一律看回合
status，不看文案。队友激活的需要人工处理仍由团队接口的激活 status 与 error_message 给出。

P3 的实现说明（前端契约整理时补）：落库水位覆盖它对应的事件（工具结果行的 stream_offset 等于它的 tool_result 的 sequence，§13.2），
前端按 `run_resumed` 折叠不会丢掉已落库的内容；「排队中」由 `input_queued`（发言接口第一帧）开始，由 `input_claimed`（轮次边界
认领）或 `run_switched`（后继回合认领）结束，刷新后从 `GET /api/sessions/{session_id}/pending-inputs` 还原，已认领的发言按消息的
`input_ids` 对应到 user 消息（§8.2）。前端联调时补客户端发言ID（§8.5）：前端用自己生成的 `client_input_id` 关联，不依赖流是否送达，
以上各处都回显它，重发同一 ID 不重复入队。
| P4（已定，2026-11-17） | 对外接口新增的状态取值：tool_calls 的 `unknown`，回合的 `queued`、`needs_attention`，会话派生的 failed 的含义扩大 | 接口原样暴露取值，文案由前端映射 | 取值是契约，文案是展示 |
| P5（已定，2026-11-17） | MCP 工具能否由管理员按 server 声明为可重放 | 不能，一律 never（用户拍板，§18 第 3 步已实现） | 注解是 server 自报的提示；重复执行外部写入的代价由用户承担 |

## 附 A. 旧稿编号去向

| 旧稿 | 去向 |
| --- | --- |
| §3.2 检查点 KEY SHARE 妥协、与死锁文档 8.5 的耦合 | 删除：脚本里发不了事件，检查点用 NO KEY UPDATE，终态 FOR UPDATE（§5.2） |
| 运行时断言 G1～G6 作为主手段 | 删除：主手段是同步脚本 + 静态规则 R1～R8；只保留便宜的连接检出守卫（新 G1）与耗时告警（新 G2） |
| 静态规则 S1～S4 | 并入 R1～R8 |
| AgentAdmission 持请求会话、CallBoundary、「旧路径边界」 | 删除：请求没有会话（§5.6），工具编排直接用网关（§7.3），过渡期用 `run_sync` 包装（§18 第 2 步） |
| D1 提交粒度 | §6.2、§7.3 |
| D2 认领即入史 | §8.2 |
| D3 history 整体重写 | 推翻：追加表（§10.1） |
| D4 工具的数据库访问 | §7.3：事务型 `apply(db)`，I/O 型 `ctx.read` |
| D5 新状态 interrupted | 改为账本 `unknown` + 运行 `needs_attention`（§7.1、§6.3） |
| D6 失败回合部分消息与未完成标记 | §13.3 |
| D7 队友失败不释放已认领任务 | 保留 |
| D8 已批准工具至多一次、三列键 | §7.4、§7.1 |
| D9 回收补写在途内容 | 回收改为按阶段处理；补写只用于取消与 needs_attention（§13.2） |
| D10 消息列表 in_flight | §13.4、P3 |
| D11 超时分两步 | 推翻：目标状态一次写清（§14），顺序是 §18 第 11 步 |
| D12 子代理沿用父租约 | §13.1 |
| D13 OAuth 持锁刷新「本次不动」 | 推翻：刷新租约（§12.1） |
| D14 单一调度器 | §9 |
| D15 再跑一轮 / 后继回合 | 后继回合（§8.3）；不做「再跑一轮」 |
| D16 用户发言 steer | P1 |
| D17 按阶段回收（旧稿未采纳） | 推翻：§6.3 |
| D18 不照搬审批原地 await | §11.4 |
| D19 不照搬线程池 | §4.2，理由改为正确性论证 |

## 附 B. 文档与代码的冲突

基线 78022b9 时发现的冲突，均已随各步消除：

| 文档说法 | 当时的代码事实 | 现状 |
| --- | --- | --- |
| `database/engine.py:66-68`：流式 Agent「自行按步 commit 做增量持久化」 | lead 回合只在记忆冻结、挂起、完成三处提交（`lead_loop.py:395`、`agent.py:464`、`:776`） | 已解决：提交只在网关，每个时点一个写脚本（第 6、10 步），engine.py 的说明随之改写 |
| `team/service.py:4-5`：「激活的长事务……不在模型调用期间持有成员行锁」 | 成员行确实如此，但收件行与认领到的任务行在整个周期里被锁（`team/repository.py:205-219`、`task/repository.py:119-131`） | 已解决：激活没有长事务，收件与任务的行锁只在各自的短事务里（第 5 步） |
| `docs/team-mailbox-design.md` 4.3 第 4 步、4.4、8 节：已读随周期或回合提交、中断后重做周期 | 与当时代码一致 | 已解决：改为认领即入史、按阶段续跑，文档随第 5、7、12 步改写 |
| 黄金测试文件头：替身不许改（如 `tests/test_memory_port_golden.py:10-11`） | 第 2 步必须替换替身（§17） | 已解决：文件头改为「替身只在第 2 步按 §17 的原因替换」，此后各步的重新生成在文件头逐条写明原因 |
| `session/service.py:259` 归档写 status=archived | 与运行态共用一列（F11） | 已解决：会话表只存生命周期 lifecycle，运行态派生（第 12 步） |
| CLAUDE.md「SQLAlchemy 2 Async」「Repository 持有 AsyncSession」「get_db 统一管理事务」「分步 commit 例外」等 | 第 2～11 步后数据层同步、请求不持有会话、提交只在网关 | 已解决：按 §16.2 改写 CLAUDE.md 与 AGENTS.md（f95709c） |
