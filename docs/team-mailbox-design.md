# Team 邮箱机制设计

参考 learn-claude-code 的 s09（团队邮箱）与 s10（关停握手），把 Team 从「lead 回合收尾时顺序单步唤醒队友」
改为邮箱机制：持久命名队友各自独立运行 Agent 循环（派生 → 工作 → 空闲 → 工作 → … → 关停），
成员之间经只追加的收件箱通信，lead 每轮开始前排空自己的收件箱。
可复用 Team（在工作区预先定义队友名单，新建会话时选用）见 docs/team-definition-design.md。

## 1. 范围与拍板

- 做 s09 全部能力，加持久化的 s10 关停握手；计划审批不做，`plan_approval_response` 仍只是普通消息类型。
- lead 回合结束后收到队友消息：自动起一个系统回合（方案 B），没有用户输入时连续自动回合有上限。
- 用户发言撞上执行中的回合（含自动回合）：第 7 步起注入它，在下一个轮次边界认领入史（docs/short-transaction-design.md P1）；
  之前是按用户取消中断自动回合再开始用户回合。

## 2. 现状问题

- `runtime/agent.py` 的 `_wake_team_members` 在 lead 回合收尾时逐个调用 `run_teammate`，本质是顺序编排。
- 消息不唤醒任何人；lead 不自动收件，只能调 `ReadInbox`；队友事件挂在 lead 回合的事件流上。
- `read_inbox` 先标已读、最后才写回历史，崩溃丢消息；`_settle_member_status` 先 peek 再写状态，
  中间到达的消息会让队友停在 idle；读未读与标已读之间无锁，并发时重复消费。

## 3. 数据模型（迁移 0035_team_mailbox，第 12 步迁移 0041 收敛）

- 新表 team_activations：队友的一次激活，相当于队友的「回合」。
  id UUID、session_id、member_id、status（running / completed / failed / interrupted）、lease_owner、
  lease_expires_at、last_event_offset、finished_at、error_message。租约过期的部分索引供回收扫描。
- team_members：autonomous_cycles（自上次收到 lead 消息以来完成的工作周期数）；只存生命周期 lifecycle
  （active / shutdown，CheckConstraint）。接口的成员状态派生：shutdown 已关停，有活跃激活（queued / running，
  写者槽唯一确定）即 working，否则 idle；接口的 activation_id 取最近一次激活。
- team_messages：删除 consumer_instance_id；新增 request_id（关联 team_requests）；新增未读部分索引
  `(session_id, recipient) WHERE read_at IS NULL`。类型：message、broadcast、shutdown_request、
  shutdown_response、plan_approval_response、idle_notification。
- 新表 team_requests：关停握手。id UUID 即 request_id、session_id、kind（shutdown）、requester、target、
  status（pending / approved / rejected）、reason、response、responded_at。
- session_turns：新增 origin（user / team），team 表示由队友消息自动触发的 lead 回合。
- 自动回合数不存：由回合与输入两张表派生（4.4 节）。
- 删除配置 AGENTOS_TEAM_TASK_DEBUG_ISOLATION 与 team/isolation.py；新增 AGENTOS_TEAM_MAX_AUTO_TURNS（默认 5）。

## 4. 执行模型

> 第 5 步（docs/short-transaction-design.md §9、§10、§18）起，队友一侧改为持久化执行：激活的每一步是工作单元网关里的一个短事务，
> 认领与续跑由每进程一个的调度器（runtime/scheduler.py）负责，收件认领即入史，历史在 team_member_messages。下面 4.2、4.3 与
> 第 6、8 节按第 5 步改写；lead 一侧（4.4）第 7 步再改。

### 4.1 激活复用后台执行

`runtime/execution.py` 的租约、心跳、offset 预留、run_end、进程内注册表、进程关闭对租约存储（RunLeases）泛化：
lead 回合用 TurnLeases（session_turns），队友激活用 ActivationLeases（team_activations，经 TeamService）。
激活的事件写在它自己的 run 事件流（key 为 activation_id），前端经
`GET /api/teams/activations/{activation_id}/subscription?session_id=` 订阅，快照续播语义与轮次订阅相同。
激活的运行边界（TeammateLaunch）在激活开始时由 `AgentRuntime.teammate_launch` 按会话当前的 lead 配置算出：
工具名单与 Skill 白名单继承 lead，作用域工具（MCP）按成员规格继承，记忆继承会话最近一轮 lead 回合冻结的正文；
极速模式解析失败，按激活失败收尾。进程关闭开始后（`stop_accepting_executions`）不再启动新执行。
第 5 步起激活的执行体是 runtime/teammate.py 的 TeammateRunner，不持有数据库会话；激活没走到终态（被取消、进程关闭、
执行体异常退出）时只交还租约、不写 run_end，调度器原地续跑，事件流接着写。

### 4.2 单实例与唤醒

- 写者槽：每成员至多一个 queued / running 的激活（部分唯一索引 uq_team_activations_active_member）。
- 投递：`TeamService.send` 同一事务里锁收件人成员行、INSERT 消息；收件人没有活跃激活、且可唤醒（lead 的消息，或自主周期
  没用尽）时建 queued 激活（成员随之派生为 working），以唤醒提示（WakeHint）交回。团队写工具是事务型工具，提交后网关把提示交给本进程调度器，工具里不等任何唤醒。
- 认领：调度器等提示或每 `AGENTOS_RUN_SCHEDULER_POLL_SECONDS` 轮询一次，按本进程剩余额度（`AGENTOS_RUN_MAX_LOCAL_EXECUTIONS`）
  `FOR UPDATE SKIP LOCKED` 认领 queued 与租约过期的激活，启动后台执行；提示丢了只多一个轮询周期。
- 转空闲（防丢失唤醒）：周期收尾锁成员行后看未读，仍有该处理的就继续；没有才把激活记 completed（成员随之派生为 idle），同一事务提交。
  发送方在此之前提交的消息一定被看到；在此之后提交的消息看到激活已结束，自己建新的 queued 激活。
- 不再有成员一侧的兜底扫描：待认领的激活本身就是持久化的工作，过期的由调度器续跑；尝试次数到 `AGENTOS_RUN_MAX_ATTEMPTS`
  转 failed（crash_loop），成员转空闲并通知 lead，调度器清残留租约并补写 run_end(failed)（与 lead 回合一致，激活终态一律有 run_end）。

### 4.3 一次激活

循环若干个工作周期，每个周期跑 ReAct（上限 TEAMMATE_MAX_ROUNDS），每一步各是一个带激活围栏的工作单元：
1. 每轮开头（含第 1 轮）是轮次边界：没有历史时先写身份块与初始任务；认领未读（每次至多 20 条、正文 2 万字，超出留给下一轮）
   与可认领任务，写进历史，同一次提交（认领即入史，不再回滚重投）；收到 lead 的消息时 autonomous_cycles 清零；
2. assistant 消息一行；工具调用的记录与结果行同一次提交（事务型工具的业务写入也在其中）；
3. 周期收尾：锁成员行，autonomous_cycles 加一；已关停则结束；还有 lead 的未读、或自主周期没用尽且有未读，则继续下一个周期；
   否则原子转空闲并给 lead 发 idle_notification（本周期最终答复）。

autonomous_cycles 达到 TEAMMATE_MAX_AUTONOMOUS_CYCLES 时只有 lead 的消息能让它继续，通知里说明等待 lead 指示，
防止队友之间互相对话无限循环；单次激活最多 TEAMMATE_MAX_CYCLES_PER_ACTIVATION 个周期，到达后还有未读时结束本激活、
建确定性 ID 的后继激活接着干。激活失败时激活记 failed（成员随之派生为 idle），给 lead 发失败通知，不自动重试，已入史的内容保留。
进程关闭或崩溃时激活按最后提交的阶段续跑（见 docs/short-transaction-design.md §10.1）。

### 4.4 lead 收件与自动回合

第 7 步起 lead 收件并入会话的输入队列（docs/short-transaction-design.md §8），下面是现状：

- 发给 lead 的消息（含空闲通知、关停回应）写入后走入队握手（`SessionService.ensure_lead_turn`）：lead 有活跃回合
  由它认领；没有则在同一事务里认领未读建 queued 回合（origin=team），提交后以唤醒提示交给调度器，调度器认领后启动，
  并写会话团队流。不锁会话行。
- 轮次边界（`LeadLoopPolicy.before_round` → `begin_turn_round`）按到达先后合并认领用户发言与 lead 收件（合计至多
  20 条、2 万字），队友消息合成 `<team-inbox>` 块，一经认领即入史，失败、取消都不重投递。极速模式不收队友消息。
- 回合终态脚本在同一事务里认领越过最后一个边界的输入，有则建确定性 ID 的后继回合，取代 `kick_lead` 与周期兜底。
- 自动回合上限派生（§8.4）：最近一次用户发言之后新建的 origin=team 回合数到 AGENTOS_TEAM_MAX_AUTO_TURNS 时，纯队友
  输入停放到用户下次发言，由用户发言的回合一并认领；Workflow 会话与极速模式不收队友消息。
  到达上限后消息留在收件箱，等用户下一次发言时由 before_round 注入。
- 用户发言时若有活跃回合（含 origin=team），发言注入它，在下一个轮次边界认领入史（P1，docs/short-transaction-design.md §8.5）。
- 自动回合不触发 UserPromptSubmit Hook，也不写记忆：起始消息是队友消息，不是用户的话。
  记忆召回照常进行，但选择器取「最近用户原话」时跳过 origin=team 的回合（memory/recall/repository.py）。

### 4.5 会话团队流

会话级通知流 key 为 `team:{session_id}`（同一 RunEventStore），只写通知不写正文：
`team_activation`（member、activation_id、status started）、`team_lead_turn`（turn_id）。
`GET /api/teams/stream?session_id=&after=` 按游标跟随，每帧带 cursor，前端据此再订阅激活或回合的事件流；
`GET /api/teams/activations?session_id=` 列出最近的激活，供重连时找回执行中的激活。

## 5. 关停握手（s10，持久化）

1. lead `SendMessage(type=shutdown_request, recipient=队友, content=原因)`：建 team_requests（pending），
   投递带 request_id 的 shutdown_request 消息并唤醒队友；
2. 队友 `SendMessage(type=shutdown_response, request_id=…, approve=true/false, content=说明)`：
   请求改 approved / rejected，回发给发起方；批准时成员同一事务置为已关停（lifecycle shutdown），激活在本轮结束后退出；
3. 发给已关停成员的消息被拒绝；TeamSpawn 同名成员会复活它（回到 active 并建激活，新任务作为 lead 消息投递）。

## 6. 工具与端口

- 团队工具（TeamCreate、TeamSpawn、SendMessage、TeamList、ListMessages）是事务型工具（harness/adapters/tools/builtin/team.py，
  `apply(db, args, ctx)`）：在调用方（队友激活或 lead 回合）的工作单元里执行，业务写入与调用记录、结果消息同一次提交，
  收件人提交后即可见，唤醒以提示在提交后交给调度器。TeamList、TeamSpawn 返回的成员状态按 3 节派生。
- lead 收件是会话域的输入队列（轮次边界与终态脚本认领，4.4 节）。
- 删除 ReadInbox：收件改为自动注入。
- SendMessage 新增 request_id、approve 两个字段，仅关停回应使用。

## 7. 常量与上限

| 名称 | 位置 | 值 | 含义 |
| --- | --- | --- | --- |
| TEAMMATE_MAX_ROUNDS | runtime/teammate.py | 12 | 一个工作周期的 ReAct 轮次上限 |
| TEAMMATE_MAX_CYCLES_PER_ACTIVATION | runtime/teammate.py | 5 | 一次激活最多连续的工作周期，到达后还有未读时交给后继激活 |
| INBOX_CLAIM_LIMIT、INBOX_CLAIM_MAX_CHARS | team/service.py | 20、20000 | 每个轮次边界至多认领的收件条数与正文字数 |
| TEAMMATE_MAX_AUTONOMOUS_CYCLES | team/service.py | 8 | 没收到 lead 消息时最多连续完成的周期，到达后只被 lead 唤醒 |
| AGENTOS_TEAM_MAX_AUTO_TURNS | core/config.py | 5 | 自上次用户发言以来 lead 自动回合的上限，到上限后队友消息停放，0 表示不自动触发 |

## 8. 已知边界

- 队友激活没有单独的取消接口：要停下某个队友，由 lead 发关停请求；进程关闭只交还租约，激活由其他进程或重启后按阶段续跑。
- 队友并发不设上限，成本随队友人数线性增长；派生多少个由 lead 决定。
- 用户发言撞上执行中的回合时注入它；发言越过了回合的最后一个轮次边界的，由终态脚本建的后继回合处理，
  发消息接口的流先发 input_queued、跟随到当前回合结束，再推 run_switched 切到认领它的后继回合跟随到结束。
