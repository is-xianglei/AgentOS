# Team 邮箱机制设计

参考 learn-claude-code 的 s09（团队邮箱）与 s10（关停握手），把 Team 从「lead 回合收尾时顺序单步唤醒队友」
改为邮箱机制：持久命名队友各自独立运行 Agent 循环（派生 → 工作 → 空闲 → 工作 → … → 关停），
成员之间经只追加的收件箱通信，lead 每轮开始前排空自己的收件箱。
可复用 Team（在工作区预先定义队友名单，新建会话时选用）见 docs/team-definition-design.md。

## 1. 范围与拍板

- 做 s09 全部能力，加持久化的 s10 关停握手；计划审批不做，`plan_approval_response` 仍只是普通消息类型。
- lead 回合结束后收到队友消息：自动起一个系统回合（方案 B），没有用户输入时连续自动回合有上限。
- 用户发言撞上执行中的自动回合：按用户取消中断它（保存半截回答），再开始用户回合。

## 2. 现状问题

- `runtime/agent.py` 的 `_wake_team_members` 在 lead 回合收尾时逐个调用 `run_teammate`，本质是顺序编排。
- 消息不唤醒任何人；lead 不自动收件，只能调 `ReadInbox`；队友事件挂在 lead 回合的事件流上。
- `read_inbox` 先标已读、最后才写回历史，崩溃丢消息；`_settle_member_status` 先 peek 再写状态，
  中间到达的消息会让队友停在 idle；读未读与标已读之间无锁，并发时重复消费。

## 3. 数据模型（迁移 0035_team_mailbox）

- 新表 team_activations：队友的一次激活，相当于队友的「回合」。
  id UUID、session_id、member_id、status（running / completed / failed / interrupted）、lease_owner、
  lease_expires_at、last_event_offset、finished_at、error_message。租约过期的部分索引供回收扫描。
- team_members：新增 activation_id（当前激活，SET NULL）、autonomous_cycles（自上次收到 lead 消息以来
  完成的工作周期数）；status 收敛为 working / idle / shutdown 并加 CheckConstraint。
  working 表示有待处理的工作，idle 表示空闲等消息，shutdown 表示已关停。
- team_messages：删除 consumer_instance_id；新增 request_id（关联 team_requests）；新增未读部分索引
  `(session_id, recipient) WHERE read_at IS NULL`。类型：message、broadcast、shutdown_request、
  shutdown_response、plan_approval_response、idle_notification。
- 新表 team_requests：关停握手。id UUID 即 request_id、session_id、kind（shutdown）、requester、target、
  status（pending / approved / rejected）、reason、response、responded_at。
- session_turns：新增 origin（user / team），team 表示由队友消息自动触发的 lead 回合。
- sessions：新增 auto_turns_since_user，自动回合计数，用户发言时清零。
- 删除配置 AGENTOS_TEAM_TASK_DEBUG_ISOLATION 与 team/isolation.py；新增 AGENTOS_TEAM_MAX_AUTO_TURNS（默认 5）。

## 4. 执行模型

### 4.1 激活复用后台执行

`runtime/execution.py` 的租约、心跳、offset 预留、run_end、进程内注册表、进程关闭对租约存储（RunLeases）泛化：
lead 回合用 TurnLeases（session_turns），队友激活用 ActivationLeases（team_activations，经 TeamService）。
激活的事件写在它自己的 run 事件流（key 为 activation_id），前端经
`GET /api/teams/activations/{activation_id}/subscription?session_id=` 订阅，快照续播语义与轮次订阅相同。
激活的运行边界（TeammateLaunch）在激活开始时由 `AgentRuntime.teammate_launch` 按会话当前的 lead 配置算出：
工具名单与 Skill 白名单继承 lead，作用域工具（MCP）按成员规格继承，记忆继承会话最近一轮 lead 回合冻结的正文；
极速模式解析失败，按激活失败收尾。进程关闭开始后（`stop_accepting_executions`）不再启动新执行。

### 4.2 单实例与唤醒

- 认领：锁成员行，status=working 且没有执行中的激活（activation_id 为空，或该激活已不是 running，
  或租约已过期）时，新建激活并写 activation_id。命中才启动后台执行。
- 投递：`TeamService.send_message` 同一事务里 INSERT 消息，收件人是 idle 的队友时条件 UPDATE 成 working。
  提交之后交给后台任务 `kick` 本会话：认领所有 working 且没有执行中激活的队友；收件人是 lead 时 `kick_lead`。
  团队工具不等唤醒完成就返回：调用方（lead 回合、队友工作周期）开着长事务，同步等唤醒会等到自己头上
  （见 docs/team-wake-lead-deadlock.md）。后台唤醒登记在进程内，关停时限时等完，超时取消，由兜底补上。
- 转空闲（防丢失唤醒）：锁成员行，仍有未读就继续干活；没有才置 idle、激活置 completed，同一事务提交。
  发送方在此之前提交的消息一定被看到；在此之后提交的消息会把成员改回 working，
  发送方随后的认领因激活已不是 running 而成功。
- 兜底：`run_reaper_loop` 每轮之后执行 `TeamRuntime.sweep()`：回收租约过期的激活（置 interrupted，
  成员保持 working），认领 working 且无执行中激活的队友，对有未读且空闲的 lead 会话 `kick_lead`。

### 4.3 一次激活

循环若干个工作周期，每个周期：
1. 读 history（空则用 prompt 起首条），补身份块；
2. 认领收件箱：`SELECT … FOR UPDATE SKIP LOCKED` 取未读、标已读、格式化后追加为 user 消息；
   收到 lead 的消息时 autonomous_cycles 清零；
3. ReAct（上限 TEAMMATE_MAX_ROUNDS），每轮开始照旧认领任务，第 2 轮起再排空一次收件箱；
4. 写回 history、已读标记、autonomous_cycles，同一事务提交（至少一次投递）；
5. 成员已关停（握手批准）则退出；否则尝试转空闲，转成功时给 lead 发 idle_notification（本周期最终答复）。

autonomous_cycles 达到 TEAMMATE_MAX_AUTONOMOUS_CYCLES 时直接转空闲并在通知里说明等待 lead 指示，
防止队友之间互相对话无限循环；单次激活最多 TEAMMATE_MAX_CYCLES_PER_ACTIVATION 个周期，到达后结束激活、
成员保持 working，交给扫描器续跑。激活失败时成员置 idle，给 lead 发失败通知，不自动重试。
进程关闭中断的激活置 interrupted，本周期未提交的工作回滚，消息重回未读，由其他进程或重启后续跑。

### 4.4 lead 收件与自动回合

- `LeadLoopPolicy.before_round` 经 LeadInbox 端口排空 lead 收件箱，合并为一条 `<team-inbox>` user 消息随回合落库，
  标已读随回合提交；回合被取消或失败回滚时消息重回未读。极速模式不收件。
- lead 回合完成并提交后调用 `kick_lead`，覆盖回合最后一轮之后才到达的消息。
- `kick_lead`：不等锁地锁会话行（`FOR NO KEY UPDATE SKIP LOCKED`），行被别的事务锁着就放弃：有人正在改会话状态，
  是 lead 回合收尾的话它提交后会再调一次 `kick_lead`，其余（取消、用户发言等）由兜底补上。
  会话 idle、未绑定 Workflow、非极速、有未读、auto_turns_since_user 未达上限时，
  把未读排空成起始 user 消息，建 origin=team 的回合，计数加一，提交后启动后台执行，并写会话团队流。
  到达上限后消息留在收件箱，等用户下一次发言时由 before_round 注入。
- 用户发言时若有执行中的 origin=team 回合，先按用户取消中断它（半截回答保存、未提交的收件重回未读），再走正常准入。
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
   请求改 approved / rejected，回发给发起方；批准时成员同一事务置 shutdown，激活在本轮结束后退出；
3. 发给已关停成员的消息被拒绝；TeamSpawn 同名成员会复活它（working，新任务作为 lead 消息投递）。

## 6. 工具与端口

- TeamCreate、TeamSpawn、SendMessage 的写入经 `TeamMailbox` 端口（harness/app/ports.py，实现是
  runtime/team.py 的 TeamRuntime，组装根 `Harness.team_mailbox`）在独立短事务里提交，提交后才唤醒收件人；
  不走调用方回合的长事务，否则收件人看不到消息，回合内对收件人成员行的锁也会一直挂着。
  唤醒交给后台任务，工具不等它完成。
- lead 收件经 `LeadInbox` 端口（实现 TeamLeadInbox，组装根 `Harness.lead_inbox`），已读标记随回合事务提交。
- 删除 ReadInbox：收件改为自动注入。TeamList、ListMessages 只读，照旧用回合的数据库会话。
- SendMessage 新增 request_id、approve 两个字段，仅关停回应使用。

## 7. 常量与上限

| 名称 | 位置 | 值 | 含义 |
| --- | --- | --- | --- |
| TEAMMATE_MAX_ROUNDS | runtime/subagent.py | 12 | 一个工作周期的 ReAct 轮次上限 |
| TEAMMATE_MAX_CYCLES_PER_ACTIVATION | runtime/subagent.py | 5 | 一次激活最多连续的工作周期，到达后交给下一次激活 |
| TEAMMATE_MAX_AUTONOMOUS_CYCLES | team/service.py | 8 | 没收到 lead 消息时最多连续完成的周期，到达后只被 lead 唤醒 |
| AGENTOS_TEAM_MAX_AUTO_TURNS | core/config.py | 5 | 没有用户发言时 lead 自动回合的上限，0 表示不自动触发 |

## 8. 已知边界

- 队友激活没有单独的取消接口：要停下某个队友，由 lead 发关停请求；进程关闭会中断激活，未提交的周期重做。
- 队友并发不设上限，成本随队友人数线性增长；派生多少个由 lead 决定。
- 用户发言抢占自动回合时，若恰好在中断与准入之间又起了一个自动回合（周期兜底或队友通知触发），
  用户这次发言会得到 409，重发即可。
- `kick_lead` 因会话行被锁而放弃、且锁持有者不是 lead 回合收尾（如取消把会话改回 idle）时，
  自动回合要等下一轮兜底（`AGENTOS_RUN_REAPER_INTERVAL_SECONDS`，默认 15 秒）才起。
