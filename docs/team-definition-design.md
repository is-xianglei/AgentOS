# 可复用 Team 设计

用户在工作区里创建 Team，指定成员名单（每个成员是一个自建 Agent，带成员名和角色说明）；
新建会话时选 Team，会话的主 Agent 担任 lead，经邮箱机制（docs/team-mailbox-design.md）给名单成员分派任务。

## 1. 拍板项

- 新建会话时选 Team：发消息接口传 `team_definition_id`，与 `agent_id`、`workflow_id` 互斥；已有会话不能切换。
- lead 是会话的默认主 Agent，Team 只定义队友名单。
- 绑定 Team 的会话禁用 TeamCreate、TeamSpawn，成员只能是名单里的人；Agent 工具与可委派目录保留。
- 同一个自建 Agent 可以用不同成员名在一个 Team 里出现多次，成员名在 Team 内唯一。
- 名单成员被关停后，lead 给它发普通消息即复活（改回 working），仍只限名单内。
- 自建 Agent 当队友时自动补协作工具：SendMessage、TeamList、ListMessages、TaskGet、TaskList、TaskUpdate。
- Team 会话禁用极速模式（队友激活在极速模式下解析失败）。极速模式已删除（迁移 0044），此条不再适用。

## 2. 命名

- 资源叫「Team 定义」：表 `team_definitions`、`team_definition_members`，业务包 `team_definition/`，
  接口前缀 `/api/team-definitions`，会话字段 `team_definition_id`。
- 现有 `teams` / `team_members` 是会话 1:1 的运行时团队，`/api/teams` 下是带 `session_id` 的运行时接口，二者不混用。
- 定义是工作区级配置，依赖 agent 与 workspace 域；运行时团队是会话的子表，分包符合「操作哪张表就归哪个域」。

## 3. 数据模型（迁移 0036_team_definitions）

- team_definitions：id、workspace_id（CASCADE，索引）、name String(128)、description Text 可空、
  is_enabled（索引）、created_by_user_id（RESTRICT）。部分唯一索引 `(workspace_id, name) WHERE is_deleted=false`。
- team_definition_members：id、definition_id（CASCADE）、agent_id（RESTRICT，与 workflow_agents 一致）、
  name String(120)、role String(120)、sort_order Int 默认 0。部分唯一索引 `(definition_id, name) WHERE is_deleted=false`；
  CHECK `name NOT IN ('lead', '*')`。成员整体替换：软删旧行、插入新行。
- sessions：新增 team_definition_id（SET NULL，索引）；
  CHECK `team_definition_id IS NULL OR (agent_id IS NULL AND workflow_id IS NULL)`。
- team_members：新增 agent_id（SET NULL，索引）；CHECK `agent_id IS NULL OR agent_type IS NULL`。
- teams 不加列：预建时 creator_type='user'，team_name 取定义名。新模型登记到 database/registry.py。

## 4. 接口

`/api/team-definitions`：`POST ""`、`GET ""`（keyword、is_enabled、limit、offset）、`GET /{id}`、`PATCH /{id}`、
`DELETE /{id}`。权限（写操作要求工作区 owner/admin，读只要求活跃成员）、工作区隔离、同名 409、更新加行锁、
软删除语义均与 Workflow 一致。

- 创建：`name`（1～128，去首尾空格）、`description`、`is_enabled`（默认 true）、`members`（至少 1 个）。
- 成员：`agent_id`（>0，经 AgentDefinitionService 校验属于本工作区）、`name`（1～120，去首尾空格，
  不能是 lead 或 `*`，Team 内唯一，重复 422）、`role`（1～120）、`sort_order`（≥0）。
- PATCH：至少改一个字段、不能显式传 null，members 整体替换。
- 响应：id、workspace_id、name、description、is_enabled、created_by_user_id、members、created_at、updated_at；
  members 每项 `{agent_id, agent_name, name, role, sort_order}`，Agent 被软删后 agent_name 为空。
- 列表 `{items, total, limit, offset}`；删除 `{deleted}`。

会话侧：`SessionSendMessageRequest` 加 `team_definition_id`；`SessionResponse` 加 `team_definition_id`；
`TeamMemberResponse` 加 `agent_id`。

## 5. 运行时

### 5.1 准入与预建

- `AgentRuntime.start` 处理新会话且带 team_definition_id 时：先经 `TeamDefinitionService.require_launch_roster`
  取名单（定义不存在 404、已停用 409、任一成员 Agent 不可运行时报错并带成员名），再 `prepare_for_message`，
  再 `TeamService.seed_roster` 建运行时团队与 N 个 idle 成员（agent_id 有值、agent_type 与 prompt 为空），
  均在准入事务里，失败整体回滚，不留空会话。
- 编排放在运行时而不放进 SessionService：session 域反向依赖 team_definition 会形成导入环。
- 预建成员是 idle、lead 收件箱为空，周期兜底不会认领它们，也不会起自动回合；lead 用 SendMessage 分派后才激活。
- 名单在建会话时快照进 team_members：之后修改或停用 Team 定义不影响已有会话。

### 5.2 自建 Agent 队友

- `teammate_launch` 按成员的 agent_id 解析：经 Agent 运行配置构造队友规格，工具为 Agent 白名单并上协作工具，
  Skill 白名单取 Agent 绑定，MCP 按 Agent 绑定再收窄到 lead 名单（与委派自建 Agent 一致），模型按 Agent 配置。
- Agent 被修改：下次激活生效。Agent 被停用或软删：激活按现有失败路径收尾，成员转 idle，lead 收到「[运行失败]」通知。
- 预建成员没有初始任务：历史为空且 prompt 为空时不生成空 user 消息，首个周期只有身份块与收件内容。
- 内置类型队友（agent_id 为空）维持现状。

### 5.3 lead 的上下文与工具

- Team 会话本回合工具去掉 TeamCreate、TeamSpawn；按名查策略的全集不裁。
- 名单经系统提示注入：在可委派目录之后、会话指令之前加一段名单（成员名与角色），说明给名单成员分派任务用 SendMessage。
  名单取自会话的 team_members，整个会话不变，命中缓存前缀，也不会被上下文压缩摘要掉。不渲染成员状态。
- `TeamService.spawn_member` 对 Team 会话拒绝，作为工具裁剪之外的第二道防线。
- Team 会话里 lead 发 type=message 给已关停的名单成员：成员改回 working 并唤醒；队友发给已关停成员仍拒绝。

### 5.4 各类会话的边界

| 会话 | lead 循环 | TeamCreate / TeamSpawn | 队友来源 |
| --- | --- | --- | --- |
| 普通会话 | 有 | 有 | lead 派生的内置类型 |
| Team 会话 | 有 | 无 | 名单里的自建 Agent |
| 绑定 Agent 的会话 | 有 | 无（Agent 白名单本来不含） | 无 |
| Workflow 会话 | 无 | 无 | 无 |

自动回合、收件、关停握手、周期兜底全部复用邮箱机制。

## 6. 已知边界

- Team 不上架市场（市场只有 agent、skill 两类）。
- 会话创建后不能绑定或解绑 Team，名单不随定义变化。
- 队友按 teammate 档位裁决工具，没有审批通道：需要审批的工具调用直接拒绝，与内置类型队友相同。
- 运行时团队名最长 120，Team 名超出部分在预建时截断。
