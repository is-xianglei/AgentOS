# AgentOS

AgentOS 是一个 Agent 会话运行的后端基座（Python 3.14 + FastAPI + PostgreSQL）。它负责多租户工作区下的会话、
消息历史与 SSE 流式返回，Agent 的 ReAct 循环、工具调用与人工审批，子代理、队友与 Workflow 编排，
上下文压缩与长期记忆，并同时支持 Anthropic 和 OpenAI 两家模型。

## 架构概览

Agent 核心在 `harness/` 内按「领域层 / 应用层 / 适配层 + 组装根」分层，依赖方向为 adapters → app → domain；
其余业务按 feature 包组织。设计、分层规则与扩展点见 [docs/agent-architecture.md](docs/agent-architecture.md)。

```text
harness/
├── domain/        领域层：消息、Context、Tool、审核结论、角色与提示文案；纯逻辑，不做 I/O
├── app/           应用层：端口（ports.py 等）、ReAct 循环（loop.py）、AgentService、ToolSet、上下文压缩
├── adapters/      适配层：端口的实现，包括模型客户端、内置工具、审核规则链、内置记忆
└── bootstrap.py   组装根：唯一实例化适配器的地方，把实现装配进运行时
runtime/           运行时编排：主循环策略、子代理与队友、Workflow、后台执行、租约与回收；只认端口
session/ memory/ skill/ user/ team/ task/ ...   业务域：models / schemas / repository / service / api
core/              配置、统一错误、事件类型、事件流与 SSE
api/               路由汇总（router.py）与依赖注入（deps.py）
database/          ORM 基类与实体登记（registry.py）；迁移在 alembic/
```

## 数据库 Schema

从 `0066_business_schemas` 起，固定业务表按下面的职责划分，原有表名保持不变。

| Schema | 范围 |
|---|---|
| `organization` | 用户、工作区、成员、部门和群组 |
| `permission` | 角色、授权关系和工具权限规则 |
| `agent` | Agent、团队与工作流定义，模型、工具、技能和 MCP 配置 |
| `runtime` | 会话、消息、轮次、记忆快照、事件序号、团队运行、任务、附件、交互和沙箱 |
| `memory` | 跨会话记忆空间、条目、修订、来源和后台任务 |
| `dataset` | 数据集元数据、版本、变更、审核、分享和导入迁移任务 |
| `pipeline` | 流水线、发布、脚本、文件资产、数据任务与运行记录 |
| `ontology` | 本体建模、探索、实例、动作、哨兵和通知 |
| `application` | 应用、草稿、构建、制品、版本和运行状态 |
| `market` | 市场条目、版本与安装记录 |

迁移表保留在 `public`，动态数据集物理表保留在 `lake`。ORM 的 `__table_args__` 声明
`schema`，外键和原生 SQL 写全限定名，例如 `runtime.sessions` 引用 `organization.users.id`。
Alembic 仅自动比对受管业务 schema，跳过由迁移单独维护的 `runtime.run_event_offsets`。

升级或降级前暂停旧版 API 和后台进程，避免迁表时锁等待或旧代码访问已移动的表。
升级用 `uv run alembic upgrade head`，从 0066 回退用 `uv run alembic downgrade 0065_workspace_rbac`。
迁移会新建上述十个 schema，遇到同名 schema 会中止。应用与迁移分角色部署时，
需为应用角色配置对应 schema 的 `USAGE` 权限，再启动配套版本的进程。

## 启动

依赖用 uv 管理。首次启动前把 `.env.example` 复制为 `.env` 并填写，再执行迁移：

```bash
uv sync
uv run alembic upgrade head
uv run uvicorn main:app --reload
```

`.env` 里的关键配置项：

- `AGENTOS_DATABASE_URL`：PostgreSQL 连接地址。
- `AGENTOS_TEST_DATABASE_URL`：pytest 专用库，必须与开发库不同（见「测试」）。
- `AGENTOS_DB_*`：连接池与数据库时限（等连接、等锁、单条语句、事务内空闲、事务总时长），经建连参数对每条连接生效，
  不改数据库角色或库级设置；连接池溢出条数按 `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS` 推导。
  事务模式的连接池（如 Supabase pooler）可能不转发建连参数，接入时用 `SHOW lock_timeout` 等核对。
- `AGENTOS_STORAGE_NAMESPACE`：同一部署的 API 和后台进程共用；不同部署使用不同名称。
- `AGENTOS_REDIS_URL`：运行与团队事件、MCP 临时授权、记忆清理协调和本体缓存。启动时自检。
  `AGENTOS_DISABLE_REDIS_EVENTS=true` 时前三者改用进程内后端，本体缓存关闭，仅用于单进程调试。
- `AGENTOS_MINIO_BUCKET`：每套部署共用一个桶，默认 `agentos-<namespace>-objects`，
  保存附件、导入原件、试运行结果和流水线文件。
- `AGENTOS_JWT_SECRET_KEY`：签发访问令牌的密钥。
- `AGENTOS_LLM_PROVIDER`（anthropic / openai），以及对应的 `AGENTOS_ANTHROPIC_BASE_URL`、
  `AGENTOS_ANTHROPIC_API_KEY`、`AGENTOS_ANTHROPIC_MODEL` 或 `AGENTOS_OPENAI_BASE_URL`、
  `AGENTOS_OPENAI_API_KEY`、`AGENTOS_OPENAI_MODEL`。工作区里配置了模型时优先用工作区的，这组配置只作回退。
  Anthropic 的 base_url 不带 `/v1`，OpenAI 的必须带 `/v1`。
- `AGENTOS_TEAM_MAX_AUTO_TURNS`：用户没有发言时，队友消息最多连续触发几个 lead 自动回合，默认 5，0 表示不自动触发。

**查存储用途：** `uv run python -m core.storage_catalog` 列出本部署的键和目录；在命令后加一个
Redis key、桶名、目录（以 `/` 结尾）或对象路径可查单项。内容、保留规则和读写入口见
[Redis 与 MinIO 存储字典](docs/storage-conventions.md)。

团队（Team）是邮箱机制：lead 用 TeamSpawn 派生的队友在各自的后台执行（激活）里独立工作，
成员之间用 SendMessage 往收件箱投递，收件人被唤醒后自动收件；队友做完转空闲并把结论发给 lead，
lead 空闲时会被这条消息触发一个自动回合。设计见 `docs/team-mailbox-design.md`。
也可以在工作区里预先定义 Team（`/api/team-definitions`，成员是带成员名和角色的自建 Agent），新建会话时选用：
会话的主 Agent 担任 lead，名单成员预先就位，lead 用 SendMessage 给它们分派任务。设计见 `docs/team-definition-design.md`。

记忆的抽取、整理（dream）与保留清理由 Memory Worker 执行，它随 API 进程的 lifespan 启动，不需要单独起进程。
多进程或多实例部署时每个进程各跑一个：Job 用 `SKIP LOCKED` 加租约认领，不会重复执行；
保留清理执行前先抢 Redis 周期锁，每个周期全集群只跑一次。
接口文档在 `/docs`。

## 发送消息

接口需要 Bearer 令牌，令牌里带着当前工作区。先注册（`POST /api/auth/register`，字段 email、username、
password），再登录取令牌：

```bash
TOKEN=$(curl -s -X POST http://127.0.0.1:8000/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"<邮箱>","password":"<密码>"}' | jq -r .access_token)
```

不带 `session_id` 发送第一条消息时会自动创建会话，标题取自首条消息：

```bash
curl -N -X POST http://127.0.0.1:8000/api/sessions/messages \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"content":"你好"}'
```

继续已有会话时，在请求体里带上 `session_id`：

```bash
curl -N -X POST http://127.0.0.1:8000/api/sessions/messages \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"session_id":1,"content":"继续刚才的话题"}'
```

请求体还支持 `agent_id`、`workflow_id` 或 `team_definition_id`（三选一，会话建立后不能切换）、
`model_provider_id` 和 `thinking_effort`（fast / low / medium / high / xhigh / max），
Schema 见 `session/schemas.py` 的 `SessionSendMessageRequest`。

会话有执行中（含等待人工交互、排队待执行）的轮次时再发消息不会被拒绝：发言排进该轮次，在它的下一个轮次边界入史；
越过最后一个边界的由轮次结束时自动建的后继轮次处理。此时流的第一帧是 `input_queued`（带 `turn_id` 与 `input_id`），
随后按订阅接口的语义跟随该轮次（`run_snapshot` → 后续事件 → `run_end`）；该轮次以终态结束而发言由后继轮次认领时，
流接着推一帧 `run_switched`（带新的 `turn_id`、`previous_turn_id` 与 `input_id`），再按同样的语义跟随后继轮次，
直到认领这条发言的轮次结束。轮次挂起等待人工交互（`run_end` 的 `status` 为 awaiting_interaction）时流照常结束，
排队的发言在决定之后由同一轮次认领，由决定接口的流跟随。要中止当前轮次用取消接口，排队的发言照常处理。

### SSE 事件

每帧是一行 `data: <JSON>`，事件类型放在 `type` 字段；长时间没有事件时会发 `: heartbeat` 注释行保活。
事件定义在 `core/events.py`，产出者归属规则见 `docs/stream-attribution-design.md`：

| 类别 | type | 说明 |
|---|---|---|
| 执行边界（RunEvent） | `run_started`、`run_end` | 新运行以带 `turn_id` 的 `run_started` 开始；发言注入已有轮次时先收到 `input_queued`，切到认领该发言的后继轮次时收到 `run_switched`。`run_end` 的 `status` 取 completed / awaiting_interaction / failed / interrupted / needs_attention。 |
| 会话级（RuntimeEvent） | `session_ready`、`task_snapshot` | 会话元信息；任务全量快照 |
| 产出者事件（StreamEvent，`EventType`） | `turn_start`、`turn_end`、`block_start`、`block_stop`、`thinking_delta`、`text_delta`、`tool_use`、`tool_result`、`interaction_request`、`error`、`workflow_progress`、`context_usage` | 带 `session_id`、`sequence`；主线帧（主 Agent、Workflow 编排者、队友激活流）不带归属，子运行帧（子代理、Workflow 成员）的 `type` 为 `subagent_event`，原事件名放在 `sub_type` |

```text
data: {"type":"text_delta","session_id":1,"sequence":5,"block":{"index":0},"text":"你好"}
data: {"type":"subagent_event","sub_type":"text_delta","session_id":1,"sequence":9,"parent_id":"toolu_01A","sub_run_id":"run-31","agent_id":null,"agent_name":"Explore","block":{"index":0},"text":"共 12 处"}
```

- 子运行帧在 `sequence` 之后带 `parent_id`（Agent 子代理为父调用 `tool_use` 的 `tool.id`，Workflow 成员为 `member:{agent_id}`）、
  `sub_run_id`（`run-{子运行记录ID}`，与 `GET /api/teams/subagent-runs` 的 `sub_run_id` 同源）、`agent_id`（内置子代理为 null）与
  `agent_name`（显示名），再平铺与主线同名事件相同的载荷；`sub_type` 为 turn_start 时另带 `task`（子运行收到的完整 prompt）。
  子运行不产出 `interaction_request`、`workflow_progress` 或 `context_usage`。
- `workflow_progress` 只出现在 Workflow 会话里：`progress.phase` 取 member / routing / merging，
  `progress.status` 取 running / done / failed；member 阶段带 `agent_id` 与 `member_id`（即该成员子运行帧的 `parent_id`），
  用来把子运行挂到工作流图的成员节点。
- `interaction_request` 表示本轮挂起、等待人工答复，此时 `run_end` 的 status 为 awaiting_interaction。

主 Agent 将 `context_usage` 追加到会话现有的 SSE 流。每帧用 `session_id` 和 `sequence` 定位，
`context_window` 是最近一次模型调用的完整快照。工具执行后的下一次调用会生成新的快照，前端按序覆盖显示。
断线重连可从 `run_snapshot.state.context_usage` 恢复，`state.context_usage_sequence` 是该快照的原始序号。
空闲时也可订阅最近一轮，事件流过期后等下一次模型调用再更新用量。

```json
{
  "type": "context_usage",
  "session_id": 13661,
  "sequence": 17,
  "context_window": {
    "model_id": "example-model",
    "capacity_tokens": 200000,
    "capacity_source": "endpoint_config",
    "input_tokens": 175600,
    "output_tokens_so_far": 120,
    "total_tokens": 175720,
    "is_estimated": false,
    "phase": "completed",
    "categories": [
      {"key": "system_prompt", "tokens": 4200, "is_estimated": true},
      {"key": "tools", "tokens": 12800, "is_estimated": true},
      {"key": "skills", "tokens": 6100, "is_estimated": true},
      {"key": "mcp", "tokens": 40000, "is_estimated": true},
      {"key": "conversation", "tokens": 108720, "is_estimated": true},
      {"key": "memory", "tokens": 3900, "is_estimated": true}
    ],
    "updated_at": "2026-12-12T03:00:00+00:00"
  }
}
```

- `phase` 随调用从 `assembling` 进入 `generating`，随后进入 `tool_running` 或 `completed`。
  `total_tokens` 是输入加已取得的输出量。数值未知时为 `null`，只取得输入时显示输入作为当前已知用量。
  生成结束以模型返回的 `usage` 校准。窗口剩余量可用 `max(0, capacity_tokens - total_tokens)`，任一值未知时显示暂无数据。
- 容量优先取模型端点配置 `extra_config.context_length`，来源为 `endpoint_config`。OpenAI 官方端点按型号文档
  给出 `official_docs`，Anthropic 官方接口通过 Models API 的 `max_input_tokens` 给出 `official_api`。
  兼容端点从自身模型元数据提供 `endpoint_metadata`。无法确认时容量及来源为 `null`。
- `skills` 统计本次注入的 Skill 目录，`mcp` 统计本次发送的 MCP 工具名称、说明和入参定义。`tools` 统计其他工具定义，
  `memory` 统计记忆目录和召回内容。工具返回、读取进历史的 Skill 正文和附件内容计入 `conversation`。
- 分项通过供应商计数接口比较请求片段得到，始终标记为估算，合计等于 `total_tokens`。
  `categories: []` 表示没有可靠的分项数据，例如网关未实现计数接口。此时可展示总量和容量，分项显示暂无数据。

相关接口：

- `GET /api/sessions/{session_id}/active-turn`：查询最新轮次和执行状态（含队友消息触发的自动回合）。
- `GET /api/sessions/{session_id}/turns/{turn_id}/subscription`：断线重连。先发一帧 `run_snapshot`，再接着推送后续事件。
- `POST /api/sessions/{session_id}/turns/{turn_id}/cancel`：取消执行中或排队待执行的轮次；已排队的发言不受影响，由后继轮次处理。
- `POST /api/interactions/sessions/{session_id}/requests/{request_id}/resolve`：提交人工交互的决定。决定记下即返回，
  请求里不执行工具；本进程接着执行，流从新的 `run_started` 跟随到它的 `run_end`。
  同一决定重复提交只生效一次（返回现状），不同决定 409；已决定、还没执行的轮次可以用取消接口停止。
- `GET /api/teams/stream?session_id=`：会话团队通知流，推送 `team_activation`（队友开始一次激活，带
  `activation_id`）与 `team_lead_turn`（队友消息触发的 lead 自动回合，带 `turn_id`），每帧带 `cursor`，
  重连时用 `after` 续订。只推通知，正文从对应的事件流订阅。
- `GET /api/teams/activations?session_id=`：最近的队友激活；
  `GET /api/teams/activations/{activation_id}/subscription?session_id=`：订阅某次激活的事件流，语义与轮次订阅相同。
- `POST/GET /api/team-definitions`、`GET/PATCH/DELETE /api/team-definitions/{definition_id}`：工作区的 Team 定义
  （写操作要求工作区 owner/admin），与 `/api/teams` 下按会话的运行时团队接口不是一回事。

客户端断开只会停止推送，后台执行不受影响。

## 测试

```bash
uv run pytest
```

测试只连 `AGENTOS_TEST_DATABASE_URL` 指向的专用库：`tests/conftest.py` 在任何模块建引擎之前把数据库连接换成它，
测试会话开始时迁移到 head；没配置或与开发库是同一个库时拒绝启动。调度器会认领库里排队与租约过期的运行，
测试与开着的开发后端共用一个库时，后端会去跑测试建的会话。PostgreSQL、Redis 集成测试（`tests/test_*_pg.py` 等）
连不上时自动跳过。

- 黄金测试：八份 `tests/test_*_golden.py` 用 `tests/fixtures/*_golden.py` 里的期望字面量逐项比对对外行为
  （含字典键序），字面量取自重构前代码的实际产出。分别固化发给模型的请求（model_request）、
  工具描述（tool_spec）、审核结果（tool_review）、记忆接入（memory_port）、角色上下文（role_context）、
  循环事件与落库（react_loop）、HTTP 入口（agent_service），以及 MCP 工具发给模型的 tools、
  审批推导与结果转换（mcp_tool，`tests/test_mcp_tool_golden.py`）。改这些行为时要先说明原因，
  并重新生成字面量，不允许手改。
- 分层静态检查：`tests/test_import_isolation.py` 用 AST 检查导入关系，例如 runtime、app、domain
  不得导入 adapters，runtime 和 app 不得导入 Repository，领域层不得读取 cwd、日期等进程状态；
  还会逐个起子进程导入全部模块，防止加载期出现循环导入。

## MCP

AgentOS 作为 MCP 客户端，按工作区接入远程 MCP server（只支持 Streamable HTTP）。

- 开关：`AGENTOS_MCP_ENABLED`（默认 true）。关闭时回合不加载任何 MCP 工具，管理接口返回 403。
  其余超时与上限见 `.env.example` 的 MCP 段。
- 管理接口前缀 `/api/mcp`：`GET/POST /servers`、`GET/PUT/DELETE /servers/{id}`、
  `POST /servers/{id}/probe`（重新探测，成功后本实例下一回合即用新清单）、`GET /servers/{id}/tools`。
  新建时先探测，探测成功才写库。
- 共享 server（`visibility=workspace`）由工作区 owner / admin 配置，成员都能用；私有 server
  （`visibility=private`）由成员自己配置，只出现在本人的回合里，别人看不到，地址必须是公网地址。
- 工具名为 `mcp__{server_key}__{tool}`，排在内置工具之后。审批按 server 的 `approval_mode`
  （默认每次审批）；MCP 工具审批时不能改参数，「始终允许」选全局作用域要求 owner / admin。
- 谁能用 MCP 工具：默认 Agent 加载工作区全部已启用的共享 server 和本人的私有 server；
  自建 Agent 只加载经 `PUT /api/agents/{id}/mcp-servers` 绑定的共享 server（可带工具白名单，
  私有 server 不能绑定）；委派取被委派 Agent 的绑定与父回合可见工具的交集；general-purpose
  子代理和队友继承父回合可见的 MCP 工具，Explore、Plan、verification 不带；Workflow 成员各按
  自己的绑定加载。Plan 模式下不可用。删除 server 时同时解除全部 Agent 绑定。
- OAuth（`auth_type=oauth`）：按用户授权，凭证归个人。管理员新建时只校验 server 的受保护资源元数据与授权服务器元数据能被发现，
  不需要 token；之后每个成员各自授权（私有 server 只有 owner 本人能授权）：
  1. `POST /api/mcp/servers/{id}/oauth/authorize` 返回 `authorization_url`，前端把浏览器带过去；
  2. 授权服务器回跳到前端路由 `{AGENTOS_PUBLIC_BASE_URL}/mcp/oauth/callback?state=…&code=…&iss=…`。**这个回跳页需要前端实现**：
     取下 `state`、`code`、`iss`，带着当前登录用户的 Bearer 调 `POST /api/mcp/oauth/complete`（body 为 `{state, code, iss}`，没有 `iss` 就不传）；
     state 10 分钟内有效、只能用一次，且必须是同一用户发起的；
  3. 撤销自己的授权：`DELETE /api/mcp/servers/{id}/oauth`，之后可以重新授权。

  `GET /api/mcp/servers` 的每个 OAuth server 带 `oauth.status`（`authorized` / `unauthorized` / `expired`）和 scope，不回显 token。
  回合里没有有效授权的 server 不提供工具，并通过 `tool_sources` 事件推一条 `kind=auth_required` 的 fault（带 `server_id`），前端据此引导授权；
  调用中授权失效时工具返回「需要重新授权 MCP server {key}」。token 在后台按需刷新（提前量见 `AGENTOS_MCP_OAUTH_REFRESH_SKEW_SECONDS`）。
  配置：`AGENTOS_PUBLIC_BASE_URL` 是前端的对外地址，用到 OAuth 时必填；授权进行中的状态存在 Redis（`AGENTOS_DISABLE_REDIS_EVENTS=true`
  时退回进程内，只适合单进程调试）。授权服务器支持客户端元数据文档（CIMD）时，`client_id` 是
  `{AGENTOS_PUBLIC_BASE_URL}/api/mcp/oauth/client-metadata.json`，部署时前端域名需要把 `/api` 代理到后端；否则走动态注册。

## 扩展

- **接入新的作用域工具来源**：实现 `harness/app/ports.py` 的 `ScopedToolProvider`，按工作区和用户
  把每个远端工具包装成 `harness/domain/tool.py` 的 `Tool`，再经 `Harness.scoped_tools` 注入（MCP 即
  `harness/adapters/mcp/provider.py` 的 `McpToolProvider`）。主 Agent 运行时每回合由 `TurnToolResolver`
  解析一次（Workflow 运行时在执行体开头解析一次），作用域工具排在内置工具之后；
  `platform_tool_set()` 只放进程级工具。
- **接入外部记忆**（尚未实现）：设计见 [docs/agent-architecture.md](docs/agent-architecture.md) 第 5 节。
  实现 `harness/app/memory_port.py` 的 `MemoryProvider`（recall、inherited、
  on_turn_completed、after_commit），在 `harness/bootstrap.py` 里替换 `Harness` 的 `memory` 字段
  （如 `dataclasses.replace(builtin_harness(), memory=...)`）。主循环只认召回和回合结束写入两个动作，
  运行时代码不用改。
