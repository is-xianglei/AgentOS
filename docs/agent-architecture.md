# AgentOS Agent 核心架构

本文描述当前代码。AgentOS 使用 SQLAlchemy `AsyncSession`，业务域按 feature 包组织，Agent 核心按 `harness/` 分层，运行时负责 Agent、Workflow 与队友的执行编排。

## 1. 分层与依赖

| 层 | 位置 | 职责 |
|---|---|---|
| 领域层 | `harness/domain/` | 消息、Context、工具、审核结论、角色提示和值对象，不访问数据库或外部服务 |
| 应用层 | `harness/app/` | 声明模型、工具、记忆、审核、MCP、沙箱和子代理端口，编排 AgentService 与 ReAct 循环 |
| 适配层 | `harness/adapters/` | 实现模型 SDK、内置工具、记忆、审核、MCP 和沙箱端口 |
| 组装根 | `harness/bootstrap.py` | 实例化适配器并组装 Agent、Workflow、Team 与管理入口 |
| 运行时 | `runtime/` | 执行回合与队友激活，协调模型、工具、交互、SSE 和收尾 |
| 业务域 | `session/`、`memory/`、`team/` 等 | 各域 Service、Repository、ORM、Schema 与 API |

依赖方向为 `harness/adapters → harness/app → harness/domain`。业务域间通过 Service 协作。API 路由负责请求解析、鉴权、依赖注入与响应包装。导入边界由 `tests/test_import_isolation.py` 检查。

## 2. 数据库会话生命周期

Repository 与 Service 使用调用方传入的 `AsyncSession`，数据库操作均为异步。它们不负责打开或关闭会话，也不自行提交或回滚。

HTTP 路由通过 `database.engine.get_db` 获取请求会话。请求正常完成时依赖提交，异常时回滚。后台任务从 `AsyncSessionLocal` 创建自己的会话，由后台任务所有者管理提交与回滚。

`runtime.execution._run` 为一次 Agent 回合或队友激活创建一个会话，并在整个执行体完成后提交。执行异常或取消时回滚。该会话会跨过模型、Hook、工具和其他异步调用。工具状态与消息写入当前会话后，相关 SSE 事件可以在执行结束前发出；`run_end` 在执行体提交后发出。

数据库提交后的异步动作通过 `runtime.execution.defer_after_commit` 登记，在执行体成功提交并关闭数据库会话后运行。记忆提取和唤醒等后续动作不再由工作单元网关管理。

## 3. Agent 执行

HTTP 入口通过 `api/deps.py` 获取应用服务。`harness.app.agent_service.AgentService` 分发 Agent、Workflow、交互决定和取消请求，具体实现由组装根注入。

`runtime/agent.py` 处理准入、交互决定与后台执行装配。`runtime/lead.py`、`runtime/workflow.py` 和 `runtime/teammate.py` 使用各自的执行策略，主 Agent、子代理与队友共用 `harness/app/loop.py` 的 `run_react_loop`。

回合内的数据库读写由 feature Service 和 `runtime/operations/` 中的异步操作完成。模型调用、Hook、MCP、沙箱和工具均在对应动作或适配器中执行。`runtime/execution.py` 负责创建执行会话、提交或回滚、写执行边界事件并派发后续唤醒。

## 4. Harness 端口

| 端口 | 定义位置 | 生产实现 |
|---|---|---|
| `ModelClient`、`ModelResolver` | `harness/app/ports.py` | `harness/adapters/models/` |
| `ToolProvider`、`ScopedToolProvider` | `harness/app/ports.py` | `harness/adapters/tools/`、`harness/adapters/mcp/` |
| `ToolCallReviewer` | `harness/app/ports.py` | `harness/adapters/reviewers/` |
| `MemoryProvider` | `harness/app/memory_port.py` | `harness/adapters/memory/builtin_provider.py` |
| MCP 管理端口 | `harness/app/mcp_port.py` | `mcp_server/actions.py` 与 `harness/adapters/mcp/` |
| 沙箱端口 | `harness/app/sandbox_port.py` | `harness/adapters/sandbox/` |
| `SubAgentLauncher` | `harness/app/ports.py` | 由组装根连接运行时实现 |

组装根通过 `Harness` 工厂创建运行时和应用服务。替换可替代实现时使用 `dataclasses.replace(default_harness(), ...)`，调用方不直接实例化适配器。

## 5. SSE 与前端

`core/events.py` 定义主线、子运行、会话控制和执行边界事件。`core/event_bus.py` 负责事件序号和运行期发布，`core/run_events.py` 提供 Redis Streams 与进程内事件存储。HTTP 订阅接口把事件流转换为 SSE 帧。

前端 `console/src/stores/console.ts` 消费 SSE 并更新会话状态，`console/src/utils/sse-reducer.ts` 将工具、文本、交互和子运行事件归并到界面。工具卡在收到匹配的 `tool_result` 后立即完成，不等待后续回答或 `run_end`。

## 6. 关键实现位置

- `harness/bootstrap.py` 是适配器和运行时的组装根。
- `harness/app/agent_service.py` 是 Agent 请求的应用层入口。
- `harness/app/loop.py` 是共用 ReAct 循环。
- `runtime/execution.py` 管理后台执行会话、数据库提交、SSE 收尾和唤醒。
- 各业务域的 `service.py` 与 `repository.py` 负责本域数据库规则和持久化。
- `database/engine.py` 创建引擎、会话工厂并提供请求级会话依赖。

`database/bootstrap.py` 按 ORM 和系统表定义初始化空库。已有库的结构变更通过 Alembic 增量迁移实现。
