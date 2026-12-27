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

依赖方向为 `harness/adapters → harness/app → harness/domain`。业务域间通过 Service 协作。
API 路由负责请求解析、鉴权、依赖注入与响应包装。

## 2. 数据库会话生命周期

Repository 与 Service 使用调用方传入的 `AsyncSession`，数据库操作均为异步。它们不负责打开或关闭会话，也不自行提交或回滚。

HTTP 路由通过 `database.engine.get_db` 获取请求会话。请求正常完成时依赖提交，异常时回滚。后台任务从 `AsyncSessionLocal` 创建自己的会话，由后台任务所有者管理提交与回滚。

`runtime.execution._run` 为一次 Agent 回合或队友激活创建一个会话，并在整个执行体完成后提交。执行异常或取消时回滚。该会话会跨过模型、Hook、工具和其他异步调用。工具状态与消息写入当前会话后，相关 SSE 事件可以在执行结束前发出；`run_end` 在执行体提交后发出。

数据库提交后的异步动作通过 `runtime.execution.defer_after_commit` 登记，在执行体成功提交并关闭数据库会话后运行。记忆提取和唤醒等后续动作不再由工作单元网关管理。

## 3. Agent 执行

HTTP 入口通过 `api/deps.py` 获取应用服务。`harness.app.agent_service.AgentService` 分发 Agent、Workflow、交互决定和取消请求，具体实现由组装根注入。

`runtime/agent.py` 处理准入、交互决定与后台执行装配。`runtime/lead.py`、`runtime/workflow.py` 和 `runtime/teammate.py` 使用各自的执行策略，主 Agent、子代理与队友共用 `harness/app/loop.py` 的 `run_react_loop`。

回合内的数据库读写由 feature Service 和 `runtime/operations/` 中的异步操作完成。模型调用、Hook、MCP、沙箱和工具均在对应动作或适配器中执行。`runtime/execution.py` 负责创建执行会话、提交或回滚、写执行边界事件并派发后续唤醒。

### 主代理每次请求能看到什么

稳定指令放在 `harness/domain/prompts/`。运行时读取当前状态，
`harness/domain/roles/assistant.py` 将指令、消息和工具组装成中立的 `Context`。

- 技能目录和已命中的记忆正文按回合复用。记忆选择器只读取用户偏好和本轮应用或会话的候选摘要，
  主模型与子代理不接收目录。每次主模型请求前重新读取计划与业务材料。
  收到新团队交付后同时刷新消息、计划和材料，模型重试复用该次请求的输入。
- 规划模式按白名单裁剪工具，委派仅允许只读的 Explore 和 Plan。提问或切换模式后，
  同批后续调用收到未执行回执，下一次请求依据真实决定继续。普通工具审批仍逐项处理。
  [应用规划](application-sessions.md#应用规划的读取范围)只增加当前绑定的业务读取。
  模型请求、执行审核、审批恢复和中断重放都按当时的规划状态检查可用工具。
  工具执行前若 Hook 改写入参，还会复核委派类型和本体发布版查询范围。
- 工具轮次耗尽时保留会话限制和现有证据，移除工具与相应操作步骤。
  历史压缩只替换当前轮之前的消息。长回执可能省略明细，不能据此推断未列出的结果。
- 已委派的 Team 轮次先核实交付、采纳决定、审查和草稿构建，再发布最终答复。
  受阻时只发布受阻原因。负责人独答沿用原有流式输出。

### 记忆提取与写回

历史中的一条 `user` 消息可能合并了多次发言、队友邮件和后台命令通知。
会话服务按会话、工作区、用户、轮次和消息 ID 批量核对已消费的输入，按提交顺序返回原文。
提取器看到分开的 `inputs`、是否为本轮的 `current_turn` 和裁剪标记 `truncated`。
无对应输入时数组为空。若裁剪切入一句用户发言，从下一句开始保留，避免丢掉句首的否定词。
引文与裁剪共用句界规则，保留小数、版本号和文件名中的英文句点。

- 个人偏好 `user` 和本地纠正 `feedback` 必须提供 `preference_quote`。
  服务端逐字核对本轮同一次提交中的完整原话，接受起始和轮中发言。写回前重新读取窗口，
  不采纳来源失效、变更或模型未见的材料。可引用的原话能证明来源，适用范围仍需模型判断。
- 项目事实和资料指引至少需要一条本轮证据。允许引用历史消息作为补充，
  按各条消息实际所属的轮次保存来源，不能仅凭历史恢复已删除的资料。
- 提取器只拿到目录范围、主题键、类型、名称和摘要。兼容补充设 `supplements_existing=true`，
  只提供增量。服务端在锁内按段去重，检查合并后的敏感信息和 UTF-8 字节上限，再核对目录预算。
  只有明确推翻旧事实才设 `supersedes_existing=true`，保留被替代条目、修订和来源。
  两个标记同时出现或正文无明确更新意图却发生变化时，拒绝该候选。
- 模型调用期间不持有数据库会话。写入时先锁空间，再按范围和主题键核对条目 ID 与版本。
  还会核对更晚入队的提取记录、重复确认留下的来源，以及之后的人工或整理修订。
  删除、将个人偏好改为非个人类型也受保护。其他范围的同名主题和无关主题可独立处理。
  拒绝摘要只记录键和原因。

回归测试覆盖[发言来源与任务执行](../tests/test_memory_extraction.py)、
[范围、版本和增量](../tests/test_memory_scope.py)及[目录预算](../tests/test_memory_catalog_budget.py)。

### 独立验收

Stop 根据本轮实际写入和后续报告判断是否提醒，每批变更最多提醒一次。
明确的 `FAIL` 或 `PARTIAL` 也表示已做过验收。再次写入后要重新判断。

内置 `verification` 以报告末行给出判定。Agent 工具正常返回和中断补结果时，
都从同一父调用最近一次子运行读取内置 Bash 的工具账本，按会话、根运行、发起方和调用 ID
关联沙箱命令。每组证据须分别匹配命令原文、退出状态和按原顺序摘录的实际输出。
没有输出的命令可以只列退出状态。多组证据不能共用同一次执行。

- 只有正常结束且退出码为 0 的命令才能支持 `PASS`。同一工作目录、同一命令在前台失败后
  重试成功，只认最近失败之后的结果。后台失败或命令丢失时不沿用其他执行的成功结果。
- 报告被截断、轮次用尽、回执缺失或证据不符时，不能判定通过。后台仍在运行时交接真实命令 ID，
  完成通知发给主代理。按已有权限核实终态，避免重复启动。已有的 `FAIL` 或 `PARTIAL` 不自动升级。
- 主代理按 `verdict` 和 `verdict_note` 解释结果。`report` 保留子代理提交的报告。
  命令回执证明实际执行和输出，需求覆盖程度、边界场景是否充分仍需独立判断。

### 业务澄清与草稿应用

业务澄清工作台的默认和自建主 Agent 都能通过 `Skill(name="ontology-modeling")`
读取[本体建模规范](../skill/builtin/ontology-modeling/SKILL.md)，无需在工作区安装或绑定。
技能目录只列名称和用途。按任务用 `SkillResource` 读取
[建模与澄清](../skill/builtin/ontology-modeling/references/modeling.md)、
[选图与核对](../skill/builtin/ontology-modeling/references/diagrams.md) 或
[交付与验收](../skill/builtin/ontology-modeling/references/review.md)。
例如核对报销审批流程时，先读 `references/diagrams.md`，核对画布中的流程后调用
`show_diagram(kind="flow", name="报销审批")`。只看图时不修改画布和账本。

规划模式可以查规范，不能调画布、出图或交付工具。普通聊天、应用会话和子运行不继承这份平台授权。
本体探索中同名工作区技能的正文、资源与脚本均不可用，其他工作区脚本沿用原绑定和审批规则。
更新后端 `skill/builtin/ontology-modeling/` 后重启相关进程即可刷新缓存，无需重制沙箱模板。

业务快照随请求提供画布版本、质量门、未决问题和已答但尚未落实的阻塞项。
快照计入输入预算，不写入对话历史或压缩摘要。用 `get_exploration_questions` 按原问题 ID
核对目标、候选顺序和答案。记录答案后还要核对画布，不能把销账当作已落实。

例如用户确认“金额满 5 万元且数量不少于 3 件需审批”，同一条适用规则要同时落实
金额、数量、单位、比较符、连接关系和审批结果。条件可以调序，不能跨规则拼接，
不能将“且”改为“或”，也不能用同额的成本字段代替金额。
对象属性与行为输入同名时，在规则中用完整名称区分，例如 Order.amount 和 approve.amount。
区间需要明确端点是否包含。系统只核对能定位的字段和可识别的条件，遇到同名歧义、
复杂否定或混合分组时需要进一步确认。强制生成文档不会跳过生成草稿和应用时的复检。

应用前用 `get_draft_detail` 分页查看候选、直接依赖、跳过项、警告和冲突。
`apply_draft` 要求用户确认和工具审批。部分应用按 `selected_ids` 选择版本结构，
省略或空列表表示全选。两种方式都保存完整需求文档和画布。
`applied_ids` 和 `applied_count` 标识本次应用的结构范围，`created_count` 统计整份草稿。
应用到编辑中版本后仍需另行试跑或发布。

相关回归见 [主代理请求](../tests/test_lead_prompt_runtime.py)、
[本体建模技能](../tests/test_ontology_builtin_skill.py)、
[出图示例](../tests/test_ontology_skill_diagrams.py)、
[业务澄清与草稿](../tests/test_exploration_prompt_runtime.py)、
[答案核验](../tests/test_exploration_answer_gates.py)、
[验收提醒](../tests/test_verification_contract.py)、
[命令证据](../tests/test_verification_execution.py)、
[账本关联](../tests/test_verification_ledger.py) 和
[团队答复](../tests/test_team_mailbox_runtime.py)。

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

接入方按调用 ID 匹配 `tool_result`。工具结果、业务执行状态和回合结束分别判断，
具体字段见 [SSE 对接约定](sse-frontend-contract.md)。

## 6. 关键实现位置

- `harness/bootstrap.py` 是适配器和运行时的组装根。
- `harness/app/agent_service.py` 是 Agent 请求的应用层入口。
- `harness/app/loop.py` 是共用 ReAct 循环。
- `runtime/execution.py` 管理后台执行会话、数据库提交、SSE 收尾和唤醒。
- 各业务域的 `service.py` 与 `repository.py` 负责本域数据库规则和持久化。
- `database/engine.py` 创建引擎、会话工厂并提供请求级会话依赖。

`database/bootstrap.py` 按 ORM 和系统表定义初始化空库。已有库的结构变更通过 Alembic 增量迁移实现。
