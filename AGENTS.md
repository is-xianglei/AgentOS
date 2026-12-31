# AgentOS 项目指南

## 项目背景

你正在维护 AgentOS。这是一个 Python 3.14 后端项目，主要技术栈为：
FastAPI、Pydantic v2、SQLAlchemy 2、PostgreSQL、Alembic、Anthropic SDK、OpenAI SDK 和 pytest，依赖使用 uv 管理。
当前仓库没有前端工程，不要虚构前端技术栈。

## 通用约定

编码前先阅读相邻模块，复用已有分层和抽象，保持改动小而聚焦，不做无关重构，不要覆盖用户已有改动，不要自动执行 git push。

## 架构与职责

### 分层与模块职责

- 保持 `API / actions → Service → Repository → ORM Model` 的依赖方向，并分离
  Schema 与 ORM。
- 业务域(session、user、memory、skill 等)按 feature 包组织，每个域一个顶层包。
  包含 `models.py`、`schemas.py`、`repository.py`、`service.py` 和 `api.py`。
  有非数据库 I/O 时再设 `actions.py`。分层是依赖约定，不要新建 `models/`、
  `services/`、`repositories/`、`schemas/` 这类按层划分的顶层目录。
- Agent 核心在 `harness/` 内按层分包，依赖方向为 `adapters → app → domain`，
  并由组装根连接实现。
  - `harness/domain/`（领域层）定义 Agent 的领域语言，包括消息、Context、工具、审核结论等
    值类型与角色。这里只包含纯逻辑，不做 I/O。新的值类型和纯规则放这里。
  - `harness/app/`（应用层）声明端口并编排流程，例如 ReAct 循环、AgentService 和 ToolSet。
    新的端口与不依赖具体实现的编排放这里。
  - `harness/adapters/`（适配层）实现端口，例如模型 SDK、内置工具、审核规则链和内置记忆。
    对接外部系统的新实现放这里。
  - `harness/bootstrap.py` 是唯一组装根，负责实例化适配器并将实现接入运行时。
- `runtime/` 负责 Agent 运行时编排，包括循环策略、子代理、Workflow、后台执行与租约；
  它不借用请求的数据库会话，只依赖端口与服务，后台执行各自开启会话。

### ORM 注册与表结构

- 新增 ORM 后，必须登记到 `database/registry.py`，并提供显式 Alembic
  upgrade/downgrade 迁移。
- 实体分散在各 feature 包，导入单个模型不会连带注册其他实体。
  `database/registry.py` 是唯一汇总入口。漏登记会导致 autogenerate 把缺失实体误判为删表。
  跨包字符串式 relationship 也会解析失败。`database/engine.py` 已副作用导入 registry。
- 成品数据集的物理表 `lake.ds_{id}` 是唯一例外。
  dataset 域的数据层函数在建数据集时建表，数据任务入湖时重建表或加列，
  删数据集时删表。这些表不建 ORM、不登记 registry。
  物理表只能放在 `lake` schema 下，`lake` schema 本身由空库初始化或迁移创建。
  autogenerate 只比对 `database/migration_history.py` 中列出的业务 schema，
  跳过 `lake`、`public` 和 `runtime.run_event_offsets`。
- 固定业务表按 README 的数据库 Schema 划分，ORM 在
- `__table_args__` 中显式声明
  `schema`，外键和原生 SQL 使用带 schema 的限定名。
- 除启动阶段的空库初始化和上述物理表外，不得在运行时执行 DDL。

### 跨域 Service 协作

- feature 包之间只允许 Service 调用 Service。Service 只能访问本域 Repository，
  不得跨域直接使用其他域的 Repository 或自行拼写其他域表的 SQL。
- 操作哪张表，功能就归该表所属域，不由最先提出需求的域决定。
  例如，任务认领由 team 域触发，但 tasks 表属于 task 域，相关方法应放在 task 域。
- 需要读写其他域数据时，在数据所属域的 Service 上增加公开方法。
  由该域负责参数校验、业务规则和事务内副作用，调用方只负责转发，不重复实现规则。
- 跨域转发方法不重复上游已经完成的校验，例如会话存在性检查，
  以免同一次调用重复查询。
  校验由数据所属域的 Service 负责，转发层保持空壳。

### 事件与事务顺序

- 跨域状态变更的事件由数据所属域的 Service 构造，并通过返回值交回调用方。
- 调用方在提交之后按序发出事件。数据层不直接发布事件或导入事件总线。
  调用方也不自行构造其他域的事件。

### ORM 引用与返回值

- ORM 实体可以跨域导入，用于类型引用和关系声明。
  不得借此绕过 Service 直接修改其他域的数据。
- 跨域读取数据时，优先由数据所属域的 Service 返回其 Schema。
  别域 ORM 实体只用于内部编排，不直接透出到 API 响应。
- 同一请求会话内，Service 之间可以传递 ORM 实体用于内部编排。
  Service 返回给调用方的值（包括事件）不得包含 ORM 实体，应返回值对象或响应 Schema。

## 命名与类型

1. 文件、函数和变量使用 snake_case；类使用 PascalCase；常量使用 UPPER_SNAKE_CASE。
2. 沿用语义后缀：*Record、*Repository、*Service、*Request、*Response、*Tool、*Input。
   服务与仓储接收 AsyncSession，数据库访问的方法为 async def 并在访问处 await；方法直接返回值(值对象、响应 Schema 或唤醒提示)，不额外包一层返回对象。
3. 公共方法、数据字段和返回值补齐类型注解，优先使用现代写法：`T | None`、list[T]、dict[str, Any]；动态 JSON 数据才使用 Any。
   数据层注解使用 `sqlalchemy.ext.asyncio.AsyncSession`，不使用同步 `sqlalchemy.orm.Session`。
4. SQLAlchemy 使用 Mapped[T] + mapped_column；Pydantic 使用 model_validate、model_dump 和 Field，不使用 v1 API。
5. ORM 响应 Schema 设置 model_config = {"from_attributes": True}。
6. 内部协议和值对象优先使用类型化 dataclass；不可变对象使用 frozen=True，通过工厂方法和 to_dict() 控制合法状态及序列化。 Service 交回调用方的返回值是 frozen 值对象或响应 Schema。

## 格式与文档

1. 遵循 4 空格缩进、100 字符行宽和 Python 3.14 语法。
2. 导入按“标准库、第三方库、项目内绝对导入”分组，组间留空行。
3. 长参数、调用和容器使用括号分行，并保留尾逗号。
4. docstring、业务错误、Field 描述和关键注释优先使用简体中文。
5. 注释解释契约、原因、事务、并发、兼容性和恢复语义，不逐行复述代码。
6. 编写 Markdown 文档时尽可能使用简体中文。
7. 不要把只有一行的代码封装成函数，调用处直接写这一行，即使它在多处重复出现。只有函数体包含多步逻辑，或者函数名能说明调用处看不出的业务含义时，才抽成函数。
8. 函数调用的参数里不要直接写多行的 dict 或 list 字面量。先把它赋给一个有含义的局部变量，再把变量名传进调用，让调用本身保持一行。一行内能写完的小字面量可以直接内联。

## 代码可读性

核心原则：易读、易懂、易维护，优先于代码简短。
1. 只有职责独立、确实有复用价值的逻辑才单独封装。只有一行的表达式不封装，见「格式与文档」第 7 条。
2. 不为形式引入装饰器、类或继承。本项目已规定的分层、端口、值对象和基类属于既定架构，照常使用，不算多余设计。
3. 用提前返回减少 if、try、with 嵌套，让主流程保持扁平。
4. 多用普通的 if/else 和 for，不用复杂推导式和嵌套三元表达式；简单的单层推导式可以用。
5. 宁可多写几行，也不要把多步操作压进一行。
6. 变量名和函数名要直观，读到调用处就能知道作用，不必跳转到定义处才看懂。
7. 不随意删减功能、改变业务逻辑或修改接口。涉及异步、并发、事务和数据安全的代码，优先保证原有行为正确，不改变执行顺序、锁顺序和事务边界。
8. 不引入不必要的第三方依赖，不增加多余的抽象层。

## API、错误与日志

1. 普通 JSON API 使用 ApiResponse[T] 和 ok(data, request)，维持 {data, error, request_id} 响应外壳；SSE StreamingResponse 属于例外。
2. 业务错误统一使用 raise AgentException.message("中文消息", details)，
   不要新增裸 HTTPException 或临时错误响应结构。调用方不自行捕获驱动的超时异常，也不在 except AgentException 里把它当业务结论。
3. 包装底层异常时使用 raise ... from exc 保留异常链。
4. 新代码使用标准 logging，并通过 extra 传递 request_id 等结构化上下文；不要复制历史代码中的 print 调试方式。

## 数据与工具

1. ORM 表和列使用中文 comment；外键明确 ondelete；常用查询字段按需建立索引。
   列引用本库表的主键 ID 时，须在 `comment` 中注明关联的 `表名.主键列名`，
   例如 `所属工作区ID（关联 workspaces.id 主键）`。显式外键、自引用、无外键的逻辑引用，
   以及 JSON 中结构固定的 ID 字段或列表均适用。若可指向多个目标，须注明各目标及适用条件。
2. 所有 ORM 默认继承 Base 的审计字段和软删除机制，不要随意物理删除。
3. JSON 可变字段使用 MutableDict/MutableList 和 default=dict/list，禁止使用可变字面量作为默认值。
4. JSONB 按字段约定的类型读写。对象和数组分别以 `dict` 和 `list` 交给 ORM，字段允许纯文本时保留原字符串。
   只在接口需要 JSON 文本时显式序列化。排查重复编码时，用 PostgreSQL 的 `jsonb_typeof` 核对实际落库类型。
   已明确允许删除异常存量时，按授权范围清理，应用代码只实现修正后的读写规则。
5. 内置工具统一继承 PydanticTool(基类在 harness/domain/tool.py)，实现 async run；
6. 发给模型的提示文案放 harness/domain/prompts/，由 harness/domain/roles/ 的角色
   (Assistant、SubAgent、Teammate、Compactor)组装成 Context；角色不做 I/O，不读配置、
   工作目录与日期，这些由运行时读好后传入。内置子代理规格在 harness/app/subagent_catalog.py，
   上下文压缩编排在 harness/app/compaction.py，压缩快照由执行体按基线条件写回 (数据层函数 save_turn_snapshot)。

## 测试与交付

1. 使用 pytest，测试放在 tests/test_*.py；覆盖成功路径、失败路径和关键副作用。
2. 局部 Service/事务测试可使用 Fake、monkeypatch 和调用次数断言；
   JSONB、锁、RLS、租户隔离等 PostgreSQL 特性必须使用真实 PostgreSQL 集成测试。
3. 修改后运行可用的相关测试和完整测试，如实报告命令、通过项、失败项及原因，不得在未执行时声称验证通过。
4. 不要机械复制历史遗留写法，包括 Optional[T]、裸 dict/list、datetime.utcnow()、print、MD5 密码哈希，以及未使用统一响应外壳的旧接口。
5. 仓库代码与当前回归测试优先于过时设计文档；遇到冲突时先说明证据再决定。

## 注释与日志

1. 注释和 docstring 使用简体中文，尽量言简意赅，通常用一至两句话说明。
2. 注释重点解释代码意图、关键约束和必要原因，不逐行复述代码，不写冗长背景。
3. 日志内容统一使用简体中文，并包含定位问题所需的关键上下文。
4. 普通日志使用标准 logging；结构化字段通过 extra 传递。
5. 捕获异常时应记录异常类型、错误信息和相关业务上下文。
6. 错误日志优先使用 logger.exception("处理任务失败，任务 ID=%s", task_id)，
   自动保留完整异常堆栈；不在异常处理中使用 print。
7. 日志不得输出密码、Token、密钥、完整连接串或其他敏感信息。
8. 详细异常信息用于服务端日志，不应直接泄漏到 API 响应或模型输出中。

## 配置与本地环境

1. 新增配置项时，必须沿用项目现有的配置方式和命名风格，并同时更新 `.env` 与
   `.env.example`，避免代码、实际环境和配置模板不一致。
2. `.env` 写入当前本地环境实际使用的配置值；`.env.example` 只写配置键、
   安全的示例值或空占位符，不得写入真实密码、Token、密钥和数据库凭证。
3. 环境变量继续使用项目已有的 `AGENTOS_` 前缀，并在 `core/config.py` 的
   `Settings` 中声明对应字段，不要引入另一套配置加载机制。
4. 开始开发或测试前先读取项目已有配置，直接使用 `.env` 中配置的数据库连接和
   Redis 连接，不要自行修改为其他地址。测试只连 `AGENTOS_TEST_DATABASE_URL` 指向的专用库
5. 不得擅自在本地安装、启动或初始化 PostgreSQL、Redis、MinIO 等外部服务，
   也不要通过 Docker、Homebrew 或其他工具创建替代服务。
6. 如果 `.env` 中的外部服务不可连接，应先报告具体错误和相关配置项名称，
   不要擅自安装服务或覆盖现有配置。
7. 需要登录系统但不知道账号密码时，先阅读项目中的注册和登录接口及其 Schema，
   按实际 API 契约执行一次注册流程，然后尝试登录，不要绕过认证逻辑或直接修改数据库。
8. 系统默认登录账号和密码如下：
   - 账号：is_xianglei@163.com
   - 密码：is_xianglei@163.com
9. 使用默认账号前应优先尝试正常登录；如果账号不存在，再通过项目注册接口创建。
   如果注册提示账号已存在，则直接回到登录流程，不要重复插入用户数据。
10. 密码、Token、数据库连接串和 Redis 密钥属于敏感信息，不得写入日志、
    API 错误响应、测试快照或提交到版本库。
11. 执行注册、登录或连接外部服务后，应如实报告操作结果；错误日志可记录异常类型、
    堆栈和非敏感上下文。
12. 启动时仅空库由 `database/bootstrap.py` 按 ORM 模型建表。有迁移时标记当前 Alembic
    版本，无迁移时保持 `base` 状态，重启核对固定表是否齐全。
    已有库不自动升级，新增或修改 ORM 仍须提供显式迁移。非 ORM 系统表的空库定义在
    `database/system_tables.py`，内置权限目录在 `authorization/catalog.py`，变更时与迁移同步。
13. 数据库时限与连接池由 `AGENTOS_DB_*`(core/config.py 的 Settings「数据库」组)配置，
    database/engine.py 经建连参数对每条连接生效；取值必须为正
    (0 在 PostgreSQL 里表示不限)。不得用 `ALTER ROLE / ALTER DATABASE … SET` 或在应用代码里
    另行设置超时；连接池溢出条数按 `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS` 推导。需要更长时限的场景
    调整对应的 `AGENTOS_DB_*` 配置，不全局放宽，也不在代码里用装饰器声明超时。

### 配置同步规则

1. `.env`、`.env.example` 与 `core/config.py` 中的 `Settings` 配置类必须始终保持同步。
2. 新增、删除、重命名配置项，或修改配置类型、默认值时，必须同时检查并更新以上三处。
3. `.env` 保存本地实际配置值；`.env.example` 保存相同配置键的安全示例值或空占位符；
   `Settings` 声明对应字段、类型和代码默认值。
4. 不得只修改其中一处，不得保留无代码读取的废弃环境变量，也不得让代码引用未声明的配置。
5. 环境变量继续使用 `AGENTOS_` 前缀，并确保名称能正确映射到 `Settings` 中的字段。
6. 修改配置后，应验证 `Settings` 能成功加载，并检查必填项、类型转换和默认值是否符合预期。
7. `.env.example` 不得包含 `.env` 中的真实密码、Token、密钥、数据库连接串或 Redis 凭证。

### 多 Provider LLM 配置

1. AgentOS 同时支持 Anthropic 和 OpenAI 两个 LLM provider，由 `llm_provider`
   (环境变量 `AGENTOS_LLM_PROVIDER`，取值 anthropic / openai)全局切换；
   该开关必填且无默认值，配置固定、重启生效，不支持运行时切换或按场景混用 provider。
2. 每个 provider 一组连接配置：`{provider}_base_url`、`{provider}_api_key`、
   `{provider}_model`(主模型，所有场景的回落终点)、`{provider}_max_retries`
   和 `{provider}_timeout_seconds`；重试与超时直接使用 SDK 内置机制，不要自造重试框架。
3. 场景覆盖配置为 `{provider}_{scenario}_model`，scenario 共八个：agent、subagent、
   subagent_fast、compact、memory_selector、memory_extractor、memory_dream、workflow；
   场景覆盖未配置时回落到 `{provider}_model` 主模型。新增或调整这些配置项时，
   同样遵守上文「配置同步规则」。
4. token 上限读取 `llm_default_max_tokens`(流式调用)和
   `llm_memory_selector_max_tokens` 等场景专用配置，不要在代码中硬编码 max_tokens。
5. 运行时和应用层经组装根注入的 ModelResolver 端口(harness/app/ports.py)拿到
   ResolvedModel(client, settings)，不得自行导入 harness/adapters/models 下的任何实现。
   其实现是 harness/adapters/models/resolver.py 的 DatabaseModelResolver：工作区模型配置优先
   (数据层函数 select_model_endpoint 取端点值对象 ProviderEndpoint，builder.py
   据此构造客户端)，查不到再由 factory.py 的
   create_model_client(scenario=...) 按 .env 建客户端。类型注解使用 ModelClient，不要直接实例化
   AnthropicClient / OpenAIClient。测试替身经组装根工厂方法的 llm 覆盖项注入，注入后不走解析器，
   调用参数用 ResolvedModel.from_client(llm) 取替身自带的模型名。只需模型名而不建客户端时使用
   factory.py 的 resolve_scenario_model(scenario)；子代理规格的模型用 resolve_subagent_model(spec)，
   运行时经组装根的 subagent_model 拿到它，不直接导入。
6. 无静默兜底：provider 未配置或取值不支持、对应 api_key 缺失、场景名未知、
   模型解析不出，一律抛具体中文 AgentException，不得回落到默认 provider 或硬编码模型。
7. 需要判断当前使用哪家 provider 时，读客户端实例的 provider 属性
   (ModelClient 的抽象属性)，不要用 isinstance 判断具体客户端类，
   也不要直接读 settings.llm_provider，注入测试替身时这两种方式都会失真。
8. 两家 SDK 对 base_url 的拼接规则相反：Anthropic 的 base_url 不带 /v1，
   SDK 内部路径已是 /v1/messages，多写会拼成 /v1/v1/messages 报 404；
   OpenAI 的 base_url 必须带 /v1，SDK 内部路径是 /chat/completions，
   少写会让网关返回 HTML，SDK 报出 'str' object has no attribute 'choices'
   这类看似无关的错误。
9. `{provider}_timeout_seconds` 留空表示交给 SDK 自动计算超时；
   给 SDK 显式传 None 会被理解为禁用超时，现有代码统一转成 NOT_GIVEN 规避，
   新代码沿用该写法；ModelSettings.timeout 为 None 时同样沿用客户端构造时的超时。
10. 两家客户端均已实现 stream() 和 complete_structured()，主 Agent、SubAgent、Compact
    三个流式场景两家 provider 都可用。OpenAI 侧流式走 create(stream=True) 裸 chunk 路径，
    不用 SDK 的 .stream() helper：后者会强制校验工具的 strict 字段，在发出请求前就抛
    ValueError，且 get_final_completion() 在截断时抛异常而非返回已生成内容。
11. LLM 消息体使用中立形状，provider wire 形状只存在于各家客户端 _encode_messages()
    之后。ModelClient 的签名是 stream(context, settings) 与 complete_structured(context,
    settings)：context 为 harness/domain/context.py 的 Context(instruction、messages、
    tools、output_type)，messages 是领域消息元组，由调用边界用 messages_from_rows() 从
    中立 dict 还原；session_messages.content 和 session_snapshots.messages 一律是中立形状，
    不得写入或读取任何一家的 wire 形状。
12. assistant 消息 content 为块数组，判别键用 kind 而非 type：
    {"kind": "text", "text": ...} 和 {"kind": "tool_use", "id": ..., "name": ..., "input": ...}，
    经 harness/domain/messages.py 的 AssistantMessage.from_turn() 构造、
    AssistantMessage.from_content() 解析。
    不要改用 type——两家 wire 的 type 取值恰好都叫 tool_use、入参字段也都叫 input，
    用 type 会让残留的 provider 形状数据被静默误读并潜伏到运行时。
13. tool 消息沿用 ToolResult，本身即自有协议，形状不变。
14. 出站编码是 stream() 的内部步骤，_encode_messages / _encode_system / _encode_tools
    是各家客户端的私有方法，不要提升到 ModelClient 抽象成员(维持 provider、stream、
    complete_structured 三个)；也不要在调用方翻译消息形状。
15. 模型名、思考强度和输出上限一律通过 ModelSettings(model_id, effort, max_tokens, timeout)
    按调用传入，不得在客户端实例上修改(不得写 client.max_tokens、client.thinking_enabled
    之类的属性)。客户端构造参数只放端点配置；effort 为 None 表示端点默认(.env 端点沿用
    {provider}_thinking_*，工作区端点按 fast 处理)，档位到各家参数的翻译在客户端内现场完成，
    档位收敛(normalize_effort)由 builder 在构造工作区端点的档位映射表时完成。

## 功能删除与代码清理

1. 删除某项功能时，必须完整删除与其关联的实现，不得遗留死代码、空类、空方法、
   占位文件、无效分支、pass、TODO、临时兼容层或不可达逻辑。
2. 删除前应搜索该功能的全部引用，确认其 API、Schema、Service、Repository、ORM、
   工具、事件、Hook、Prompt、注册表、依赖注入和跨域调用关系。
3. 同步清理相关路由注册、模块导出、配置项、`.env`、`.env.example`、Settings 字段、
   常量、依赖包、测试夹具、Mock、示例代码和文档。
4. 删除工具时，同步清理 PydanticTool 实现(含其 policy)、Input Schema、builtin 导出、
   BuiltinToolProvider 登记、权限配置及相关 Prompt 描述。
5. 删除 ORM 实体时，同步清理 relationship、外键引用和 database/registry.py 登记，
   并新增 Alembic 迁移删除对应数据库对象。
6. 已经进入迁移历史的 Alembic 文件不得直接删除或篡改；数据库结构变更应通过新的
   upgrade/downgrade 迁移完成。
7. 如果删除功能导致某个模块、依赖、配置或抽象不再被使用，应一并移除，
   不要为了“以后可能使用”保留无实际调用的骨架。
8. 除非用户明确要求保留兼容性，否则不要留下 deprecated 接口、旧参数转发、
   空响应或仅抛出“功能已删除”的占位实现。
9. 清理完成后使用代码搜索确认旧名称、路由、配置键和注册项已无有效引用，
   并运行相关测试及完整测试。
10. 最终说明删除了哪些入口、实现、配置、数据结构、测试和文档；
    对因迁移历史或外部兼容契约必须保留的内容，应明确说明原因。
