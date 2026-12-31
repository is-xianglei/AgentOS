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

固定业务表按职责划分到以下 schema。

| Schema | 范围 |
|---|---|
| `organization` | 用户、工作区、成员、部门、群组和工作区邮件配置 |
| `permission` | 角色、授权关系和工具权限规则 |
| `agent` | Agent、团队与工作流定义，模型、工具、技能和 MCP 配置 |
| `runtime` | 会话、消息、轮次、模型用量、记忆快照、事件序号、团队运行、任务、附件、交互和沙箱 |
| `memory` | 用户私有记忆空间、分范围条目、修订、来源和后台任务 |
| `dataset` | 数据集元数据、版本、变更、审核、分享和导入迁移任务 |
| `pipeline` | 流水线、发布、脚本、文件资产、数据任务与运行记录 |
| `ontology` | 本体建模、探索、实例、动作、哨兵和通知 |
| `application` | 应用、草稿、构建、制品、版本和运行状态 |
| `market` | 市场条目、版本与安装记录 |

迁移表保留在 `public`，动态数据集物理表保留在 `lake`。ORM 的 `__table_args__` 声明
`schema`，外键和原生 SQL 写全限定名，例如 `runtime.sessions` 引用 `organization.users.id`。
Alembic 仅自动比对受管业务 schema。运行事件序号表和迁移历史表的空库定义见
`database/system_tables.py`，已建库的变更仍通过迁移维护。

使用 PostgreSQL 15 或更高版本。独立实体使用
`Mapped[UUIDPrimaryKey]`，由 Python 3.14 的 `uuid7()` 在插入时生成主键。
共享主键的子表直接引用父记录的 UUID。数据库使用原生 `uuid`，Python 内部使用 `UUID`，
API、事件及 JSON 中使用带连字符的 UUID 字符串。数据集物理表名为 `lake.ds_{dataset_id.hex}`。
消息回放、事件消费等有顺序要求的场景使用独立序号，UUID 只标识记录。

迁移历史已重置。仍记录旧版本的数据库没有直接升级路径，请切换到空库并重新初始化。
数据集版本、本体评估和沙箱回收任务由 JetStream 投递。

## 启动

首次启动前准备一个已存在的 PostgreSQL 空库，在 `.env` 中配置 `AGENTOS_DATABASE_URL` 等连接信息。
可从 `.env.example` 复制配置模板，然后在项目根目录启动服务。

```bash
uv sync
uv run uvicorn main:app --reload --no-access-log
```

也可以用 [Docker Compose](#docker-compose) 启动 API 和独立的流水线执行进程。

API 和独立流水线执行进程启动时都会检查数据库。空库会在同一事务内创建业务 schema 和
`lake`、启用 `pg_trgm`、按各模块 `models.py` 和 `database/system_tables.py` 建表并写入内置权限。
首次启动的数据库角色需要相应的创建权限。PostgreSQL 事务锁协调并发启动。

- `alembic/versions` 为空或目录不存在时，首次启动无需执行任何迁移命令。
  此时数据库处于 Alembic 的 `base` 状态，没有版本号。重启会检查固定表是否齐全，
  发现缺表或旧版本记录时停止启动，不自动补表或清库。
- 后续首份增量迁移以当前模型建好的库为起点，`down_revision = None`。
  已有库升级前暂停 API 和后台进程，核对目标库和迁移要求。跨过 0029 时先按下文
  [迁入长期记忆策略](#迁入长期记忆策略)，其他情况执行 `uv run alembic upgrade head`。
  有迁移脚本后，新空库依然按最新模型建表，建表完成后直接标记当前 `head`。

`.env` 里的关键配置项：

- `AGENTOS_DATABASE_URL`：PostgreSQL 连接地址。
- `AGENTOS_TEST_DATABASE_URL`：pytest 专用库，必须与开发库不同（见「测试」）。
- `AGENTOS_DB_*`：连接池与数据库时限（等连接、等锁、单条语句、事务内空闲、事务总时长），经建连参数对每条连接生效，
  不改数据库角色或库级设置；连接池溢出条数按 `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS` 推导。
  事务模式的连接池（如 Supabase pooler）可能不转发建连参数，接入时用 `SHOW lock_timeout` 等核对。
- `AGENTOS_STORAGE_NAMESPACE`：同一部署的 API 和后台进程共用；不同部署使用不同名称。
- `AGENTOS_REDIS_URL`：运行与团队事件、MCP 临时授权、记忆清理协调和本体缓存。启动时自检。
  `AGENTOS_DISABLE_REDIS_EVENTS=true` 时前三者改用进程内后端，本体缓存关闭，仅用于单进程调试。
  应用构建日志仍会在 API 启动时检查 Redis，关闭运行事件后也要配置 Redis。
- `AGENTOS_NATS_URL` 指向启用 JetStream 的 NATS 服务。同一部署的 API 和执行进程共用
  `AGENTOS_NATS_STREAM` 和 `AGENTOS_NATS_SUBJECT_PREFIX`，不同部署应分别设置独立的流和主题前缀。
- `AGENTOS_MINIO_BUCKET`：每套部署共用一个桶，默认 `agentos-<namespace>-objects`，
  保存附件、导入原件、试运行结果和流水线文件。
- `AGENTOS_JWT_SECRET_KEY` 用于 JWT 签名，至少需要 32 字节。可用
  `python -c 'import secrets; print(secrets.token_hex(32))'` 生成随机值；更换后已有令牌失效，
  由该密钥派生的分享令牌密文也无法再回显。邮件服务的登录凭据使用单独派生的密钥加密，轮换后需重新填写。
- 模型供应商、模型名、密钥、思考档位和各场景输出上限均在工作区的模型管理页面配置。
  工作区管理员可以管理多个端点并分配场景角色，成员从工作区可用模型中选择。
- `AGENTOS_TEAM_MAX_AUTO_TURNS`：用户没有发言时，队友消息最多连续触发几个 lead 自动回合，默认 5，0 表示不自动触发。

**查存储用途：** `uv run python -m core.storage_catalog` 列出本部署的键和目录；在命令后加一个
Redis key、桶名、目录（以 `/` 结尾）或对象路径可查单项。内容、保留规则和读写入口见
[Redis 与 MinIO 存储字典](docs/storage-conventions.md)。

### 首次初始化

空库首次启动时，API 只创建平台管理员。请使用服务账号，在 API 所在主机或容器中读取
启动日志 `password_file` 指向的初始密码文件。登录后请及时修改密码并删除该文件。

初始化向导依次为 **工作区 → 配置模型 → 配置邮件 → 完成初始化**。填写工作区名称、标识和
可选描述后，系统会创建团队工作区并将创建者设为工作区管理员。验证默认模型后可设置或跳过
邮件服务。已有工作区会沿用原来的数据，详见[首次安装](installation/README.md)。

### 工作区邮件服务

首次初始化时，工作区管理员可在模型配置后设置 SMTP 或跳过。之后从「管理工作区 → 邮件服务」
进入。邮件设置、凭据和跳过状态按工作区隔离。仅当前工作区的内置管理员可以管理邮件服务。
邀请链接继续使用 `AGENTOS_PUBLIC_BASE_URL` 指定的前端地址。
升级已有部署时，请先按[邮件配置升级说明](docs/workspace-invitation-email.md#已有部署升级)
移除旧的 SMTP 环境配置，再执行数据库迁移。

### 工作区模型管理

已有库先按启动说明升级到最新迁移版本。
`0024_admin_model_management` 撤销自定义角色的模型管理授权，降级不会自动重新授权。
API 与所有执行进程须配置相同的 `AGENTOS_MODEL_ENCRYPTION_KEY`（独立 Fernet 密钥）。
新接入或重新保存的模型密钥以密文存储，原有明文在下次保存时转换。妥善备份密钥，
直接替换会导致已保存的密文无法读取。

工作区系统管理员在「工作区管理 → 模型管理」填写服务地址和密钥，选择上游模型或手动输入 ID。
一次最多接入 20 个对话模型，每项单独保存在 `agent.model_providers`，整批测试通过后才写入。
同名模型可以使用不同连接，建议设置不同的显示名称。修改地址或供应商时须重新提供密钥。
对话流式调用走 Anthropic 原生接口或 OpenAI Responses 接口，具体供应商须支持对应接口。

自动探测读取模型元数据，未声明档位时可手动指定。主动验证会发送真实生成请求，可能计费，
每次输出上限读取 `AGENTOS_LLM_PROBE_MAX_TOKENS`。请求通过仅表示上游接受对应参数。
DeepSeek 的流式请求和输入计数通过 `reasoning.effort` 传递强度，快速档使用 `none`。
支持多档时按上游能力提供 `low`、`high`、`max`，历史 `medium` 和 `xhigh` 均视为 `high`。
切换供应商时保留正文与工具记录，仅回传来源匹配的思考块。
成员通过 `/models/capabilities` 读取已启用对话模型及档位，不返回密钥和服务地址。
会话手动选型优先，其次使用 Agent 绑定，未指定时沿用个人偏好、场景和工作区默认解析规则。
Agent 或场景仍引用的模型须先解除绑定再停用或删除。

### 个人模型用量

在头像菜单打开「我的模型用量」，可按日、周、月查看当前工作区内自己的各模型用量和请求明细。
展开调用明细，选择「筛选同一会话」或「筛选同一回合」，可查看所选日期和筛选条件下的
全部请求小计及分场景用量。达到输出上限的请求会单独标明。
已有库按部署流程升级到 `0023_model_usage` 或更新版本。采集从启用后开始，不回填历史估算值。
接口、指标计算方法、实测结果和性能验证命令见[个人模型用量统计方案](docs/model-usage-design.md)。

### Team 与 Mailbox

Team 的内部通信统一经过 [Mailbox](docs/team-mailbox-design.md)。
用户选择工作区 Team（`/api/team-definitions`）后，每条发言按冻结名单独立排队。
默认 Team 和临时 `@Team` 都先由系统主 Agent 担任的负责人（`lead`）处理。
普通聊天、应用开发、正式应用运行和本体在线配置共用这一机制。

负责人先在正常的 ReAct 循环中理解请求，可直接回答、澄清需求或自行使用获授权的工具。
例如，收到“你好”时直接回复。询问“上一轮谁参与了”时，可用
`ListMessages(previous_task=true)` 核对同一上下文的上次任务，无须唤醒成员。
确需协作时，负责人用 `TeamDelegate` 选择一个或多个席位，通过 Mailbox 派发任务和验收要求。
成员在独立激活中收信、工作和回信。投递后负责人可继续工作，随时追加分工或用
`SendMessage` 补充要求。新回信在后续模型请求前送达。没有其他工作时，负责人可用
`TeamWait` 等待下一次回信。正常收尾或挂起前，运行时收齐在途回执。

独立审查由负责人按需安排。负责人对每项成功交付记录采纳情况和依据，复核时区分实际审查的构建。
本轮意图由负责人判断，委派和写入沿用已有工具权限和审批要求。
上轮遗留问题、成员建议和分工中的 `requires_changes` 都不能授权修改草稿。
分工、审查和 Workflow 交接规则详见[应用会话](docs/application-sessions.md)。

独立运行的 Team 和 Workflow 成员在调用需要对账或禁止重放的工具前先提交调用意图。
恢复时如果无法确认副作用，运行转入人工处理，避免重复执行。

通过 `TeamSpawn` 建立的常驻队友使用同一邮箱机制。普通邮件可在负责人空闲时触发自动回合。
用户选择 Team 的分工和回信绑定本轮，由本轮负责人处理，不再触发额外回合。
排查成员是否执行时，按本轮 ID 查看 `runtime.team_messages` 和 `runtime.team_activations`，
再按激活 ID 关联 `runtime.team_member_messages`。仅创建团队或预建名单不会产生这些记录。

接口文档在 `/docs`。

## Docker Compose

[docker-compose.yml](docker-compose.yml) 一次启动六个服务。PostgreSQL、Redis、NATS JetStream
和 MinIO 使用各自的数据卷，仅 API 对本机开放 `127.0.0.1:8000`。两个后端进程复用同一份镜像。

| 进程 | 入口 | 职责 |
|---|---|---|
| `api` | `python main.py` | HTTP、SSE、Agent 运行、数据集任务、本体、记忆、应用构建、沙箱维护、定时调度和清理 |
| `pipeline-executor` | `python main.py pipeline-executor` | 消费 `pipeline.task.execute`，执行流水线并入湖。单进程并发由 `AGENTOS_PIPELINE_EXECUTOR_CONCURRENCY` 控制，默认 2 |

### 首次配置

在项目根目录用[配置示例](.env.compose.example)生成独立的 `.env.compose.local`。
本地直接运行 Python 仍使用原来的 `.env`。Compose 使用独立数据库，不会迁入宿主机数据。

已有 `.env.compose.local` 时请保留原密码和密钥并跳过生成。旧版配置需删除 `COMPOSE_FILE` 行，
沿用 `agentos-dev` 项目名和原数据卷。已有加密数据必须使用对应的原始密钥。

```bash
python3 - <<'PY'
import base64
import secrets
from pathlib import Path

config = Path(".env.compose.example").read_text()
for key in ("POSTGRES_PASSWORD", "AGENTOS_MINIO_SECRET_KEY", "AGENTOS_JWT_SECRET_KEY"):
    config = config.replace(f"{key}=\n", f"{key}={secrets.token_hex(32)}\n")
for key in ("AGENTOS_MODEL_ENCRYPTION_KEY", "AGENTOS_DATASOURCE_ENCRYPTION_KEY"):
    value = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    config = config.replace(f"{key}=\n", f"{key}={value}\n")
path = Path(".env.compose.local")
path.touch(mode=0o600, exist_ok=False)
path.write_text(config)
PY
```

### 启动和停止

```bash
docker compose --env-file .env.compose.local up -d --build
docker compose --env-file .env.compose.local ps
docker compose --env-file .env.compose.local logs -f api pipeline-executor
```

访问 `http://127.0.0.1:8000/docs`。停止服务并保留数据卷使用
`docker compose --env-file .env.compose.local down`。

默认 `host` 沙箱在容器内以后端用户身份执行命令，缺少用户隔离，仅供可信开发使用。
切换到 Cube 时，配置容器可达的控制面和代理地址，并为每个独立数据库分配唯一的
`AGENTOS_SANDBOX_DEPLOYMENT_TAG`，避免看护任务误回收其他部署的沙箱。
如果默认 MinIO 镜像不可用，可将 `MINIO_IMAGE` 改为包含 `mc` 的可用镜像。

### 依赖和可选服务

| 依赖 | 何时需要 |
|---|---|
| PostgreSQL 15+ | 两个进程启动时检查，空库需要建表和启用 `pg_trgm` 的权限。已有库按上面的迁移说明处理 |
| Redis | API 启动必需，提供事件流、应用构建日志、缓存与协调 |
| NATS JetStream | 后台任务派发和消费必需。后端自动创建或核验工作队列，执行器缺少 NATS 地址会退出 |
| MinIO | 附件、数据集文件、流水线文件和应用制品。使用 S3 端口，首次写入会按需建桶 |
| 沙箱驱动 | API 启动时校验。应用开发、构建和独立验收需要外部 CubeSandbox 及[兼容的运行镜像](deploy/cube-template/README.md)。草稿源码使用 [JuiceFS 持久卷和专用 MinIO 桶](docs/application-juicefs.md)。开发实例的初始化助手需要执行 `/usr/bin/mount --bind`，将依赖和构建产物放在沙箱本地盘 |
| 模型服务 | 所有模型端点和调用策略由工作区管理员在模型管理页面维护 |
| Neo4j、n8n、SMTP、MCP Server | 分别按需接入图投影、n8n 流水线、邮件邀请和远程工具 |

API 完成初始化、`/docs` 返回 200 后，Compose 才启动执行器。HTTP 健康检查无法确认队列消费状态，
排查积压时还需检查 JetStream 和两个进程的日志。`python main.py register-application-template`
是可选的一次性登记命令，创建应用时也会自动登记。

从 `0022_application_runtime` 起，新建开发实例和构建实例使用部署配置
`AGENTOS_CUBE_TEMPLATE_ID`。工程模板版本、源码、锁文件、保护清单和 SDK 仍按应用版本读取。
替换兼容镜像无需重存旧草稿或重新发布。部署前请按[升级说明](deploy/cube-template/README.md#升级模板)
核对运行用户、工具链和依赖缓存。

## 后台任务

项目使用 [NATS 官方 Python SDK](https://nats-io.github.io/nats.py/) 的 JetStream 工作队列。
API 进程启动时统一注册持久拉取消费者，多个实例共享消费进度。下表省略部署前缀。

| 主题 | 处理方式 |
|---|---|
| `dataset.import`、`dataset.migrate` | 提交导入或迁移记录后派发，按任务 ID 和阶段执行 |
| `dataset.version_changed` | 根据版本发布或审核通过事件自动灌入，跳过旧版本和已完成的映射 |
| `ontology.evaluate` | 评估本体变更、发布、哨兵启用和到期计划 |
| `memory.extract`、`memory.dream` | 认领指定记忆任务。首次提取就地执行，重试和整理交给队列 |
| `application.build` | 认领构建记录并生成预览 |
| `sandbox.watch`、`sandbox.release` | 看护后台命令、销毁沙箱或删除快照 |
| `pipeline.task.execute` | 由独立的 `uv run python main.py pipeline-executor` 进程消费 |

至少一个 API 实例需启用 `AGENTOS_ONTOLOGY_WORKERS_ENABLED` 才能执行自动灌入和哨兵评估。
新建工作队列默认保留消息 7 天，按 `Nats-Msg-Id` 在 10 分钟窗口内去重。消费者处理成功后确认，
临时失败时请求延迟重投，长任务定期续期。业务侧仍须通过任务状态、租约或版本校验处理重复投递。

### 长期记忆的提取与召回

工作区内置管理员可在「管理工作区 → 长期记忆」修改策略，保存后对当前工作区生效。
该权限不可转授，也不赋予管理员读取其他成员个人记忆的权限。新工作区默认开启以下四项能力。

- 记忆召回控制对话中是否注入相关记忆，关闭后续跑和子代理也不再注入已冻结的记忆。
- 自动提取在轮次完成后保存通过校验的记忆。关闭时同时关闭自动整理，已有记忆仍会保留。
- 自动整理在提取成功且条目数量、会话数量和时间间隔满足条件后触发。
  排队中的提取或整理任务执行时会核对工作区策略，模型返回后写入前再次核对。已停用的任务结束且不重试。
- 自动清理每小时扫描一次。归档记忆默认保留 90 天，成功或已终止的任务默认保留 30 天。
  可分别设为 0 至 36500 天。0 天代表立即到期，下次扫描时可永久删除。
  已有个人记忆空间单独指定的保留天数继续优先。关闭自动清理会停止该工作区的定期删除。

模型及各场景的最大输出仍在「模型管理」中配置。召回、提取、整理的运行预算、
重试次数与扫描间隔集中在 [memory/policy.py](memory/policy.py)。

同一工作区内，每个用户的记忆按用途隔离。服务端以轮次开始时的绑定为准，先限定范围，
再由选择器判断相关性。普通新会话只会看到命中的长期用户偏好。

- `user` 仅保存适用于不同项目的个人偏好。
- `application` 保存应用约定和稳定项目资料。同一用户在绑定同一应用的其他会话或版本中可复用。
  绑定失效或无法确认应用时，只允许召回用户偏好。
- `session` 保存普通会话自己的项目约定。临时任务、开发进度和一次性要求只留在对话历史。
- `unassigned` 保留缺少可靠归属的条目，包括手动创建且未指定应用的非偏好资料。
  这些条目可在记忆管理中查看，不参与自动召回和后台整理。

主代理和子代理仅接收本轮实际命中的正文，未命中时记忆用量为零。词法降级仍使用同一批候选。
后台提取只读取相同上下文的消息，自动整理按范围分批执行，不跨范围合并或替代条目。
同一会话内切换应用时，原有对话和压缩历史继续保留。

提取个人偏好和可复用的纠正时，系统逐句核对本轮已认领的用户原文，包括运行中追加的发言。
队友邮件、后台通知、Hook 上下文、助手转述和没有原始输入的历史消息都不能单独作证。
模型只看到记忆目录摘要。补充既有主题时由服务端保留旧正文并追加新事实，
明确推翻旧事实时保留修订和替代关系。目标已变化、证据缺失或更新意图冲突时跳过对应候选。
详见[记忆提取与写回](docs/agent-architecture.md#记忆提取与写回)。

#### 迁入长期记忆策略

已有库升级至 `0029_workspace_memory_settings` 前，先将旧部署实际生效的 MEMORY 配置段
单独保存到受保护的临时文件，对照 `.env.example` 从运行环境和项目 `.env` 移除旧配置。
升级时传入临时文件的绝对路径，核对工作区设置后删除临时文件。

```bash
uv run alembic -x memory_env=/absolute/path/previous-memory.env upgrade head
```

迁移只为尚无记忆策略的工作区写入旧配置，保留其他工作区设置。原来全量启用的召回和整理
继续开启，部分灰度的功能先关闭并提示管理员确认，避免扩大使用范围。整理还要求提取已开启。
未提供文件时按旧模板迁移，召回和整理关闭、提取和清理开启，保留期限为 90 和 30 天。
降级会移除管理权限并保留工作区策略，便于再次升级。首次空库部署无需导入旧配置。

迁移 `0019_memory_extraction` 软删除过去只统计候选的任务，
保留原幂等键和审计摘要，并终止尚未完成的此类任务。升级不会重放历史会话。
迁移 `0020_memory_scope` 按来源消息、轮次、用户、工作区和应用版本回填范围。
来源缺失、冲突或无法核验的条目保留原文并归入 `unassigned`。旧轮次冻结的目录仅供审计，
续跑和子代理不会复用带旧目录的记忆。不同范围可以有同名记忆，降级前需先处理仍在使用的同名项。

### 数据任务的执行与恢复

SQL、Python 和 n8n 任务先在短事务内认领任务，提交运行记录和 6 小时执行租约，再执行引擎。
等待源库、脚本或 Webhook 返回时不占用业务库连接或行锁。执行器在事务外分批校验、转换和排序，
大批次使用本机临时文件。写入前重新检查租约、任务配置、发布版本和目标数据集，SQL 任务还会
复核数据源授权及连接版本。入湖数据、变更集、版本、增量水位和成功状态在同一事务中提交。

- **定时触发**按任务、计划版本和调度时隙去重。上次运行未结束时跳过重叠触发，
  运行期间积压的消息也不补跑。调整执行配置、启停或改绑会使旧消息和在途结果失效。
  各 API 实例每 5 分钟核对一次调度计划，未变更的任务保留下次执行时间。
- **手动触发**使用 `POST /api/pipeline-tasks/{task_id}/trigger`。可选请求头
  `Idempotency-Key` 接受 UUID，响应返回 `trigger_id`。同一操作重试应使用同一账号、
  同一任务、同一 UUID 和相同的 `full_refresh`。未传请求头时每次请求生成新标识。
  已建档的触发不会再次运行，主动重新执行请使用新的 UUID。
- **失败恢复**先回滚写入，再用独立事务记录失败并释放租约，保留原水位。执行器异常退出时，
  有效租约内的重投不会重复取数。租约到期后，下一次新触发可接管，或由 API 每 5 分钟执行的
  对账结束失效运行。旧执行器迟到的结果不能覆盖新运行。

已有库升级时，先停止旧版调度派发，等在途任务结束并停止旧执行器，再执行
`uv run alembic upgrade head`，确认包含 `0014_task_run_row_limit` 后启动新版 API 和
`uv run python main.py pipeline-executor`。升级前已派发的消息只匹配初始计划，
缺少触发人信息的旧手动 SQL 消息需要重新发起。此次升级无需调整数据库超时或执行器并发。

### SQL 流水线与任务池同步

业务 SQL 只需选出要同步的列和业务范围。例如 `SELECT id, name, updated_at FROM employees`。
预览默认保留 100 行，源端多取一行判断是否截断，列类型建议从同一次查询获取。
发布前使用暂存的预览检查字段是否覆盖全部输出列，并检查样本的类型、非空和主键约束。
校验和发布均不重查源库。空结果不能发布。预览不会写入数据集，也不会推进任务水位。
样本以外的类型错误、空值或重复主键会在正式同步时按字段契约和入库策略逐批处理。

在任务池选择已发布的流水线，按需要设置增量字段。首次从历史数据起点读取，之后从成功提交的
水位续读。每次执行的各批数据一起提交，最多生成一个版本。任一批失败只回滚本次执行。
未设置增量字段时，每次都读取完整查询结果。

#### 每次任务最大同步条数

有契约主键的 SQL 增量任务可设置 `max_rows_per_run`，适用于追加、主键更新和追加去重。
新建时省略默认 10,000 条，界面留空或传 `null` 表示不限。升级前的任务保留原水位、默认不限。
编辑时省略字段保留原值，传正整数调整上限，传 `null` 取消。仅调整上限不会重置增量水位。

例如，按唯一递增 ID 同步 456,000 条历史记录，每次最多 10,000 条、每批 1,000 条。
首次执行处理 10 批，第二次从第 10,001 条开始，共需 46 次成功执行。手动执行与定时调度
都只处理一轮，剩余数据等下次触发。上限按参与本次同步的源行数计算，去重、边界重读和
未变化的记录也占用额度。源端额外探测一行判断是否还有后续数据，这一行不入湖、不推进水位。
执行历史及审计中的 `has_more` 表示是否还有后续数据，未启用上限时为 `null`。

若同一时间戳的记录跨多次执行，系统同时保存末行主键以继续读取。增量列与主键的组合应在源库
排序规则下唯一。追平后会重新检查最后一个水位的记录。分页途中才写入、排序位置早于已读位置
的记录可能漏过，需要定期对账。手动全量回填仍需完整结果，超限时整次拒绝写入，
可调整上限后再试。全量覆盖、无主键、未设置增量字段、Python 和 n8n 任务不支持此上限。

| 入库策略 | 使用场景 | 已有记录的处理 |
| --- | --- | --- |
| 全量覆盖 | 完整快照 | 移除本次没有的行。默认跳过空结果，不能配合增量读取 |
| 追加 | 只增加新记录，例如单调递增的员工 ID | 有主键时遇到重复键会失败，无主键时保留重复行 |
| 主键更新 | 已有记录可能变化 | 按主键新增或更新，未返回的行保持不变。可用软删除字段标记删除 |
| 追加去重 | 来源可能重复发送相同记录 | 整行相同只保留一次，同一主键内容冲突会失败。无主键时需要比对历史行 |

只同步新增员工时可用 `id` 作主键和增量字段。要同步改名、调岗等更新时，保留 `id` 作主键，
改用每次修改都会更新的 `updated_at` 作增量字段，选择「主键更新」。平台会重读时间边界，
处理相同时间戳的新增行。早于水位的补录和源端物理删除需要额外对账。大表建议在源端为游标和
主键建立合适的索引。首次同步和全量覆盖可能较慢，执行环境需留有临时排序的磁盘空间。

新查询无需添加分页。启用增量时，简单单表查询末尾无排序、无偏移的 `LIMIT 100` 会按旧预览
写法处理，改为每批 100 行。其余顶层分页需要移除，业务上确需限定范围时可放入子查询。
没有启用增量的查询保留原有限量。旧版任务首次恢复时会重新核对历史数据，普通追加只跳过
本次恢复中主键和内容都相同的已入库记录。无主键的旧追加任务需要先选择可识别重复记录的策略。

### 本体导入与导出

在本体详情或画布中选择「导出」，保存 AgentOS JSON 文件。在本体列表或画布选择「导入」，
核对预览中的数量、目标数据集和校验结果后确认。导入创建新本体并发布 v0，重名时追加序号，
已有本体不会被覆盖。导出需要 `ontology.read`，预览和确认导入需要 `ontology.write`。

| 导出内容 | 当前发布 | 草稿及历史版本 |
| --- | --- | --- |
| 基本信息、对象和关系类型、属性、动作、规则、函数 | 包含 | 包含 |
| 已保存的画布布局、版本哨兵、对象映射、关系映射 | 包含 | 包含 |
| 对应版本的语义画布与业务文档 | 包含 | 包含 |
| 当前对象与关系实例、绑定当前发布的动态哨兵 | 包含 | 无独立运行态 |

文件可能包含业务数据和动作配置，请妥善保管。导入时重新生成内部 ID、实例键和关系端点，
保留业务主键、属性值及计算结果。哨兵初始停用，动态哨兵须重新试跑。文件不复制源数据集、
历史版本树、会话、审批状态或执行记录。映射默认按 ID 关联当前工作区数据集，跨工作区时
可重新选择目标数据集。导入会检查列名和审核状态，映射初始待灌入，已有实例直接从文件恢复。

1. `GET /api/ontologies/{id}/export?download=true` 下载文件。省略 `download` 使用统一响应外壳，
   可传 `version_id` 指定版本。新版文件为 `ontology-structure` 第 2 版。
2. `POST /api/ontologies/import/preview` 以 JSON 文件内容作为请求体，返回名称、数量、
   数据集绑定、提示及校验问题。需要重绑时，在请求顶层加入 `dataset_bindings`，
   以源数据集 ID 为键、目标数据集 ID 为值。预览不写库。
3. `POST /api/ontologies/import` 提交同一请求体，重新校验并一次性写入。仍可导入 AgentOS
   第 1 版的四类结构定义及布局。使用脚本转发文件时请避免将大整数转换为浮点数。

### 哨兵变化执行链

在本体管理中打开当前发布的图谱，展开右下角快捷入口，选择「哨兵引擎」。面板每 10 秒
刷新一次，标签页隐藏时暂停。查看需要 `ontology.read`，手动触发和重放需要
`ontology.execute`，调整运行开关需要 `ontology.manage`。版本已切换或本体归档后请重新打开图谱。

已有开发库从 `0009_ontology_domain_code` 升级时，先暂停 API 和后台进程，执行
`uv run alembic upgrade head`，确认版本为 `0010_sentinel_cdc_outbox` 后启动新版进程。
至少一个 API 实例启用本体 Worker。若 NATS 配置了访问控制，除原有 JetStream 消费者信息查询
和工作队列权限外，还要允许 API 向
`_AGENTOS_PROBE_{prefix}.{stream}.{durable}.{name}` 发送请求、Worker 订阅该主题，
以及通过 `_INBOX.>` 接收和回复请求。哨兵使用 `agentos-ontology-evaluate` 和
`ontology.evaluate` 作为 durable 和 name。状态查询不会创建流或消费者。

对象、关系变更和发布、启用、定时扫描等评估任务写入同一事务中的
`ontology.ontology_sentinel_cdc_outbox`。定时扫描覆盖内置和动态哨兵。后台派发器仅投递
已提交的事件 ID，Worker 按当前发布和启用代次校验。评估结果、站内通知和完成状态一并提交。
同步灌入在原事务内完成评估并记录完成状态，手动触发同步返回结果，后续变化再进入队列。
外部 Webhook 仍在数据库提交后发送，进程此时中断可能漏发，重放事件不能保证外部效果只发生一次。

| 面板状态 | 含义与处理 |
|---|---|
| 待处理 `pending` | 等待派发或认领。已投递未认领时，按 `AGENTOS_TASK_RECOVERY_INTERVAL_SECONDS` 的 1、2、4、8、16 倍递增等待，之后保持 16 倍。同一轮补发沿用消息去重键。 |
| 投递中 `held`、执行中 `processing` | 投递租约 60 秒，执行租约 600 秒。后台跳过仍被事务锁定的记录，在租约过期后回收失联任务。 |
| 待重试 `retry` | 投递未获确认或评估事务回滚，5 秒起指数退避，最长 300 秒。 |
| 死信 `dead` | 投递或评估尝试达到 10 次仍失败，或事件数据无效。先核对最近错误、Worker 和服务日志，解决原因后按事件 ID 重放。 |
| 已完成 `completed` | 包含已提交但部分动作失败的事件，详情见触发日志。为防止重复执行已成功动作，此类事件不自动重放。超过 7 天的完成记录定期软删除，清空载荷和错误，保留事件 ID 和去重键。 |

面板按本体和当前发布统计，升级前的历史触发日志不会回填为新事件。队列不可用、Worker 无应答、
有死信、待重试或活动任务超过应处理时间 30 秒时标记异常。查看状态使用
`GET /api/ontologies/{ontology_id}/sentinels/cdc-status?release_id=...`。单条死信调用
`POST /api/ontologies/{ontology_id}/sentinels/cdc-dead-letters/{event_id}/replay`，
请求体为 `{"expected_release_id":"当前发布 UUID"}`。重放成功表示已重新排队，最终结果以面板和触发日志为准。

### 其他后台任务的恢复

其他主题仍在数据库提交后等待 JetStream 确认，进程在两步之间退出仍可能漏发。
记忆、应用构建、沙箱看护按 `AGENTOS_TASK_RECOVERY_INTERVAL_SECONDS`（默认 300 秒）补发逾期或失租任务。
沙箱驱动支持清单时还会核对孤儿沙箱。遇到其他任务派发未确认的错误，先核对业务状态，
再按需重试导入、手动灌入或检查快照清理结果，避免重复提交业务操作。
记忆保留清理、流水线计划与文件清理继续按时间运行，记忆清理仍用 Redis 周期锁协调多实例。

## 发送消息

接口需要带有当前工作区的 Bearer 令牌。请先在网页完成[首次初始化](#首次初始化)，
再用已加入工作区的账号登录获取令牌。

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

继续已有会话时，将示例中的 `session_id` 换成首轮返回的会话 ID。

```bash
curl -N -X POST http://127.0.0.1:8000/api/sessions/messages \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"session_id":"019b1122-3344-7556-8abc-123456789abc","content":"继续刚才的话题"}'
```

### 选择和切换执行对象

普通聊天、应用工坊开发、正式应用运行和本体在线配置都通过输入框 `@` 选择自建 Agent、
Team 或 Workflow。输入框下方保留应用选择入口，应用与执行对象可独立选择。

- `@` 只对本条消息生效，包括新会话和预建空会话的第一条消息。客户端在 `execution_target`
  里提交资源类型和 UUID，`content` 保留用户原文。
- 选中对象后，点击“设为会话默认”即可固定。未指定对象的发言沿用会话默认值，
  未设置时使用系统默认 Agent。已有会话保留原来的默认对象。
- 点击默认对象标签上的 `×` 可恢复系统默认 Agent。切换保留会话 ID、历史、应用版本及本体上下文。
  新建会话时可在首条请求中指定 `default_execution_target`。已有会话通过
  `PATCH /api/sessions/{session_id}` 设置该字段，传 `null` 即可清除。
- 有活跃轮次、待审批或排队的发言、忙碌的团队成员或相关后台命令时，切换会返回 `409`。
  资源不可用或权限不足时直接报错。

请求还支持 `model_provider_id` 和 `thinking_effort`（fast / low / medium / high / xhigh / max）。
完整示例见[发言与会话设置契约](docs/sse-frontend-contract.md#执行对象与会话设置)。
已有数据库升级前，建议先在旧版本结束在途 Team 任务和待审批的协作，暂停旧进程后
执行 `uv run alembic upgrade head`。迁移 `0016_execution_targets` 为历史发言和轮次
回填当时的执行对象，之后修改默认值不会改写历史记录。
迁移 `0017_turn_collaboration` 为轮次增加可空的协作记录。
迁移 `0018_team_mailbox` 为原邮箱增加轮次、分工、成员身份和内部交付字段。
Team 历史只读取轮次保存的协作快照，缺少快照时返回 `collaboration: null`。
升级检查和降级影响见[团队邮箱迁移说明](docs/team-mailbox-design.md#升级与降级)。

### 排队和跟随

已有活跃轮次时，新发言先排队。相同执行对象的普通发言可以在下一次模型调用前合并。
显式 `@`、Team 或 Workflow 任务、执行对象不同或错过最后一次合并时机的发言由后继轮次处理。
取消当前轮次不会取消已排队的发言。

排队时第一帧为 `input_queued`，携带 `turn_id` 和 `input_id`。当前轮次结束后，若该发言交给后继轮次，
流会发送 `run_switched`，携带新的 `turn_id`、`previous_turn_id` 和 `input_id`，再跟随后继轮次。
当 `run_end.status` 为 `awaiting_interaction` 时，本次流结束。提交人工决定后，决定接口跟随恢复的轮次。
仍待处理的独立发言可通过排队项和消息记录确认最终归属。

### SSE 事件

完整的 SSE 接口、事件字段、快照结构、续订方式和页面状态处理规则见
[前端对接契约](docs/sse-frontend-contract.md)。下表是 Agent 轮次核心事件的概览，团队通知、应用页面事件和构建日志事件也收录在完整契约中。

每帧是一行 `data: <JSON>`，事件类型放在 `type` 字段；长时间没有事件时会发 `: heartbeat` 注释行保活。
事件类型和产出者归属规则以完整对接契约及 `core/events.py` 为准。

| 类别 | type | 说明 |
|---|---|---|
| 执行边界（RunEvent） | `run_started`、`run_end` | 新运行以带 `turn_id` 的 `run_started` 开始；发言注入已有轮次时先收到 `input_queued`，切到认领该发言的后继轮次时收到 `run_switched`。`run_end` 的 `status` 取 completed / awaiting_interaction / failed / interrupted / needs_attention。 |
| 会话级（RuntimeEvent） | `session_ready`、`task_snapshot`、`collaboration_progress` | 会话元信息、任务全量快照和本轮协作进度 |
| 产出者事件（StreamEvent，`EventType`） | `turn_start`、`turn_end`、`block_start`、`block_stop`、`thinking_delta`、`text_delta`、`tool_use`、`tool_result`、`interaction_request`、`error`、`workflow_progress`、`context_usage` | 带 `session_id`、`sequence`；主线帧（主 Agent、Workflow 编排者、队友激活流）不带归属，子运行帧（子代理、Workflow 成员）的 `type` 为 `subagent_event`，原事件名放在 `sub_type` |

```text
data: {"type":"text_delta","session_id":"019b1122-3344-7556-8abc-123456789abc","sequence":5,"block":{"index":0},"text":"你好"}
data: {"type":"subagent_event","sub_type":"text_delta","session_id":"019b1122-3344-7556-8abc-123456789abc","sequence":9,"parent_id":"toolu_01A","sub_run_id":"run-019b1122-3345-7667-babc-123456789abc","agent_id":null,"agent_name":"Explore","block":{"index":0},"text":"共 12 处"}
```

- Team 协作时通过 `collaboration_progress.data` 推送完整快照。`members` 保留各席位当前或最近的分工，
  `history` 保留同轮此前的分工。`mailbox` 按投递顺序列出邮件，按 `assignment_id` 关联任务和验收记录。
  成员在独立激活流中运行。实际派发后才展示协作卡，负责人独答时只展示普通对话和本轮执行对象。
- 子运行帧在 `sequence` 之后带 `parent_id`（Agent 子代理为父调用 `tool_use` 的 `tool.id`，Workflow 成员为 `member:{agent_id}`）、
  `sub_run_id`（`run-{子运行记录ID}`，与 `GET /api/teams/subagent-runs` 的 `sub_run_id` 同源）、`agent_id`（内置子代理为 null）与
  `agent_name`（显示名），再平铺与主线同名事件相同的载荷。`sub_type` 为 turn_start 时另带 `task`（Workflow 仅显示任务摘要）。
  子运行不产出 `interaction_request`、`workflow_progress` 或 `context_usage`。
- `workflow_progress` 只出现在 Workflow 会话里：`progress.phase` 取 member / routing / merging，
  `progress.status` 取 running / done / failed；member 阶段带 `agent_id` 与 `member_id`（即该成员子运行帧的 `parent_id`），
  用来把子运行挂到工作流图的成员节点。
- `interaction_request` 表示本轮挂起、等待人工答复，此时 `run_end` 的 status 为 awaiting_interaction。

主 Agent 将 `context_usage` 追加到会话现有的 SSE 流。每帧用 `session_id` 和 `sequence` 定位，
`context_window` 是最近一次模型调用的完整快照。工具执行后的下一次调用会生成新的快照，前端按序覆盖显示。
轮次执行中从 `run_snapshot.state.context_usage` 恢复，`state.context_usage_sequence` 是该快照的原始序号。
已结束的轮次优先使用 `active-turn` 的 `context_window`，事件流过期后也能恢复本轮最后一次已提交的用量。
手动压缩生效后 `context_compacted` 为 `true`，即使预览为空也不再显示压缩前的旧值。

```json
{
  "type": "context_usage",
  "session_id": "019b1122-3344-7556-8abc-123456789abc",
  "sequence": 17,
  "context_window": {
    "model_id": "example-model",
    "capacity_tokens": 200000,
    "compact_threshold_tokens": 150000,
    "capacity_source": "endpoint_metadata",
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

- 主 Agent 按完整输入判断是否自动压缩。输入超过 `compact_threshold_tokens` 时尝试摘要当前轮之前的历史，
  阈值取容量的 75%，容量未知时取 50,000。容量已知时，输出上限取配置值与剩余容量中的较小值。
- `phase` 随调用从 `assembling` 进入 `generating`，随后进入 `tool_running` 或 `completed`。
  生成中的文本和思考增量每隔至少 250 毫秒更新一次输出估算，结束时按模型返回的 `usage` 分别校准输入和输出。
  `total_tokens` 为输入与当前输出之和，输入未知时为 `null`。窗口剩余量为 `max(0, capacity_tokens - total_tokens)`。
- 窗口容量只读取本次实际调用模型的元数据。先查询模型详情，缺少窗口字段或不支持详情接口时，
  再从模型列表中查找同名模型。来源为 `official_api` 或 `endpoint_metadata`。模型未声明容量或查询失败时，
  容量及来源均为 `null`。旧手填值、型号规格表和最大输出限制均不参与容量计算。
- `skills` 统计本次注入的 Skill 目录，`mcp` 统计本次发送的 MCP 工具名称、说明和入参定义。`tools` 统计其他工具定义，
  `memory` 只统计本次注入的记忆正文，未命中时为 0。工具返回、读取进历史的 Skill 正文和附件内容计入 `conversation`。
- 分项按实际组装的内容在本地估算，合计对齐 `total_tokens`。无法计量内联图片时，等待供应商上报输入再显示总量和分项。
  计算规则、恢复顺序和压缩接口见[上下文窗口前端对接](docs/context-window-frontend.md)。
- 现有数据库部署前需执行 `uv run alembic upgrade head`。迁移 `0015_turn_context_usage` 为
  `runtime.session_turns` 增加可空的 `context_usage` 列，旧轮次不回填供应商用量。

相关接口：

- `GET /api/sessions/{session_id}/active-turn` 查询最新轮次、执行状态、持久化窗口和手动压缩标记。
- `GET /api/sessions/{session_id}/turns/{turn_id}/subscription`：断线重连。先发一帧 `run_snapshot`，再接着推送后续事件。
- `POST /api/sessions/{session_id}/turns/{turn_id}/cancel`：取消执行中或排队待执行的轮次；已排队的发言不受影响，由后继轮次处理。
- `POST /api/sessions/batch-delete` 删除一个或多个会话。请求体为 `{"ids":["会话 UUID"]}`，批量删除时在数组中传入多个 ID。
  重复 ID 只处理一次，任一会话无写权限则整批失败。成功时 `data.deleted` 返回实际删除数量。
- `POST /api/interactions/sessions/{session_id}/requests/{request_id}/resolve`：提交人工交互的决定。决定记下即返回，
  请求里不执行工具；本进程接着执行，流从新的 `run_started` 跟随到它的 `run_end`。
  同一决定重复提交只生效一次（返回现状），不同决定 409；已决定、还没执行的轮次可以用取消接口停止。
- `GET /api/teams/stream?session_id=` 推送 `team_activation` 和 `team_lead_turn` 通知。
  前者带 `activation_id`，本轮协作还带 `turn_id`、`assignment_id`。后者带普通邮件触发的自动回合 ID。
  每帧带 `cursor`，重连时用 `after` 续订。
- `GET /api/teams/activations?session_id=` 查询最近的队友激活。
  `GET /api/teams/activations/{activation_id}/subscription?session_id=` 订阅某次激活的独立事件流。
- `GET /api/teams/messages?session_id=` 查询会话消息，协作邮件只返回公开摘要和关联信息。
  会话历史中的团队卡片读取 `GET /api/sessions/{session_id}/turns` 返回的 `collaboration`。
- `POST/GET /api/team-definitions`、`GET/PATCH/DELETE /api/team-definitions/{definition_id}`：工作区的 Team 定义
  （写操作要求工作区 owner/admin），与 `/api/teams` 下按会话的运行时团队接口不是一回事。

客户端断开只会停止推送，后台执行不受影响。

## 工作区资源管理接口

列表分页、群组创建时间筛选、群组批量邀请和部门批量启停见[接口对接说明](docs/workspace-resource-list-api.md)。

## 测试

```bash
uv run pytest
```

PostgreSQL 集成测试使用 `AGENTOS_TEST_DATABASE_URL` 指向的专用库，库名必须与开发库不同。
`tests/conftest.py` 为每个数据库用例开启事务并回滚。未配置专用库时会跳过相关用例。
首次运行前准备独立的空测试库，使用与应用启动相同的初始化入口建表。
下面的命令只连接专用测试库，不改写配置。

```bash
uv run python - <<'PY'
import asyncio

from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from core.config import settings
from database.bootstrap import initialize_database
from database.engine import connect_args

async def main() -> None:
    if not settings.test_database_url:
        raise RuntimeError("请配置 AGENTOS_TEST_DATABASE_URL")
    url = make_url(settings.test_database_url)
    if url.get_backend_name() != "postgresql" or not url.database:
        raise RuntimeError("请配置专用的 PostgreSQL 测试库")
    if url.database == make_url(settings.database_url).database:
        raise RuntimeError("测试库必须与开发库使用不同的数据库名")
    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        await initialize_database(engine)
    finally:
        await engine.dispose()

asyncio.run(main())
PY
```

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
