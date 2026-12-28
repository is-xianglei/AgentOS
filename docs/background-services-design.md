# 从 AgentOS API 拆出六个后台进程

**状态**　设计提案，尚未实施。下文的六个新命令、两个新主题和三个新字段均为拟议改动。

## 1. 目标与边界

沿用一个代码库、一份镜像和现有 PostgreSQL、NATS JetStream、Redis、对象存储。
应用构建、数据集、本体、记忆、流水线调度和沙箱维护各有独立命令，能分别启动、停止、发布和观察。
算上已有 API 和流水线执行器，完整部署共八种常驻进程。API 重启期间，已投递且无需回调 API
的任务应继续执行。重启单个 Worker 不应断开 API 上的 SSE。

首版保留 Agent、SubAgent、Team、Workflow 的本地执行、取消和事件流。保留独立的
`pipeline-executor` 和一次性命令 `register-application-template`。
过期附件清理 `start_file_cleanup()` 仍归 API，应用构建和记忆各自的清理随所属 Worker 迁移。
不改变 HTTP 路径、响应结构、SSE 协议或现有任务的消息格式。

### 进程和消息归属

以下为 `uv run python main.py` 后的参数，容器内省去 `uv run`。主题省略部署前缀。
首版每种角色各启动一个实例。标为新增的主题只传标识和类型，业务状态从数据库读取。

| 命令参数 | 消费主题 | 本进程负责的工作 |
| --- | --- | --- |
| 无参数 | `sandbox.wake`（新增） | HTTP、SSE、业务写入与派发、Agent 执行、接收沙箱唤醒、过期附件清理 |
| `application-worker` | `application.build` | 构建预览、续租、构建恢复、历史产物回收、退役开发卷清理 |
| `dataset-worker` | `dataset.import`、`dataset.migrate` | 导入检查与提交、迁移 |
| `ontology-worker` | `dataset.version_changed`、`ontology.evaluate` | 自动灌入、哨兵评估、到期扫描、CDC 发件箱派发、事件清理 |
| `memory-worker` | `memory.extract`、`memory.dream` | 提取重试、整理、失租补发、保留策略清理 |
| `pipeline-scheduler` | `pipeline.schedule.changed`（新增） | 加载和刷新计划、定时派发、运行对账。单实例 |
| `sandbox-worker` | `sandbox.watch`、`sandbox.release` | 命令看护、资源释放、失联恢复、孤儿对账、补发唤醒 |
| `pipeline-executor`（已有） | `pipeline.task.execute` | 认领、执行流水线并入湖 |

原来 API 消费的九个主题全部迁出。API 仅为仍在本地执行的 Agent 接收新的沙箱唤醒消息。
`dataset.version_changed` 按实际副作用划归本体进程，与自动灌入和哨兵开关保持一致。

```mermaid
flowchart LR
    API["API 与 Agent 运行时"] -->|提交后派发| Q["NATS JetStream"]
    Q --> A["应用构建"]
    Q --> D["数据集导入与迁移"]
    Q --> O["本体灌入与评估"]
    Q --> M["记忆重试与整理"]
    Q -->|pipeline.schedule.changed| S["流水线调度器"]
    S -->|pipeline.task.execute| Q
    Q -->|pipeline.task.execute| E["已有流水线执行器"]
    Q -->|sandbox.watch / sandbox.release| B["沙箱维护"]
    B -->|sandbox.wake| Q
    Q -->|sandbox.wake| API
```

## 2. 入口、启动和退出

现有 [main.py](../main.py) 同时承担命令解析、FastAPI 创建和后台任务组装。
即使执行 `pipeline-executor`，模块级 `app = create_app()` 也会创建应用并注册 Hook。
实施时按下列边界调整。

- `main.py` 负责解析明确的子命令。保留 `python main.py` 和 `uvicorn main:app`。
  模块被 ASGI 导入或无参数运行时才装配 API。未知命令非零退出，避免拼错命令启动 HTTP。
- 在 `runtime/` 内集中处理信号、等待停止、队列排空和异常退出。各域在现有 actions 或
  worker 模块提供进程入口，显式列出所需资源。无需引入服务框架、动态插件或六个启停开关。
  模型解析器、沙箱驱动和运行时的装配仍由 [harness/bootstrap.py](../harness/bootstrap.py) 提供。
- 每个进程初始化日志，调用 `initialize_database(engine)` 检查版本。空库初始化沿用现有事务锁。
  工具目录、官方预置、首次安装仅由 API 按原顺序执行。已有库升级由部署步骤显式执行。
- 每个进程一次性向 [core/task_queue.py](../core/task_queue.py) 注册本角色全部消费者。
  该模块已有进程级注册保护，分次调用会漏掉后续主题。沿用原有 durable 名、并发、
  最大投递次数、消息 ID、处理期间续期及成功确认规则。消费回调各自开启数据库会话。
- 启动先校验必需配置。缺少 NATS 地址的独立消费者非零退出。临时断连沿用现有重连，
  订阅建立前保持未就绪。单纯调用 `start_consumers()` 只创建异步任务，不能据此报告就绪。
  常驻循环意外退出时结束进程并让部署系统重启，不能留下存活但不工作的进程。
- 收到 SIGTERM/SIGINT，先标记未就绪，停止产生新任务和拉取新消息，再等待在途处理。
  保留队列现有的 25 秒排空时间，期间继续续租。超时取消的工作不提前 ACK。
  随后交还本进程租约、关闭各自的驱动与缓存，最后释放 NATS 连接和数据库连接池。
  即使某步启动失败，也要清理已创建的资源。API 先停止接收新唤醒、排空启动请求，再关闭本地执行。

### 各进程的特殊依赖

| 进程 | 迁移时需要保留的行为 |
| --- | --- |
| 应用构建 | [ApplicationBuildWorker](../application/worker.py) 的消费者、恢复循环和保留清理一起迁移。Worker 写 Redis 构建日志，API 仍负责读取和推流，双方分别检查并关闭连接。两端共享模板、对象存储和 Cube 配置。 |
| 数据集 | [dataset/actions.py](../dataset/actions.py) 的上传、建单、提交后派发及派发失败标记留在 API。两阶段导入、迁移的消费者在 Worker 提交成功后确认，保留原有写锁和任务状态检查。 |
| 本体 | [版本消费者](../dataset/version_consumer.py) 和 [本体循环](../ontology_runtime/actions.py) 一起迁移。首次保留 `AGENTOS_ONTOLOGY_WORKERS_ENABLED`，仅独立进程读取作启动校验。显式启动但配置关闭时清晰报错退出，禁用部署直接不启动该服务。API 的手动评估、同步灌入与 CDC 状态查询保持原样。把图驱动和缓存关闭逻辑与停止循环分离，API 和 Worker 各自释放资源。 |
| 记忆 | 先通过组装根取得 ModelResolver，创建 [MemoryWorker](../memory/jobs/actions.py)，再注册消费者。保留工作区策略、任务租约和 Redis 周期锁。首次提取仍由 [BuiltinMemoryProvider.after_commit](../harness/adapters/memory/builtin_provider.py) 在回合提交后就地执行，需重试才交给队列。全部改成异步提取会影响下一轮可见性，另行评估。 |
| 流水线调度 | 仅调度进程创建 APScheduler。手动触发由 API 直接发往已有执行器，即使调度器停机也可用。 |
| 沙箱维护 | 将 [SandboxMaintenance](../runtime/command_watch.py) 的两个消费者和维护循环一起迁移。API 仍需沙箱驱动执行工具，独立 Worker 无需启动模型、MCP 或 Agent 执行循环。 |

## 3. 流水线调度如何跨进程刷新

[当前写接口](../dataset/tasks/actions.py) 在请求提交前直接调用本进程的 `reload_task_job()`，
读接口也会查询内存里的 job。仅移动启动函数会让增删改和启停最长等到下一轮五分钟对账，
且固定间隔任务展示的下次时间可能随每次查询向后漂移。

### 计划变更

1. 任务创建、更新、删除、启停在原写事务中通过 [defer_task](../database/tasks.py) 登记
   `pipeline.schedule.changed`。载荷只含 `task_id`，消息 ID 使用事件 UUID。
   删除不一定递增计划版本，不能仅靠任务 ID 和版本去重。回滚不发送，外层提交后才派发。
2. 调度器以 `agentos-pipeline-schedule-changed` 消费，按 ID 经 TaskService 读取最新
   `ScheduleSpec`。已删除、已停用或手动任务移除 job，计划未变保留原 job，其余替换。
   乱序消息、重复消息都按当前库状态处理。读库或更新失败向队列报告可重试错误，
   不能沿用当前仅记日志就返回的处理方式。
3. 初次全量加载成功后才就绪。全量刷新和单项刷新共用进程内异步锁，覆盖读库到更新 job
  的全过程，防止旧全量快照覆盖新变更。先取得锁再创建读取会话。保留每 300 秒一次的计划同步和运行对账。
   数据库可重建计划，登记时使用 `recoverable=True`。若提交后进程退出或发布失败，
   下次成功对账修复计划。期间可能漏掉时隙，沿用现有策略，不批量补跑。
4. 保留 [TaskService.begin_run](../dataset/tasks/service.py) 的计划版本、启停、触发 ID、
   在途租约和积压检查。旧计划即使已发出也不能越过执行端校验。定时与手动消息继续使用
   `pipeline.task.execute`，现有执行器无需支持新消息格式。

首版调度器固定单副本，部署时先停旧实例再起新实例，不做滚动重叠。
共享 durable 只会把一条变更交给一个消费者，多台调度器的内存计划会不一致。
单实例停机期间不会发起新的定时任务，需监测最后成功对账时间。

### 统一下次执行时间

建议给 `pipeline.pipeline_tasks` 增加可空时间字段 `schedule_anchor_at`，保存固定间隔计划
生效的时间基准。创建或重新启用固定间隔任务、有效执行配置变更导致计划版本更新时，
在原事务重设基准。仅更名、修改描述、运行完成及周期对账不重设。其他计划无需该值。

API 和调度器共用 `dataset/tasks/` 下的纯时间计算逻辑。固定间隔取基准之后严格晚于当前时间
的首个周期点，注册 job 时显式使用同一时间。Cron 沿用上海时区和现有星期转换，
手动或停用返回空。对外继续只返回 `next_run_at`，表示按计划推算的时间，调度器健康单独展示。

存量任务原先的内存时间无法从数据库精确恢复。建议迁移时用统一切换时间初始化已启用的
固定间隔任务，首个周期可能发生一次偏移。若业务要求保持原时刻，切换前需导出旧 job 的
下一次触发时间并据此回填。上线前应列出受影响的任务，避开关键执行窗口。

## 4. 沙箱完成后如何唤醒 Agent

[命令看护](../runtime/command_watch.py) 在写入命令终态或确认沙箱丢失后调用本地
`self._wake(wakes)`。它最终进入 [dispatch_wakes](../runtime/execution.py)，在调用进程
创建 Agent 执行任务。直接搬走会让沙箱进程执行模型调用，绕开 API 的本地并发和关闭管理。

### 从沙箱 Worker 交给 API

1. 沿用 [SandboxWatchService](../sandbox/watch_service.py) 的命令所有权校验和收件握手。
   有活跃接收方时只保留原通知，没有新的 `WakeHint` 就不派发。命令正常结束和沙箱丢失
   两条路径都要覆盖。API 自己在 [SessionSandboxes.mark_lost](../harness/app/sandbox.py)
   里产生的本地唤醒保持原路径，避免双发。
2. 仅对独立看护进程拿到的每个新提示，在**提交前**经会话域或团队域 Service，
   给相应的 queued 记录写入一次性 UUID `sandbox_wake_id`。同时用 `defer_task` 登记
   `sandbox.wake`，载荷为 `kind`、`run_id`、`wake_id`，消息 ID 取唤醒 UUID。
   标记、命令终态、通知和新建运行同事务提交。Worker 取消原本的本地唤醒调用。
3. API 使用 `agentos-sandbox-wake` 消费。限定 kind 为 turn 或 activation，
   经所属域 Service 在同一行锁下校验 queued 状态及匹配的唤醒 UUID，复用现有认领逻辑。
   认领时原子清除标记，非沙箱入口认领或取消也应清除。已处理、已取消、旧 UUID 的消息
   安全确认，防止旧消息启动后来沿用相同 ID 的审批续跑。身份和工作区只从数据库读取。
4. 认领提交后由 API 的运行时启动，确认本地执行任务登记成功后才 ACK，无需等待整轮完成。
   当前 `dispatch_wakes()` 和部分启动方法捕获异常后返回，不能把无异常返回当作成功。
   实施时应复用单条认领及启动代码，让队列处理方获得明确结果。事务失败重投，
   已认领但明确启动失败则按运行类型执行失败收尾、记录事件并告警，禁止盲目重跑工具。
5. [database/tasks.py](../database/tasks.py) 的提交后派发只暂存在内存中。若提交后、
   发布前退出，命令终态已落库，重投原看护消息也可能拿不到提示。
   沙箱维护循环启动时及每个恢复周期经两个域的 Service 分批查询仍为 queued 且有标记的记录，
   按唤醒 UUID 与恢复周期组成新的消息 ID 补发。初次登记可标为可恢复。普通 queued 回合、
   审批恢复和团队协调任务不在补发范围内。

**保证范围**　上述机制覆盖提交到 API 认领之间的漏发与重复投递。API 已提交 running 后、
本地任务启动前若进程硬退出，仍有现有 Agent 运行时的崩溃窗口。重投看到 running 不能证明
执行仍活着。首版保留该限制，对长时间停在 preparing 的运行告警并人工核查，不自动重复执行。
完整接管需要另行设计 Agent 执行租约和副作用保护。

## 5. 数据、部署与运维

### 数据库变更

| 表 | 新字段 | 迁移与索引 |
| --- | --- | --- |
| `pipeline.pipeline_tasks` | `schedule_anchor_at timestamptz` | 只回填存量启用的固定间隔计划 |
| `runtime.session_turns` | `sandbox_wake_id uuid` | 可空，初始为空，给未删除、queued 且有标记的行建部分索引 |
| `runtime.team_activations` | `sandbox_wake_id uuid` | 同上，按序号分批扫描 |

分调度、沙箱两个阶段各提供独立 Alembic upgrade/downgrade，同步现有 ORM、字段中文注释和
索引定义。三个字段都放在已注册实体，无新增表。降级前排空待处理唤醒，不能直接删除待发标记。
本次设计文档不执行迁移。

### 部署核对

- 在 [docker-compose.yml](../docker-compose.yml) 中为六个角色分别声明服务，复用后端镜像、
  网络和配置。只有 API 暴露 HTTP。首次部署先完成迁移与 API 初始化，再启动各进程。
  后续重启不依赖 API 在线。API 就绪检查不能反过来等待所有 Worker。
- 各角色共享部署命名空间、NATS 流及主题前缀，按职责授予发布、消费和探活权限。
  新主题使用原有流的通配范围。API 订阅唤醒，调度器订阅计划变更。
  跨进程事件使用共享 Redis，模型相关进程使用相同的模型配置加密密钥。
- 当前本地配置使用 Cube，相关进程必须指向相同部署标签、模板和存储。
  开发 Compose 示例使用 host 驱动。[命令助手](../harness/adapters/sandbox/helper/agentos_cmd.py)
  用 PID 判断进程存活，仅挂共享目录可能误判命令丢失。开发时可在同一宿主机、同一用户下
  运行 API 与沙箱进程，共用根目录和 PID 视图。隔离容器部署优先使用 Cube。
  若保留 host 容器模式，需要验证同卷、同 PID 视图及 API 容器重建后的重连，不能只复制环境变量。
- [数据库连接池](../database/engine.py) 按进程计。按当前本地配置，每进程上限为
  `10 + 32 = 42`，八个单副本共 **336** 个理论连接，原两个进程为 84。
  这不是启动即占用的连接数。上线前按数据库可用额度、并发和管理余量核算。
  可按进程覆盖现有 `AGENTOS_DB_POOL_SIZE` 和 `AGENTOS_RUN_MAX_LOCAL_EXECUTIONS`，
  保留溢出连接数推导规则，避免为了 Worker 降低 API 的 Agent 并发。
- 首版按命令选择角色，不新增环境变量。若实施时新增或修改配置项，同步
  `core/config.py`、`.env`、`.env.example` 并复核 Compose 示例。更新 README 的启动命令、
  主题归属、本体开关、数据库升级与故障排查说明。

### 健康检查与扩容

每个进程记录角色、实例、主题、任务 ID、处理耗时与失败类型，避免记录凭证或完整消息。
用进程内订阅状态、关键循环存活状态和最近成功对账时间生成本实例的就绪信号，
可由容器内健康检查读取带时间戳的本地状态文件。每次启动先清掉旧状态，超时视为不健康。
复用 `consumer_status()` 查看整体积压、待确认、重投和消费者应答，其他副本应答无法证明本实例健康。

首发各一个副本。数据集 Worker 可先做多副本验证。其余带扫描、资源回收或租约的角色，
扩容前验证重复扫描开销以及并发回收安全性。调度器保持单实例。发布期间保留 60 秒容器退出宽限，
用在途构建、导入和命令看护实测排空时间。

## 6. 实施顺序与回滚

| 阶段 | 交付 | 放行条件 |
| --- | --- | --- |
| 1 | 命令入口、通用启停、数据集和应用构建 | API 不再消费三个原主题。重启 API 时已提交的导入、构建继续，恢复后可读结果及日志 |
| 2 | 记忆和本体 | 记忆重试、保留清理、自动灌入、哨兵 CDC 可独立运行。首次提取与同步接口行为不变 |
| 3 | 流水线调度 | 完成时间基准迁移、提交后刷新与单实例切换。执行器运行协议不变 |
| 4 | 沙箱维护 | 先部署能接收唤醒的 API，再交接看护。完成两类接收方、丢失恢复和 API 离线测试 |

每阶段使用同一提交构建镜像并保存前一版部署清单。普通持久消费者沿用相同 durable，
先让旧角色停止拉取并排空，再启新角色。调度器严格先停后启。未交接的任务留在原角色。
不删除队列或重建消费进度。已有库升级时停止相关进程，按仓库版本检查要求统一迁移和切换镜像。

回滚前暂停产生新任务，停止新调度和看护，保留新版 API 处理待发唤醒。核对数据库标记、队列
积压和在途执行，补发并处理剩余唤醒后再停 API。若无法排空，保留新字段和能处理唤醒的版本，
先修复交接。涉及迁移时在停机窗口按阶段降级到目标镜像对应版本，再恢复旧 API 内嵌任务。
旧版不会消费新主题，回滚前核对遗留计划通知并在恢复时全量加载计划。

## 7. 验收清单

- **进程隔离**　分别启动八种角色，核对消费清单、常驻循环和监听端口。API 不启动六项后台服务，
  Worker 不注册 API 路由或首次安装逻辑。单项配置缺失、异常退出和关闭期间无资源泄漏。
- **任务可靠性**　覆盖重复投递、写库失败、断连、SIGTERM 和硬退出。按域核对租约、
  任务终态、发布结果和副作用。现有提交后派发无持久补偿的路径仍需记录失败，不能承诺零丢失。
- **调度**　创建、修改、启停、删除、回滚、乱序和重复通知，覆盖 Cron、固定间隔、
  旧版本触发、对账并发和调度器重启。建议正常负载下提交到计划生效的 P95 低于 2 秒。
  中断通知后下一次成功全量刷新能恢复计划，手动触发始终绕过调度器。
- **沙箱**　验证正常结束和沙箱丢失分别通知负责人和队友。覆盖已有活跃接收方、无接收方、
  API 离线、提交后发布前退出、重复唤醒、取消、过期唤醒、启动失败。沙箱进程始终没有本地 Agent
  执行，两个 API 并发认领最多启动一次。单独验证 host 与 Cube 的命令状态识别。
- **数据与回滚**　使用 `AGENTOS_TEST_DATABASE_URL` 指向的真实 PostgreSQL 验证行锁、并发、
  软删除、部分索引和双向迁移。消息集成测试只用隔离的测试流与前缀，禁止消费部署队列。
  每阶段运行相关 pytest 和完整测试，核对 Compose 解析结果，并在隔离环境演练逐阶段回滚。
