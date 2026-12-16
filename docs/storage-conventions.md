# AgentOS 存储字典：Redis 与 MinIO

## 看到一个名字，怎么查？

在项目根目录运行。只读配置和[命名模板](../core/storage_names.py)，不连接 Redis、MinIO 或数据库，
不读取值或文件，也不判断它是否实际存在。下面的 `local-dev` 替换为当前部署的命名空间。

```bash
uv run python -m core.storage_catalog
uv run python -m core.storage_catalog 'agentos:local-dev:memory:retention:cursor'
uv run python -m core.storage_catalog 'agentos:local-dev:team:session:42:events'
uv run python -m core.storage_catalog 'agentos-local-dev-objects'
uv run python -m core.storage_catalog 'dataset/pipeline/12/'
uv run python -m core.storage_catalog 'dataset/pipeline/12/dry-run/preview-id.json'
```

例如 `memory:retention:cursor` 存的是**上一批记忆清理停下的空间 ID**，不是聊天游标；
`dry-run/` 是发布前要复核的试运行输出，不是已经入湖的数据。查桶名会列出该桶对应的所有目录。
目录以 `/` 结尾，可带或不带桶名，例如 `agentos-local-dev-objects/dataset/` 或 `dataset/`。

`AGENTOS_STORAGE_NAMESPACE` 默认是 `local`，由 1～32 位小写字母或数字组成，可用单个 `-` 分段。
同一部署的 API 和后台进程使用相同命名空间。不同部署使用各自的命名空间和独立桶。

## Redis：8 类键

统一前缀 `agentos:<namespace>:`，下表省略前缀。`run_id` 是回合或队友激活的 UUID，
对应 `session_turns` 或 `team_activations`；`session_id` 是会话数字 ID。

| 前缀之后的键 | 类型、内容和用途 | 保留规则（默认值） | 读写入口 |
|---|---|---|---|
| `run:execution:{run_id}:events` | Stream，每条 `data` 是事件 JSON，含 `type`、`sequence` 及文本增量、工具调用、运行边界等；用于 SSE 和回放 | 执行中取消过期；终态后 9000 秒 | [事件总线](../core/event_bus.py)、[运行](../runtime/execution.py) |
| `run:execution:{run_id}:projection` | Hash，`state` 是 `TurnState` JSON，含 `last_offset`、`main`、`sub_runs`、`inputs` 和状态；从快照加后续事件恢复 | 与事件流一起设置或取消过期 | [状态折叠](../core/run_state.py)、[订阅](../runtime/turn_follow.py) |
| `team:session:{session_id}:events` | Stream，`data` 是 `team_activation` 或 `team_lead_turn` 通知，带会话及激活/回合 ID；正文看对应运行流 | 每次通知后重设 9000 秒，不写快照 | [团队运行](../runtime/team.py) |
| `mcp:oauth:state:{digest}` | String，`McpOAuthPending` JSON：发起人、工作区、服务版本、回跳地址、校验材料等。键尾是 state 的 SHA-256，不是授权码 | 600 秒，`GETDEL` 一次取走；不要查看或记录值 | [授权状态](../harness/adapters/mcp/oauth_state.py) |
| `memory:retention:lock` | String，固定 `1`；`SET NX EX` 限制每周期只有一个 Worker 执行保留清理 | 3600 秒，完成后不提前释放 | [Memory Worker](../memory/jobs/actions.py) |
| `memory:retention:cursor` | String，上一批提交后记录的 Space ID 十进制文本；缺失或无效按 0 开始 | 无 TTL，下批更新 | [Memory Worker](../memory/jobs/actions.py) |
| `ontology:cache:generation` | String，当前部署本体缓存的失效计数；缺失按 0，失效时 `INCR` | 无 TTL，不要单独重置，避免再次命中已失效的查询结果 | [本体缓存](../ontology/actions.py) |
| `ontology:cache:entry:{kind}:{generation}:{digest}` | String，查询结果 JSON，不含 HTTP 外壳；摘要覆盖含工作区 ID 在内的完整参数元组 | 按下表设置 TTL；失效计数变更后不再命中 | [建模接口](../ontology/api.py)、[运行接口](../ontology_runtime/api.py) |

两个 Stream 默认按 `AGENTOS_RUN_STREAM_MAXLEN=5000` 近似裁剪。Stream 游标为 `毫秒-序号`，
不同于事件里的 `sequence`。运行快照在关键事件和间隔检查点写入，不一定覆盖最新一条事件。
`AGENTOS_RUN_STREAM_TTL_SECONDS` 控制事件保留时间，`AGENTOS_MEMORY_RETENTION_INTERVAL_SECONDS`
控制清理周期。异常中断可能留下无 TTL 的运行键，不能仅凭无 TTL 判定它们已废弃。

| 本体缓存 `kind` 和参数（首项均为工作区 ID，此处省略） | 存的结果 | TTL 配置（`AGENTOS_ONTOLOGY_CACHE_` 后缀） |
|---|---|---|
| `list`：名称、领域、页码、页大小 | 本体分页列表 `OntologyPage` | `TTL_SECONDS`，60 秒 |
| `detail`：本体 ID | 本体详情 `OntologyListItem` | `TTL_SECONDS`，60 秒 |
| `version_tree`：本体 ID | 版本树 `VersionTree` | `SHORT_TTL_SECONDS`，15 秒 |
| `overview`：本体 ID | 运行总览 | `OVERVIEW_TTL_SECONDS`，20 秒 |
| `runtime_summary`：本体 ID、起止日期 | 时间范围内的运行汇总 | `OVERVIEW_TTL_SECONDS`，20 秒 |
| `catalog`：本体 ID | 实例目录 | `TTL_SECONDS`，60 秒 |
| `pending`：本体 ID、可选发布 ID | 待审批动作列表 | `SHORT_TTL_SECONDS`，15 秒 |
| `network_overview`：无其他参数 | 工作区本体网络总览 | `TTL_SECONDS`，60 秒 |

## MinIO：每套部署一个桶，按对象路径区分用途

`AGENTOS_MINIO_BUCKET` 默认是 `agentos-<namespace>-objects`。数据库的 `object_key` 只存桶内路径。
写入对象或替换试运行目录时按需建桶，单个对象的读取和删除不建桶。

| 对象键（相对桶根） | 内容、来源和生命周期 |
|---|---|
| `artifact/workspace/{workspace_id}/{artifact_id}` | [通用附件](../artifact/actions.py)原始字节。文件名、MIME、大小、SHA-256 和键见 `artifacts`；无自动过期，不能按缓存删除 |
| `dataset/import/job/{job_id}/source.{extension}` | [导入任务](../dataset/actions.py)的 CSV、XLSX 或 XLS 原件。`dataset_import_jobs.object_key` 供预览、提交二次读取；导入成功后清空引用并尝试删对象，失败或未提交可能留存 |
| `dataset/pipeline/{pipeline_id}/dry-run/{dry_run_id}.json` | [试运行](../dataset/pipeline/actions.py)的 `outputs`、`engine_meta`、`truncated`、`output_checksum` 等，最多暂存 10 万行。预览、校验、发布共用；下次试运行替换同一流水线的结果，无定时 TTL |
| `dataset/pipeline/{pipeline_id}/file-asset/{purpose}/{day}/{invocation_id}/{asset_id}.{extension}` | [n8n 回传文件](../dataset/assets/actions.py)原始字节，`day` 为 UTC `YYYY/MM/DD`。`pipeline_file_assets.object_key` 定位，见下方保留策略 |

[文件资产保留策略](../dataset/assets/service.py)：`preview` 初始 24 小时，`run` 初始 2 小时；
预览被引用并分享、正式提交或主动分享后取消过期。未引用或放弃的文件按业务清理；后台每 5 分钟
处理一批到期文件。**不能给整个桶或整个 `file-asset/` 目录统一设置短期过期策略。**
试运行输出可能包含数据行和分享链接，应限制桶的访问权限。

新增存储用途时，同步修改 [core/storage_names.py](../core/storage_names.py) 中的模板和说明、
本表及相关测试。数据库锁、NATS 主题、进程内字典不属于这份 Redis/MinIO 目录。
