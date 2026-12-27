"""全局配置:Settings 从 .env 与环境变量加载 AGENTOS_ 前缀的配置,导入时即完成校验。"""

from pathlib import Path
from typing import Literal

from minio.helpers import check_bucket_name
from pydantic import EmailStr, Field, SecretStr, field_validator, model_validator
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_ENV_FILE = _PROJECT_ROOT / ".env"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="AGENTOS_",
        env_file=_ENV_FILE,
        env_file_encoding="utf-8",
        case_sensitive=False,
        # 严格校验:.env 出现未声明的键立即报错,强制 .env/.env.example/Settings 三处同步。
        extra="forbid",
    )

    # --- 日志 ----------------------------------------------------------------
    # 根日志级别,仅支持 DEBUG/INFO/WARNING/ERROR/CRITICAL(大小写不敏感);
    # 非法取值由 core/logging.py 的 setup_logging() 抛中文 AgentException,不静默回落。
    log_level: str = "INFO"

    # --- 首次安装 ------------------------------------------------------------
    # 仅在 organization.users 为空时使用；初始密码由安装编排生成一次性随机值。
    bootstrap_admin_email: EmailStr = "admin@example.com"
    bootstrap_admin_username: str = Field(default="admin", min_length=3, max_length=64)

    # --- LLM Provider 全局开关 -----------------------------------------------
    # 工作区数据库没有可用模型时才使用环境配置；启动不要求声明环境模型。
    # 回退时Provider、密钥或模型无效，create_model_client()抛中文AgentException。
    llm_provider: str | None = None  # "anthropic" | "openai"

    # --- LLM(Anthropic) -----------------------------------------------------
    anthropic_base_url: str | None = None
    anthropic_api_key: str | None = None
    anthropic_model: str | None = None  # provider 主模型,所有场景的回落终点
    anthropic_max_retries: int = 2  # SDK 内置重试次数(429/5xx/网络超时,指数退避)
    anthropic_timeout_seconds: float | None = None  # None 表示交给 SDK 自动计算
    # 场景覆盖(可选,留空回落 anthropic_model)。字段名必须满足工厂的拼接规则
    # {provider}_{scenario}_model,见 harness/adapters/models/factory.py 的 _resolve_model()。
    anthropic_agent_model: str | None = None
    anthropic_subagent_model: str | None = None  # 未声明模型的 SubAgent 类型的兜底
    anthropic_subagent_fast_model: str | None = None  # Explore 用,速度优先档位
    anthropic_compact_model: str | None = None
    anthropic_memory_selector_model: str | None = None
    anthropic_memory_extractor_model: str | None = None
    anthropic_memory_dream_model: str | None = None
    anthropic_workflow_model: str | None = None  # Workflow 编排的汇总/路由 LLM 调用
    # 扩展思考。默认关:开启会改变成本与延迟,需显式选择。
    anthropic_thinking_enabled: bool = False
    # 思考预算,仅 anthropic_thinking_enabled=True 时生效;
    # Anthropic 要求 >= 1024 且 < max_tokens。
    anthropic_thinking_budget_tokens: int = 4096

    # --- LLM(OpenAI) ---------------------------------------------------------
    # 回退环境且llm_provider="openai"时密钥与主模型必填；场景覆盖语义同Anthropic。
    openai_api_key: str | None = None
    openai_base_url: str = "https://api.openai.com/v1"
    openai_model: str | None = None  # provider 主模型,所有场景的回落终点
    openai_max_retries: int = 2
    openai_timeout_seconds: float | None = None  # None 表示交给 SDK 自动计算
    openai_agent_model: str | None = None
    openai_subagent_model: str | None = None
    openai_subagent_fast_model: str | None = None
    openai_compact_model: str | None = None
    openai_memory_selector_model: str | None = None
    openai_memory_extractor_model: str | None = None
    openai_memory_dream_model: str | None = None
    openai_workflow_model: str | None = None
    # 思考模式。DeepSeek 私有扩展(extra_body.thinking),默认关:
    # 发给标准 OpenAI 端点会被拒,默认关保证既有部署行为零变化。
    openai_thinking_enabled: bool = False
    # 思考努力档位,仅 openai_thinking_enabled=True 且非空时随请求下发。
    openai_reasoning_effort: str | None = None

    # --- LLM 调用通用配置 ----------------------------------------------------
    # 各进程共享的工作区模型密钥加密配置，独立于 JWT 和上游凭据。
    model_encryption_key: SecretStr | None = None
    llm_probe_max_tokens: int = Field(default=128, ge=1)
    llm_default_max_tokens: int = 131072  # 流式调用的 max_tokens
    llm_memory_selector_max_tokens: int = 256
    llm_memory_extractor_max_tokens: int = 4096
    llm_memory_dream_max_tokens: int = 8192
    max_tool_iterations: int = 50  # 工具调用上限,防止模型在工具循环里无限调用

    # --- SubAgent ------------------------------------------------------------
    # 模型档位配置已并入 LLM provider 组({provider}_subagent_model 等),
    # 解析优先级见 harness/adapters/models/factory.py 的 resolve_subagent_model() 与 _resolve_model()。
    # ReAct 轮次上限,按类型分档。verification 须跑构建+测试+lint+对抗探测。
    subagent_max_rounds: int = 6
    subagent_plan_max_rounds: int = 12
    subagent_verification_max_rounds: int = 24
    # 每会话并发 SubAgent 上限,防止无限 spawn 导致连接与 token 失控。
    subagent_max_concurrency: int = 3

    # --- MCP -----------------------------------------------------------------
    # 总开关;关闭时不加载任何 MCP 工具。
    mcp_enabled: bool = True
    # 超时须满足 CONNECT < LIST < RESOLVE,启动时校验,见 _check_mcp_timeouts()。
    mcp_connect_timeout_seconds: float = Field(default=10.0, gt=0)  # 建立连接
    mcp_list_timeout_seconds: float = Field(default=15.0, gt=0)  # 每回合解析单个 server(含建连、翻页)
    # 每回合解析全部作用域工具（MCP）的总超时;超时的来源记为故障,回合照常进行。
    mcp_resolve_timeout_seconds: float = Field(default=20.0, gt=0)
    mcp_probe_timeout_seconds: float = Field(default=30.0, gt=0)  # 管理员探测(建连加翻页)
    mcp_call_timeout_seconds: float = Field(default=120.0, gt=0)  # 单次工具调用超时上限
    mcp_idle_seconds: int = Field(default=300, ge=1)  # 连接空闲多久后回收
    mcp_pool_max_connections: int = Field(default=64, ge=1)  # 进程内连接总数上限
    # 工具清单缓存 TTL:server 没给 ttlMs 时用它,给了也不超过它。
    mcp_tools_cache_seconds: int = Field(default=300, ge=0)
    mcp_max_output_chars: int = Field(default=20000, ge=1)  # 单次结果交给模型的字符上限
    mcp_max_schema_bytes: int = Field(default=16384, ge=1)  # 单个工具参数 schema 的大小上限
    mcp_allow_insecure_http: bool = False  # 只用于开发,允许 http 地址;生产必须为 false
    # 逗号分隔的内网主机名白名单(精确匹配),只对共享 server 生效。
    mcp_allowed_private_hosts: str = ""
    # 每人在一个工作区里的私有 server 数量上限;0 表示不允许建私有 server。
    mcp_max_private_servers_per_user: int = Field(default=10, ge=0)
    # OAuth 提前刷新的时间窗(秒):回合开始时离过期不到这么久就先刷新,另加 0~30 秒随机抖动。
    mcp_oauth_refresh_skew_seconds: int = Field(default=300, ge=0)
    # 一次 OAuth 刷新请求的总时限；刷新租约时长为它加 5 秒余量。
    mcp_oauth_refresh_timeout_seconds: float = Field(default=10.0, gt=0)

    # --- 对外地址 ------------------------------------------------------------
    # 前端的对外访问地址(如 https://agentos.example.com),用来拼 MCP OAuth 回跳地址
    # {public_base_url}/mcp/oauth/callback、CIMD 的 client_id 和注册邀请邮件中的链接。
    public_base_url: str | None = None

    # --- 注册邀请邮件 --------------------------------------------------------
    smtp_host: str | None = None
    smtp_port: int = Field(default=587, ge=1, le=65535)
    smtp_username: str | None = None
    smtp_password: SecretStr | None = None
    smtp_from_email: EmailStr | None = None
    smtp_security: Literal["starttls", "tls"] = "starttls"
    smtp_timeout_seconds: int = Field(default=10, gt=0)

    # --- 数据库 --------------------------------------------------------------
    database_url: str | None = None
    # pytest 专用库：tests/conftest.py 在建引擎之前把 database_url 换成它；未配置或与开发库相同则拒绝启动。
    test_database_url: str | None = None
    # 连接池常驻连接数；溢出条数按本进程可同时运行的 Agent 数量推导。
    db_pool_size: int = Field(default=10, ge=1)
    db_pool_timeout_seconds: float = Field(default=10, gt=0)  # 等连接上限
    # 每条连接的数据库时限，经建连启动参数设置；都必须大于 0：每一种数据库等待都有上界。
    # 须满足 LOCK < STATEMENT <= TRANSACTION，见 _check_db_timeouts()。
    db_lock_timeout_seconds: float = Field(default=5, gt=0)  # 等锁上限
    db_statement_timeout_seconds: float = Field(default=30, gt=0)  # 单条语句上限
    db_idle_in_transaction_timeout_seconds: float = Field(default=60, gt=0)  # 事务内空闲上限

    # 同一部署的 API 与后台进程共享，不使用随进程变化的 instance_id。
    storage_namespace: str = Field(
        default="local",
        min_length=1,
        max_length=32,
        pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$",
    )

    # --- Redis ---------------------------------------------------------------
    redis_url: str | None = None
    redis_password: str | None = None
    disable_redis_events: bool = False  # true 时 run 事件流改用进程内本地后端(仅单进程)

    # --- Run 事件流与本地执行 ------------------------------------------------
    # 执行结束后 events/projection 两个 key 的保留时长;等待交互期间过期属可接受边界。
    run_stream_ttl_seconds: int = Field(default=9000, ge=1)
    # 单条 Stream 近似裁剪上限(XADD MAXLEN ~);被裁剪的历史靠 projection 快照兜底。
    run_stream_maxlen: int = Field(default=5000, ge=128)
    # 本进程同时运行的 Agent 上限；连接池溢出条数按此值推导。
    run_max_local_executions: int = Field(default=32, ge=1)

    # --- Team 邮箱 -----------------------------------------------------------
    # 自上次用户发言以来,队友消息最多触发几个 lead 自动回合;到上限后消息停放,由用户下次发言的回合一并认领。
    team_max_auto_turns: int = Field(default=5, ge=0)

    # --- 调试 / 多实例 ---------------------------------------------------------
    instance_id: str | None = None

    # --- skill 脚本执行 -----------------------
    # 脚本在会话沙箱里执行,输出上限沿用沙箱统一的 sandbox_output_limit_chars。
    skill_exec_enabled: bool = True
    skill_exec_timeout: int = Field(default=30, ge=1)  # 单次执行期限(秒)

    # --- 会话沙箱(docs/sandbox-design.md 第 13 节) -----------------------
    # 驱动: cube / host(host 只用于开发,没有隔离)。必填:未配置或取值不认识时,用到沙箱即报中文错误,不回落。
    sandbox_driver: str | None = None
    # 写进沙箱标签,多套 AgentOS 共用一个集群时区分归属;用到沙箱时必填。
    sandbox_deployment_tag: str | None = None
    sandbox_io_threads: int = Field(default=16, ge=1)  # 驱动专用线程池大小
    sandbox_idle_pause_seconds: int = Field(default=900, ge=30)  # 平台空闲暂停阈值
    sandbox_create_deadline_seconds: int = Field(default=120, ge=10)  # 认领创建的期限
    sandbox_max_per_workspace: int = Field(default=50, ge=1)  # 每工作区存活沙箱上限
    sandbox_max_running_commands: int = Field(default=8, ge=1)  # 每会话运行中命令上限
    # 是否允许出公网;用到沙箱时必填。
    sandbox_allow_internet: bool | None = None
    # 逗号分隔的 CIDR;部署时必须写上 AgentOS 自身的内网段(数据库、Redis、后端、沙箱控制面)。
    sandbox_deny_out: str = ""
    sandbox_allow_out: str = ""  # 逗号分隔的 CIDR 或主机名
    sandbox_bash_yield_seconds: int = Field(default=60, ge=1)  # Bash 同步等待窗口
    sandbox_command_default_timeout_seconds: int = Field(default=600, ge=1)
    sandbox_command_max_timeout_seconds: int = Field(default=7200, ge=1)
    sandbox_output_limit_chars: int = Field(default=30000, ge=1000)  # 单次交给模型的输出上限
    sandbox_command_log_max_bytes: int = Field(default=64 * 1024 * 1024, ge=1024 * 1024)
    sandbox_file_max_bytes: int = Field(default=100 * 1024 * 1024, ge=1024)  # Read 的文件上限
    sandbox_exec_timeout_seconds: int = Field(default=60, ge=1)  # Glob / Grep 这类短调用的期限
    sandbox_watch_poll_seconds: float = Field(default=2, gt=0)  # 后台命令看护的轮询间隔
    sandbox_watch_lease_seconds: int = Field(default=30, ge=5)  # 看护租约
    sandbox_host_root: str | None = None  # host 驱动的沙箱目录根;driver=host 时必填
    sandbox_host_helper_timeout_seconds: int = Field(default=30, ge=1)  # 本机命令助手单次调用期限

    # --- CubeSandbox(driver=cube 时使用) -----------------------
    cube_api_url: str | None = None  # CubeAPI 地址,driver=cube 时必填
    cube_api_key: str | None = None
    cube_template_id: str | None = None  # deploy/cube-template 注册得到,driver=cube 时必填
    cube_proxy_node_ip: str | None = None  # 后端不在集群节点上时必填,绕过 *.cube.app 的 DNS
    cube_proxy_port_http: int = Field(default=80, ge=1, le=65535)
    cube_sandbox_domain: str = "cube.app"
    cube_request_timeout_seconds: float = Field(default=30, gt=0)  # 控制面短路由时限
    cube_helper_timeout_seconds: int = Field(default=15, ge=1)  # 数据面命令助手单次调用期限
    # 是否允许 http 的 CubeAPI 地址:API Key 会明文传输,只在可信内网调试时打开。
    cube_allow_insecure_http: bool = False

    # --- 本体模型(docs/ontology-design.html) -----------------------
    # Neo4j 图投影:三项都配置才启用;未配置时 PostgreSQL 照常是权威数据,/graph 系列接口返回 503。
    neo4j_uri: str | None = None
    neo4j_user: str | None = None
    neo4j_password: str | None = None
    neo4j_timeout_seconds: float = Field(default=30, gt=0)  # 连接与单次查询的时限
    # 统计缓存(D7):复用 redis_url;disable_redis_events=true 或这里为 false 时直接查库。
    ontology_cache_enabled: bool = True
    ontology_cache_ttl_seconds: int = Field(default=60, ge=1)  # 列表、详情、实例计数、网络总览
    ontology_cache_overview_ttl_seconds: int = Field(default=20, ge=1)  # 总览、运行汇总
    ontology_cache_short_ttl_seconds: int = Field(default=15, ge=1)  # 版本树、待审批
    # 哨兵评估和数据集自动灌入消费者、定时扫描可只在部分进程开启。
    ontology_workers_enabled: bool = True
    ontology_scan_interval_seconds: int = Field(default=15, ge=1)  # 定时扫描哨兵的检查间隔
    # 单次试跑、灌入读取的数据行上限;超出时门禁报错而不是截断。
    ontology_max_rows_per_dataset: int = Field(default=200_000, ge=1)
    # 数据集上传文件的大小上限(字节),同参考项目 200 MB。
    dataset_upload_max_bytes: int = Field(default=200 * 1024 * 1024, ge=1024)

    # --- 后台任务 -----------------------
    # 共用 NATS JetStream 时，每套部署的流名和主题前缀必须独立。
    task_recovery_interval_seconds: int = Field(default=300, ge=1)  # 超时任务和失效租约补偿周期
    nats_url: str | None = None
    nats_stream: str = "AGENTOS_DATA"
    nats_subject_prefix: str = "agentos"

    # --- 数据集成 -----------------------
    # MinIO 每套部署使用一个桶，默认按命名空间生成桶名。
    minio_endpoint: str | None = None
    minio_access_key: str | None = None
    minio_secret_key: str | None = None
    minio_secure: bool = False
    minio_bucket: str = Field(
        default_factory=lambda data: f"agentos-{data['storage_namespace']}-objects",
    )
    # Python 流水线脚本在会话沙箱驱动里执行的时限(秒),同参考项目缺省 120。
    python_script_timeout_seconds: int = Field(default=120, ge=5, le=1800)
    # n8n 引擎:地址与 API Key 都配置才可用;未配置时新建流水线的 n8n 选项置灰。
    n8n_api_url: str | None = None
    n8n_api_key: str | None = None
    n8n_timeout_seconds: float = Field(default=30, ge=3, le=120)
    # 调 n8n webhook 后等待 execution 落库并关联的最长秒数(同参考缺省 120)。
    n8n_wait_seconds: int = Field(default=120, ge=5, le=1800)
    # n8n 回传文件的上传地址(须是 n8n 能访问到的 AgentOS 后端地址,如
    # http://host.docker.internal:8000/api/file-transfer/upload);未配置时调用 n8n 不下发上传入口。
    pipeline_file_gateway_url: str | None = None
    # 数据任务执行进程(python main.py pipeline-executor)同时执行的任务数。
    pipeline_executor_concurrency: int = Field(default=2, ge=1, le=16)
    # 外部数据源允许连接的主机名精确白名单，逗号分隔；空值表示拒绝所有外部连接。
    datasource_allowed_hosts: str = ""
    # Fernet 主密钥，独立于 JWT 密钥；生产环境必须由密钥管理服务注入。
    datasource_encryption_key: SecretStr | None = None

    # --- 长期 Memory -----------------------
    # Selector/Extractor/Dream 的模型配置已并入 LLM provider 组
    # ({provider}_memory_selector_model 等),由 harness/adapters/models/factory.py 统一解析。
    memory_selector_timeout_seconds: float = 5.0
    memory_selector_query_max_chars: int = 12_000
    memory_recall_max_items: int = 5
    memory_recall_item_max_bytes: int = 4 * 1024
    memory_recall_item_max_lines: int = 200
    memory_session_max_bytes: int = 60 * 1024
    memory_extraction_enabled: bool = True
    memory_extraction_inline: bool = True
    memory_extractor_timeout_seconds: float = 20.0
    memory_extractor_prompt_version: str = "v1"
    memory_extractor_max_messages: int = 10
    memory_extractor_max_chars: int = 20_000
    memory_extractor_max_items: int = 5
    memory_job_max_attempts: int = 5
    memory_job_lease_seconds: int = 300
    memory_job_claim_batch_size: int = 10
    memory_dream_enabled: bool = True
    memory_dream_timeout_seconds: float = 60.0
    memory_dream_prompt_version: str = "v1"
    memory_dream_min_items: int = 10
    memory_dream_min_sessions: int = 5
    memory_dream_interval_seconds: int = 24 * 60 * 60
    memory_dream_scan_interval_seconds: int = 60 * 60
    memory_dream_lease_seconds: int = 60 * 60
    memory_dream_max_input_chars: int = 120_000
    memory_dream_max_operations: int = 100
    memory_retention_enabled: bool = True
    memory_archived_item_retention_days: int = Field(default=90, ge=0, le=36_500)
    memory_terminal_job_retention_days: int = Field(default=30, ge=0, le=36_500)
    memory_retention_batch_size: int = Field(default=100, ge=1, le=10_000)
    memory_retention_interval_seconds: int = Field(default=60 * 60, ge=1)
    memory_rollout_salt: str = "agentos-memory-v1"
    memory_recall_rollout_percent: int = Field(default=0, ge=0, le=100)
    memory_dream_rollout_percent: int = Field(default=0, ge=0, le=100)

    # --- JWT 认证 -----------------------
    jwt_secret_key: str
    jwt_algorithm: str = "HS256"
    jwt_access_token_expire_minutes: int = 15
    jwt_refresh_token_expire_days: int = 7
    jwt_refresh_cookie_name: str = Field(
        default="agentos_refresh_token",
        min_length=1,
        max_length=128,
    )
    jwt_refresh_cookie_secure: bool = True
    jwt_refresh_cookie_samesite: Literal["lax", "strict", "none"] = "lax"
    jwt_refresh_cookie_path: str = "/api/auth"

    @field_validator("jwt_secret_key")
    @classmethod
    def _check_jwt_secret_key(cls, value: str) -> str:
        """HS256 密钥至少需要 32 字节，避免弱密钥继续运行。"""
        if len(value.encode("utf-8")) < 32:
            raise ValueError("JWT 密钥至少需要 32 字节，请使用安全随机值")
        return value

    @model_validator(mode="after")
    def _check_refresh_cookie(self) -> Settings:
        """Refresh Token Cookie 使用跨站模式时必须启用 Secure，并限制作用路径。"""
        if self.jwt_refresh_cookie_samesite == "none" and not self.jwt_refresh_cookie_secure:
            raise ValueError(
                "AGENTOS_JWT_REFRESH_COOKIE_SAMESITE=none 时必须启用 "
                "AGENTOS_JWT_REFRESH_COOKIE_SECURE=true"
            )
        if not self.jwt_refresh_cookie_path.startswith("/"):
            raise ValueError("AGENTOS_JWT_REFRESH_COOKIE_PATH 必须以 / 开头")
        return self

    @field_validator("anthropic_timeout_seconds", "openai_timeout_seconds", mode="before")
    @classmethod
    def _empty_timeout_to_none(cls, value: object) -> object:
        """.env 留空的键会被读成空串,归一成 None(交给 SDK 自动计算超时)。"""
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("minio_bucket")
    @classmethod
    def _check_bucket_name(cls, value: str) -> str:
        """显式留空表示禁用对象存储。"""
        if value:
            check_bucket_name(value, strict=True)
        return value

    @field_validator("public_base_url", mode="before")
    @classmethod
    def _normalize_public_base_url(cls, value: object) -> object:
        """留空归一成 None(用到时再报错);非空时去掉末尾斜杠,只接受 http(s) 绝对地址。"""
        if value is None:
            return None
        if not isinstance(value, str):
            return value
        cleaned = value.strip().rstrip("/")
        if not cleaned:
            return None
        if not cleaned.startswith(("https://", "http://")) or "?" in cleaned or "#" in cleaned:
            raise ValueError(
                "AGENTOS_PUBLIC_BASE_URL 须为 http(s) 绝对地址,且不含查询参数与片段"
            )
        return cleaned

    @model_validator(mode="after")
    def _check_mcp_timeouts(self) -> Settings:
        """MCP 超时须满足 CONNECT < LIST < RESOLVE:否则建连还没超时就先被外层打断,启动即失败。"""
        connect = self.mcp_connect_timeout_seconds
        list_timeout = self.mcp_list_timeout_seconds
        resolve = self.mcp_resolve_timeout_seconds
        if not connect < list_timeout < resolve:
            raise ValueError(
                "MCP 超时配置须满足 AGENTOS_MCP_CONNECT_TIMEOUT_SECONDS < "
                "AGENTOS_MCP_LIST_TIMEOUT_SECONDS < AGENTOS_MCP_RESOLVE_TIMEOUT_SECONDS,"
                f"当前为 {connect} / {list_timeout} / {resolve}"
            )
        return self

    @field_validator(
        "sandbox_driver",
        "sandbox_deployment_tag",
        "sandbox_host_root",
        "cube_api_url",
        "cube_api_key",
        "cube_template_id",
        "cube_proxy_node_ip",
        "sandbox_allow_internet",
        "smtp_host",
        "smtp_username",
        "smtp_password",
        "smtp_from_email",
        mode="before",
    )
    @classmethod
    def _empty_to_none(cls, value: object) -> object:
        """将留空的可选配置归一为 None，由使用方检查所需配置。"""
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @model_validator(mode="after")
    def _check_sandbox_timeouts(self) -> Settings:
        """省略 timeout 时的执行期限不能超过执行期限上限。"""
        default = self.sandbox_command_default_timeout_seconds
        maximum = self.sandbox_command_max_timeout_seconds
        if default > maximum:
            raise ValueError(
                "AGENTOS_SANDBOX_COMMAND_DEFAULT_TIMEOUT_SECONDS 不能大于 "
                f"AGENTOS_SANDBOX_COMMAND_MAX_TIMEOUT_SECONDS,当前为 {default} / {maximum}"
            )
        return self

    @model_validator(mode="after")
    def _check_db_timeouts(self) -> Settings:
        """数据库时限须满足 LOCK < STATEMENT：等锁超时应先于语句超时触发。

        否则等锁超时会先被语句超时打断，锁冲突会被当成语句超时报出。
        """
        lock = self.db_lock_timeout_seconds
        statement = self.db_statement_timeout_seconds
        if not lock < statement:
            raise ValueError(
                "数据库时限须满足 AGENTOS_DB_LOCK_TIMEOUT_SECONDS < "
                f"AGENTOS_DB_STATEMENT_TIMEOUT_SECONDS,当前为 {lock} / {statement}"
            )
        return self

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """把 dotenv_settings 排到 env_settings 之前,实现 .env 覆盖 shell env。

        pydantic-settings 默认优先级为 env > dotenv,与本项目"防 shell 残留变量
        劫持"的历史语义相反。此处显式调整为 init > dotenv > env > secrets。
        """
        return (
            init_settings,
            dotenv_settings,
            env_settings,
            file_secret_settings,
        )


# 全局单例:导入时即完成加载 / 解析 / 校验。
settings = Settings.model_validate({})


# --- 非环境变量的代码常量 ----------------------------------------------------
# 解释器白名单:扩展名 -> 解释器 argv 前缀(不在表中的扩展名一律拒绝执行,不做猜测执行)。
SKILL_EXEC_INTERPRETERS: dict[str, list[str]] = {
    ".py": ["python"],
    ".sh": ["bash"],
    ".js": ["node"],
}
