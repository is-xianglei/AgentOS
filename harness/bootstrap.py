"""组装根：唯一实例化适配器、把具体类接到运行时上的地方。

运行时（runtime/）、应用层（harness/app/）、领域层（harness/domain/）只认端口与构造参数，
换模型、换存储、换记忆、换审核员都只改这里：``Harness`` 的每个字段是一项可替换的实现，
``dataclasses.replace(default_harness(), memory=...)`` 即可只换一项。

进程级单例用模块级缓存函数持有（内置工具集、MCP 运行时），内置工具集在本模块导入时登记到应用层的
``platform_tools``，供只有工具名的 feature 域按名查策略。导入本模块不连接任何外部服务：
数据库引擎惰性建连，模型客户端按调用现建，MCP 运行时首次取用时才创建、也不预先建连。
"""

import ipaddress
from collections.abc import Callable
from dataclasses import dataclass, replace
from functools import cache, partial
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from core.event_bus import RunBus
from core.redis_client import build_redis_clients
from harness.adapters.mcp.connector import McpConnector
from harness.adapters.mcp.http import McpHttpFactory, parse_allowed_hosts, system_resolver
from harness.adapters.mcp.oauth import McpOAuth, OAuthClientSettings
from harness.adapters.mcp.oauth_state import LocalOAuthStateStore, RedisOAuthStateStore
from harness.adapters.mcp.provider import McpProviderLimits, McpToolProvider
from harness.adapters.mcp.runtime import McpRuntime, McpRuntimeLimits
from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider
from harness.adapters.models.builder import build_resolved_model
from harness.adapters.models.factory import resolve_subagent_model
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.adapters.reviewers.policy_reviewer import PolicyReviewer
from harness.adapters.sandbox.cube.driver import CubeSandboxDriver, CubeSettings
from harness.adapters.sandbox.host.driver import HostSandboxDriver
from harness.adapters.tools.builtin.skill import SkillRunTool, context_skill_tools
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.agent_service import AgentService
from harness.app.mcp_admin import McpAdminService
from harness.app.mcp_port import McpServerConnector, OAuthStateStore
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    Effort,
    ModelClient,
    ModelResolver,
    ModelUsageContext,
    ResolvedModel,
    ScopedToolProvider,
    ToolCallReviewer,
)
from harness.app.sandbox import SandboxConfig, SessionSandboxes
from harness.app.sandbox_port import SandboxDriver
from harness.app.tool_resolver import TurnToolResolver
from harness.app.tool_set import ToolSet, register_platform_tools
from harness.domain.model_usage import ModelCallOwner
from harness.domain.roles.subagent import SubAgentSpec
from harness.domain.sandbox import EgressPolicy, SandboxSpec
from harness.domain.tool import ScopedGrant, SubAgentLauncher, ToolCallKey, WakeSink
from mcp_server.actions import McpOAuthCatalog, McpServerCatalog, McpServerGatewayRegistry
from model_service.service import ProviderEndpoint
from model_usage.actions import record_model_call
from ontology.exploration.tools import register_exploration_tools
from permission.actions import PermissionEvaluator, PermissionReads
from runtime.agent import AgentRuntime
from runtime.command_watch import SandboxMaintenance
from runtime.execution import (
    cancel_turn,
    commit_tool_batch,
    register_wake_launcher,
    wake,
)
from runtime.subagent import SubAgentRunner
from runtime.team import TeamRuntime
from runtime.teammate import TeammateRunner
from runtime.workflow import WorkflowRuntime
from session.contexts import builtin_skill_contexts, register_context_tools


@cache
def platform_tool_set() -> ToolSet:
    """进程级工具集：只放进程级工具（目前是内置工具）；作用域来源见 Harness.scoped_tools。"""
    return builtin_tool_set(lambda: default_harness().model_resolver())


def _mcp_http() -> McpHttpFactory:
    """出站 HTTP 工厂：SSRF 规则来自 Settings，DNS 走系统解析；读超时取单次调用上限。"""
    return McpHttpFactory(
        allow_insecure_http=settings.mcp_allow_insecure_http,
        allowed_private_hosts=parse_allowed_hosts(settings.mcp_allowed_private_hosts),
        connect_timeout=settings.mcp_connect_timeout_seconds,
        read_timeout=settings.mcp_call_timeout_seconds,
        resolver=system_resolver,
    )


# 普通命令的阻塞读时长：OAuth state 只用 SET / GETDEL，不做阻塞读，取最小值即可。
_OAUTH_STATE_BLOCK_MS = 0


@cache
def mcp_oauth_state_store() -> OAuthStateStore:
    """进程级 OAuth state 存储，首次发起或完成授权时惰性创建。

    与 run 事件流同一取舍（core/run_events.py）：disable_redis_events=true 时退回进程内存储，只适合单进程调试；
    否则用 Redis（复用 core/redis_client.py 的构造方式），未配置 AGENTOS_REDIS_URL 时抛中文异常，不静默降级。
    """
    if settings.disable_redis_events:
        return LocalOAuthStateStore()
    if not settings.redis_url:
        raise AgentException.message(
            "未配置 AGENTOS_REDIS_URL，无法保存 MCP OAuth 授权状态；单进程本地调试可设置 "
            "AGENTOS_DISABLE_REDIS_EVENTS=true",
        )
    return RedisOAuthStateStore(build_redis_clients(block_ms=_OAUTH_STATE_BLOCK_MS))


@cache
def mcp_runtime() -> McpRuntime:
    """进程级 MCP 运行时：连接池、共享响应缓存与 OAuth（token 缓存与刷新）。首次取用时惰性创建，不建任何连接。

    OAuth 的持久化经 McpOAuthCatalog 的各次数据库事务（会话来自 AsyncSessionLocal），刷新租约的持有者
    沿用运行租约的进程实例标识；state 存储惰性创建。
    """
    http = _mcp_http()
    return McpRuntime(
        http=http,
        limits=McpRuntimeLimits(
            connect_timeout=settings.mcp_connect_timeout_seconds,
            idle_seconds=settings.mcp_idle_seconds,
            pool_max_connections=settings.mcp_pool_max_connections,
            tools_cache_seconds=settings.mcp_tools_cache_seconds,
        ),
        oauth=McpOAuth(
            http=http,
            store=McpOAuthCatalog(
                refresh_timeout=settings.mcp_oauth_refresh_timeout_seconds,
                lease_owner=lambda: uuid4().hex,
            ),
            states=mcp_oauth_state_store,
            settings=OAuthClientSettings(
                public_base_url=settings.public_base_url,
                refresh_skew_seconds=settings.mcp_oauth_refresh_skew_seconds,
            ),
        ),
    )


async def close_mcp_runtime() -> None:
    """lifespan 退出时关闭 MCP 运行时与 OAuth state 存储；只有已经创建过才关，免得为了关闭反而先创建出来。"""
    if mcp_runtime.cache_info().currsize:
        await mcp_runtime().aclose()
    if mcp_oauth_state_store.cache_info().currsize:
        store = mcp_oauth_state_store()
        mcp_oauth_state_store.cache_clear()
        await store.aclose()


def mcp_connector() -> McpServerConnector:
    """管理入口用的连接器：探测与缓存失效，共用进程级 MCP 运行时。"""
    return McpConnector(
        runtime=mcp_runtime(),
        probe_timeout=settings.mcp_probe_timeout_seconds,
        max_schema_bytes=settings.mcp_max_schema_bytes,
    )


def mcp_tool_provider() -> McpToolProvider:
    """MCP 作用域工具来源：用进程级运行时，按 Settings 组装上限；每回合读取操作取 server 配置与凭证
    （McpServerCatalog），读完事务即结束，不占用回合的事务。

    mcp_enabled 打开时由 builtin_harness() 接进 Harness.scoped_tools；构造本身不建连接。
    """
    return McpToolProvider(
        runtime=mcp_runtime(),
        servers=McpServerCatalog(),
        limits=McpProviderLimits(
            list_timeout=settings.mcp_list_timeout_seconds,
            call_timeout=settings.mcp_call_timeout_seconds,
            max_output_chars=settings.mcp_max_output_chars,
            max_schema_bytes=settings.mcp_max_schema_bytes,
        ),
    )


def _required(value: str | None, key: str, driver: str | None = None) -> str:
    """用到沙箱时必填的配置：缺失时点名配置键报错，不回落。"""
    if value is None or not value.strip():
        scope = f"沙箱驱动为 {driver} 时" if driver else "使用会话沙箱"
        raise AgentException.message(f"{scope}必须配置 {key}")
    return value.strip()


def _cidr_list(raw: str, key: str) -> tuple[str, ...]:
    """逗号分隔的 CIDR，逐项校验；写错的不忽略，点名配置键报错。"""
    items = tuple(item.strip() for item in raw.split(",") if item.strip())
    for item in items:
        try:
            ipaddress.ip_network(item, strict=False)
        except ValueError as exc:
            raise AgentException.message(f"{key} 里的 {item!r} 不是合法的 CIDR") from exc
    return items


@cache
def sandbox_config() -> SandboxConfig:
    """进程级沙箱配置：首次用到沙箱时按 Settings 构造并校验，缺必填项报中文错误。"""
    driver = _required(settings.sandbox_driver, "AGENTOS_SANDBOX_DRIVER")
    if settings.sandbox_allow_internet is None:
        raise AgentException.message("使用会话沙箱必须配置 AGENTOS_SANDBOX_ALLOW_INTERNET")
    template = "host" if driver == "host" else _required(
        settings.cube_template_id, "AGENTOS_CUBE_TEMPLATE_ID", driver
    )
    allow_out = tuple(item.strip() for item in settings.sandbox_allow_out.split(",") if item.strip())
    return SandboxConfig(
        spec=SandboxSpec(
            template_ref=template,
            idle_pause_seconds=settings.sandbox_idle_pause_seconds,
            egress=EgressPolicy(
                allow_internet=settings.sandbox_allow_internet,
                allow_out=allow_out,
                deny_out=_cidr_list(settings.sandbox_deny_out, "AGENTOS_SANDBOX_DENY_OUT"),
            ),
        ),
        deployment_tag=_required(
            settings.sandbox_deployment_tag, "AGENTOS_SANDBOX_DEPLOYMENT_TAG"
        ),
        create_deadline_seconds=settings.sandbox_create_deadline_seconds,
        max_per_workspace=settings.sandbox_max_per_workspace,
        max_running_commands=settings.sandbox_max_running_commands,
        bash_yield_seconds=settings.sandbox_bash_yield_seconds,
        default_timeout_seconds=settings.sandbox_command_default_timeout_seconds,
        max_timeout_seconds=settings.sandbox_command_max_timeout_seconds,
        output_limit_chars=settings.sandbox_output_limit_chars,
        file_max_bytes=settings.sandbox_file_max_bytes,
        exec_timeout_seconds=settings.sandbox_exec_timeout_seconds,
    )


def _cube_settings() -> CubeSettings:
    api_url = _required(settings.cube_api_url, "AGENTOS_CUBE_API_URL", "cube")
    scheme = urlsplit(api_url).scheme
    if scheme not in ("http", "https"):
        raise AgentException.message("AGENTOS_CUBE_API_URL 必须是 http(s) 地址")
    if scheme == "http" and not settings.cube_allow_insecure_http:
        raise AgentException.message(
            "AGENTOS_CUBE_API_URL 是 http，API Key 会明文传输；请改用 https，"
            "只在可信内网调试时设置 AGENTOS_CUBE_ALLOW_INSECURE_HTTP=true"
        )
    return CubeSettings(
        api_url=api_url,
        api_key=settings.cube_api_key,
        proxy_node_ip=settings.cube_proxy_node_ip,
        proxy_port=settings.cube_proxy_port_http,
        sandbox_domain=settings.cube_sandbox_domain,
        request_timeout_seconds=settings.cube_request_timeout_seconds,
        helper_timeout_seconds=settings.cube_helper_timeout_seconds,
        io_threads=settings.sandbox_io_threads,
        log_max_bytes=settings.sandbox_command_log_max_bytes,
    )


@cache
def sandbox_driver() -> SandboxDriver:
    """进程级沙箱驱动：按 AGENTOS_SANDBOX_DRIVER 实例化，取值不认识直接报错；首次用到沙箱时才创建。"""
    driver = _required(settings.sandbox_driver, "AGENTOS_SANDBOX_DRIVER")
    if driver == "cube":
        return CubeSandboxDriver(
            _cube_settings(), idle_pause_seconds=settings.sandbox_idle_pause_seconds
        )
    if driver == "host":
        root = Path(_required(settings.sandbox_host_root, "AGENTOS_SANDBOX_HOST_ROOT", driver))
        return HostSandboxDriver(
            root,
            log_max_bytes=settings.sandbox_command_log_max_bytes,
            helper_timeout_seconds=settings.sandbox_host_helper_timeout_seconds,
        )
    raise AgentException.message(
        f"AGENTOS_SANDBOX_DRIVER 取值 {driver!r} 不支持，只能是 cube 或 host"
    )


@cache
def sandbox_maintenance() -> SandboxMaintenance:
    """进程级沙箱维护循环（后台命令看护、资源释放、孤儿对账），lifespan 启停；首次取用时校验沙箱配置。"""
    harness = default_harness()
    return SandboxMaintenance(
        sandboxes=harness.sandbox_access(),
        owner=lambda: uuid4().hex,
        wake=harness.wake,
        poll_seconds=settings.sandbox_watch_poll_seconds,
        lease_seconds=settings.sandbox_watch_lease_seconds,
    )


async def close_sandbox_driver() -> None:
    """lifespan 退出时关闭驱动的连接与线程池；只有创建过才关。"""
    if sandbox_driver.cache_info().currsize:
        driver = sandbox_driver()
        sandbox_driver.cache_clear()
        await driver.aclose()


@dataclass(frozen=True)
class Harness:
    """一套完整装配：每个字段是一项可替换的实现，按执行或读入口现建的依赖以工厂函数给出。

    - tools：平台工具集（进程级），按档位裁剪以它为底；按名查策略查本回合的策略全集；
    - scoped_tools：作用域工具来源（如 MCP），主 Agent 运行时每回合经 TurnToolResolver 解析；
      为空时不做任何 I/O，策略全集就是 tools；
    - wake：提交后直接启动回合与队友激活；后台执行会收集提示并在事务提交后分发；
    - models：按读取操作入口构造模型解析器（经它取工作区模型配置，读完事务即结束，不绑定任何数据库会话）；
      model_resolver() 是唯一的取法，回合配置、准入校验、子代理、记忆选择器与 Memory Job 共用；
    - memory：按模型解析器构造记忆 Provider；
    - main_reviewer、subagent_reviewer：基于权限判定构造主 Agent 与子代理的工具调用审核员；
    - compact_model：会话没有解析出压缩模型时现建的模型；
    - subagent_model：按子代理规格覆盖的模型名，None 表示沿用工作区场景模型；
    - subagent_launcher：按本装配构造 Agent 工具用的子代理启动器；
    - sandbox_driver、sandbox_config：会话沙箱的驱动与配置（工厂，第一次真正用到沙箱时才取，没配置时那时报错）；
    - mcp_connector：MCP 管理入口用的连接器工厂（探测、缓存失效），None 表示本装配不提供 MCP 管理。
    """

    tools: ToolSet
    wake: WakeSink
    memory: Callable[[ModelResolver], MemoryProvider]
    models: Callable[[], ModelResolver]
    main_reviewer: Callable[[PermissionEvaluator], ToolCallReviewer]
    subagent_reviewer: Callable[[PermissionEvaluator], ToolCallReviewer]
    compact_model: Callable[[], ResolvedModel]
    subagent_model: Callable[[SubAgentSpec], str | None]
    subagent_launcher: Callable[[Harness], SubAgentLauncher]
    sandbox_driver: Callable[[], SandboxDriver]
    sandbox_config: Callable[[], SandboxConfig]
    scoped_tools: tuple[ScopedToolProvider, ...] = ()
    mcp_connector: Callable[[], McpServerConnector] | None = None

    def model_resolver(self) -> ModelResolver:
        """模型解析器：工作区配置查询使用调用方传入的会话。"""
        return self.models()

    def memory_provider(self) -> MemoryProvider:
        """记忆 Provider：召回与继承各自使用异步会话，就地执行的提取任务逐段提交。"""
        return self.memory(self.model_resolver())

    def sandbox_access(self) -> SessionSandboxes:
        """会话沙箱入口：认领与绑定各自使用异步会话，丢失通知的唤醒提交后交给本装配的提示口。"""
        return SessionSandboxes(
            driver=self.sandbox_driver,
            config=self.sandbox_config,
            wake=self.wake,
        )

    def agent_runtime(
        self,
        *,
        user_id: UUID | None,
        workspace_id: UUID | None,
        llm: ModelClient | None = None,
        reviewer: ToolCallReviewer | None = None,
        memory: MemoryProvider | None = None,
    ) -> AgentRuntime:
        """装配主 Agent 运行时；llm、reviewer、memory 是本次调用的显式覆盖项。

        审核员与记忆 Provider 按本装配现建（权限判定与召回各是一次读取操作）；显式传入时直接用。
        """

        def reviewer_for(db: AsyncSession) -> ToolCallReviewer:
            if reviewer is not None:
                return reviewer
            return self.main_reviewer(PermissionReads(db))

        def memory_for() -> MemoryProvider:
            if memory is not None:
                return memory
            return self.memory_provider()

        return AgentRuntime(
            user_id=user_id,
            workspace_id=workspace_id,
            llm=llm,
            reviewer_for=reviewer_for,
            memory_for=memory_for,
            models=self.model_resolver(),
            tools=self.tools,
            tool_resolver=self.tool_resolver(),
            compact_model=self.compact_model,
            team_for=lambda: self.team_runtime(llm=llm, memory=memory),
            workflow_for=lambda: self.workflow_runtime(
                user_id=user_id, workspace_id=workspace_id, llm=llm
            ),
            subagents=self.subagent_launcher(self),
            sandboxes=self.sandbox_access(),
            wake=self.wake,
        )

    def team_runtime(
        self, *, llm: ModelClient | None = None, memory: MemoryProvider | None = None,
    ) -> TeamRuntime:
        """装配 lead、Workflow 与队友运行时。

        运行以会话所有者的身份执行，lead 运行时、Workflow 运行时、子代理运行器与队友执行体按本装配现建；
        无状态，每次现建即可。
        """

        def lead(user_id: UUID, workspace_id: UUID) -> AgentRuntime:
            return self.agent_runtime(
                user_id=user_id, workspace_id=workspace_id, llm=llm, memory=memory,
            )

        def workflow(user_id: UUID, workspace_id: UUID) -> WorkflowRuntime:
            return self.workflow_runtime(user_id=user_id, workspace_id=workspace_id)

        return TeamRuntime(
            runners=partial(self.subagent_runner, llm=llm, memory=memory),
            teammates=self.teammate_runner,
            lead=lead,
            workflow=workflow,
        )

    def teammate_runner(self, bus: RunBus, db: AsyncSession) -> TeammateRunner:
        """队友激活的执行体：事件出口是这次激活的事件流。"""
        return TeammateRunner(
            bus=bus,
            db=db,
            reviewer=self.subagent_reviewer(PermissionReads(db)),
            sandboxes=self.sandbox_access(),
            wake=self.wake,
        )

    def tool_resolver(self) -> TurnToolResolver:
        """回合工具解析器：平台工具加本装配的作用域来源。

        只有主 Agent 与 Workflow 运行时持有它；子代理、队友、委派不重新解析，用父执行交来的 ScopedGrant。
        """
        return TurnToolResolver(
            self.tools,
            self.scoped_tools,
            total_timeout=settings.mcp_resolve_timeout_seconds,
        )

    def subagent_runner(
        self,
        *,
        bus: RunBus,
        db: AsyncSession,
        llm: ModelClient | None = None,
        reviewer: ToolCallReviewer | None = None,
        memory: MemoryProvider | None = None,
    ) -> SubAgentRunner:
        """装配子代理运行器（一次性子代理、队友准备、Workflow 成员共用）；后三项是显式覆盖项。

        子运行的写沿用根运行的执行权检查（§13.1），模型解析经读取操作。
        """
        resolved_reviewer = reviewer
        if resolved_reviewer is None:
            resolved_reviewer = self.subagent_reviewer(PermissionReads(db))
        resolved_memory = memory
        if resolved_memory is None:
            resolved_memory = self.memory_provider()
        return SubAgentRunner(
            bus,
            db,
            llm,
            reviewer=resolved_reviewer,
            memory=resolved_memory,
            models=self.model_resolver(),
            tools=self.tools,
            subagent_model=self.subagent_model,
            sandboxes=self.sandbox_access(),
            wake=self.wake,
        )

    def workflow_runtime(
        self,
        *,
        user_id: UUID | None,
        workspace_id: UUID | None,
        llm: ModelClient | None = None,
    ) -> WorkflowRuntime:
        """装配 Workflow 运行时；llm 是显式覆盖项。"""
        return WorkflowRuntime(
            user_id=user_id,
            workspace_id=workspace_id,
            llm=llm,
            models=self.model_resolver(),
            runners=self.subagent_runner,
            tool_resolver=self.tool_resolver(),
        )

    def agent_service(
        self,
        *,
        user_id: UUID,
        workspace_id: UUID,
    ) -> AgentService:
        """按请求装配应用层入口：运行时绑定本次请求的可信用户、工作区，不持有数据库会话。"""
        return AgentService(
            agent_runner=lambda: self.agent_runtime(
                user_id=user_id,
                workspace_id=workspace_id,
            ),
            workflow_runner=lambda: self.workflow_runtime(
                user_id=user_id,
                workspace_id=workspace_id,
            ),
            cancel_turn=lambda db, session_id, turn_id: cancel_turn(
                db,
                session_id,
                turn_id,
                self.wake,
            ),
        )

    def mcp_admin_service(
        self,
        *,
        db: AsyncSession,
        user_id: UUID,
        workspace_id: UUID,
    ) -> McpAdminService:
        """按请求装配 MCP 管理入口：server 配置读写经 McpServerGatewayRegistry，网络动作经 mcp_connector。"""
        if self.mcp_connector is None:
            raise AgentException.message("当前装配未提供 MCP 连接器，无法管理 MCP server")
        return McpAdminService(
            db=db,
            registry=McpServerGatewayRegistry(db),
            connector=self.mcp_connector(),
            workspace_id=workspace_id,
            user_id=user_id,
        )


class IsolatedSubAgentLauncher:
    """SubAgentLauncher 的实现：经组装根构造子代理运行器执行，不开数据库会话。

    事件经调用方的 bus 发到父回合的事件流；子运行的每次写是自己的数据库事务，带根运行的执行权检查（§13.1）。
    """

    def __init__(self, harness: Harness) -> None:
        self._harness = harness

    async def run(
        self,
        db: AsyncSession,
        session_id: UUID,
        prompt: str,
        spec: SubAgentSpec,
        *,
        bus: RunBus,
        parent: ToolCallKey,
        user_id: UUID | None,
        workspace_id: UUID | None,
        parent_allowed_tool_names: frozenset[str] | None,
        allowed_skill_names: frozenset[str] | None,
        scoped: ScopedGrant | None = None,
    ) -> str:
        return await self._harness.subagent_runner(bus=bus, db=db).run(
            session_id,
            prompt,
            spec,
            parent=parent,
            user_id=user_id,
            workspace_id=workspace_id,
            parent_allowed_tool_names=parent_allowed_tool_names,
            allowed_skill_names=allowed_skill_names,
            scoped=scoped,
        )


def _scoped_tool_sources() -> tuple[ScopedToolProvider, ...]:
    """作用域工具来源：MCP 总开关打开时接上 MCP 来源，关闭时为空，回合不做任何 MCP I/O。"""
    if not settings.mcp_enabled:
        return ()
    return (mcp_tool_provider(),)


def probe_model(endpoint: ProviderEndpoint) -> ResolvedModel:
    """探测固定使用待验端点，只归入工作区运维用量。"""
    model = build_resolved_model(endpoint, Effort.FAST, settings.llm_probe_max_tokens)
    owner = ModelCallOwner(
        workspace_id=endpoint.workspace_id,
        user_id=None,
        model_provider_id=endpoint.provider_id,
        source="probe",
        scenario="probe",
    )
    usage = ModelUsageContext(owner=owner, recorder=record_model_call)
    return replace(model, settings=replace(model.settings, usage=usage))


def builtin_harness() -> Harness:
    """内置实现的完整装配：内置记忆、工作区模型解析和规则链审核员。"""
    tools = platform_tool_set()
    return Harness(
        tools=tools,
        wake=wake,
        memory=BuiltinMemoryProvider,
        models=partial(DatabaseModelResolver, recorder=record_model_call),
        main_reviewer=lambda permissions: PolicyReviewer.for_main_agent(
            permissions, policy_source=tools
        ),
        subagent_reviewer=lambda permissions: PolicyReviewer.for_subagent(
            permissions, policy_source=tools
        ),
        compact_model=_missing_compact_model,
        subagent_model=resolve_subagent_model,
        subagent_launcher=IsolatedSubAgentLauncher,
        sandbox_driver=sandbox_driver,
        sandbox_config=sandbox_config,
        scoped_tools=_scoped_tool_sources(),
        mcp_connector=mcp_connector,
    )


def _missing_compact_model() -> ResolvedModel:
    """压缩模型必须由本回合工作区解析结果提供。"""
    raise AgentException.message("当前回合没有解析到工作区压缩模型")


@cache
def default_harness() -> Harness:
    """进程默认装配，首次取用时构造并缓存。"""
    return builtin_harness()


def _register_context_skills() -> None:
    """领域只声明技能名。两个读取工具共享授权，同名工作区脚本不能借用该授权。"""
    for kind in builtin_skill_contexts():
        tools = ToolSet(kind.tools).with_tools(*context_skill_tools(kind.key))
        overrides: tuple[SkillRunTool, ...] = ()
        if "SkillRun" not in kind.hidden_tools:
            overrides = (SkillRunTool(readonly_skills=kind.builtin_skills),)
        register_context_tools(kind.key, tools.tools, overrides=overrides)


# 导入即登记进程级工具集：拿得到组装根，就一定能按名查到工具策略（同 database.engine 导入 registry）。
register_wake_launcher(lambda: default_harness().team_runtime())
register_platform_tools(platform_tool_set())
register_exploration_tools(lambda: default_harness().model_resolver(), commit_tool_batch)
_register_context_skills()
