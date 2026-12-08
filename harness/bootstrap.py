"""组装根：唯一实例化适配器、把具体类接到运行时上的地方。

运行时（runtime/）、应用层（harness/app/）、领域层（harness/domain/）只认端口与构造参数，
换模型、换存储、换记忆、换审核员都只改这里：``Harness`` 的每个字段是一项可替换的实现，
``dataclasses.replace(default_harness(), memory=...)`` 即可只换一项。

进程级单例用模块级缓存函数持有（内置工具集、MCP 运行时），内置工具集在本模块导入时登记到应用层的
``platform_tools``，供只有工具名的 feature 域按名查策略。导入本模块不连接任何外部服务：
数据库引擎惰性建连，模型客户端按调用现建，MCP 运行时首次取用时才创建、也不预先建连。
"""

import ipaddress
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType
from urllib.parse import urlsplit
from uuid import UUID

from core.config import settings
from core.errors import AgentException
from core.event_bus import RunBus
from core.redis_client import build_redis_clients
from core.wake import RunKind
from database.engine import AsyncSessionLocal
from database.uow import (
    DetachedSqlUnitOfWork,
    RequestSqlUnitOfWork,
    SessionMaker,
    SqlUnitOfWork,
)
from harness.adapters.mcp.connector import McpConnector
from harness.adapters.mcp.http import McpHttpFactory, parse_allowed_hosts, system_resolver
from harness.adapters.mcp.oauth import McpOAuth, OAuthClientSettings
from harness.adapters.mcp.oauth_state import LocalOAuthStateStore, RedisOAuthStateStore
from harness.adapters.mcp.provider import McpProviderLimits, McpToolProvider
from harness.adapters.mcp.runtime import McpRuntime, McpRuntimeLimits
from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider
from harness.adapters.models.factory import create_model_client, resolve_subagent_model
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.adapters.reviewers.policy_reviewer import PolicyReviewer
from harness.adapters.sandbox.cube.driver import CubeSandboxDriver, CubeSettings
from harness.adapters.sandbox.host.driver import HostSandboxDriver
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.agent_service import AgentService
from harness.app.mcp_admin import McpAdminService
from harness.app.mcp_port import McpServerConnector, OAuthStateStore
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelClient,
    ModelResolver,
    ResolvedModel,
    ScopedToolProvider,
    SubAgentLauncher,
    ToolCallReviewer,
)
from harness.app.sandbox import SandboxConfig, SessionSandboxes
from harness.app.sandbox_port import SandboxDriver
from harness.app.tool_resolver import TurnToolResolver
from harness.app.tool_set import ToolSet, register_platform_tools
from harness.app.uow_port import (
    DetachedUnitOfWork,
    FenceCheck,
    RequestUnitOfWork,
    RunFence,
    SchedulerHints,
    UnitOfWork,
)
from harness.domain.roles.subagent import SubAgentSpec
from harness.domain.sandbox import EgressPolicy, SandboxSpec
from harness.domain.tool import ScopedGrant, ScriptReader, ToolCallKey
from mcp_server.actions import McpOAuthCatalog, McpServerCatalog, McpServerGatewayRegistry
from permission.actions import PermissionEvaluator, PermissionReads
from runtime.agent import AgentRuntime
from runtime.command_watch import SandboxMaintenance
from runtime.execution import (
    ActivationLeases,
    RunLeases,
    TurnLeases,
    cancel_turn,
    lease_seconds,
    new_lease_owner,
)
from runtime.scheduler import RunScheduler
from runtime.subagent import SubAgentRunner
from runtime.team import TeamRuntime
from runtime.teammate import TeammateRunner
from runtime.workflow import WorkflowRuntime
from session.service import TurnTermination, fence_turn
from team.service import fence_activation


@cache
def platform_tool_set() -> ToolSet:
    """进程级工具集：只放进程级工具（目前是内置工具）；作用域来源见 Harness.scoped_tools。"""
    return builtin_tool_set()


@cache
def run_fences() -> Mapping[RunKind, FenceCheck]:
    """进程级围栏注册表：运行种类 → 所属域的围栏函数。网关不导入 feature 包，由组装根在这里注册。"""
    return MappingProxyType({"turn": fence_turn, "activation": fence_activation})


def sql_unit_of_work(
    sessions: SessionMaker,
    *,
    bus: RunBus,
    hints: SchedulerHints,
) -> UnitOfWork:
    """构造工作单元网关：全仓唯一实例化 SqlUnitOfWork 的地方，按执行给出事件总线与调度器提示口。

    会话工厂由调用方给出：生产路径在组装根内传 AsyncSessionLocal，测试传自己的引擎。
    三种网关的事务总时长上限都取 Settings 的 db_transaction_timeout_seconds（§14）。
    """
    return SqlUnitOfWork(
        sessions,
        bus=bus,
        hints=hints,
        fences=run_fences(),
        transaction_seconds=settings.db_transaction_timeout_seconds,
    )


def detached_unit_of_work(sessions: SessionMaker) -> DetachedUnitOfWork:
    """不属于任何执行的网关：进程级组件（MCP OAuth 存储、调度器认领）与 HTTP 请求执行与运行无关的短事务。

    没有围栏、事件出口与调度器提示口：写脚本直接返回值，交回 Outcome 在提交前报错回滚。
    """
    return DetachedSqlUnitOfWork(
        sessions, transaction_seconds=settings.db_transaction_timeout_seconds
    )


def request_unit_of_work(sessions: SessionMaker, *, hints: SchedulerHints) -> RequestUnitOfWork:
    """请求里要唤醒运行的写入口（建会话、人工交互的决定与取消）：不带围栏，唤醒提示提交后交给 hints；
    请求路径没有事件流的写入权，写脚本交回事件在提交前报错回滚。"""
    return RequestSqlUnitOfWork(
        sessions, hints=hints, transaction_seconds=settings.db_transaction_timeout_seconds
    )


def run_scheduler_for(sessions: SessionMaker) -> RunScheduler:
    """按会话工厂构造调度器：认领经不属于任何执行的网关，额度与重试上限取 Settings。"""
    return RunScheduler(
        uow=detached_unit_of_work(sessions),
        new_owner=new_lease_owner,
        poll_seconds=settings.run_scheduler_poll_seconds,
        max_local=settings.run_max_local_executions,
        lease_seconds=lease_seconds,
        max_attempts=settings.run_max_attempts,
    )


@cache
def run_scheduler() -> RunScheduler:
    """进程级调度器（每进程一个）：网关提交后的唤醒提示交给它，lifespan 启停它的认领循环。"""
    return run_scheduler_for(AsyncSessionLocal)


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

    OAuth 的持久化经 McpOAuthCatalog 走不属于任何执行的网关（会话来自 AsyncSessionLocal），刷新租约的持有者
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
                detached_unit_of_work(AsyncSessionLocal),
                refresh_timeout=settings.mcp_oauth_refresh_timeout_seconds,
                lease_owner=new_lease_owner,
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


def mcp_tool_provider(uow: DetachedUnitOfWork) -> McpToolProvider:
    """MCP 作用域工具来源：用进程级运行时，按 Settings 组装上限；每回合经不属于任何执行的网关
    执行读脚本取 server 配置与凭证（McpServerCatalog），不占用回合的事务。

    mcp_enabled 打开时由 builtin_harness() 接进 Harness.scoped_tools；构造本身不建连接。
    """
    return McpToolProvider(
        runtime=mcp_runtime(),
        servers=McpServerCatalog(uow),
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
        return HostSandboxDriver(root, log_max_bytes=settings.sandbox_command_log_max_bytes)
    raise AgentException.message(
        f"AGENTOS_SANDBOX_DRIVER 取值 {driver!r} 不支持，只能是 cube 或 host"
    )


@cache
def sandbox_maintenance() -> SandboxMaintenance:
    """进程级沙箱维护循环（后台命令看护、销毁 outbox、孤儿对账），lifespan 启停；首次取用时校验沙箱配置。"""
    harness = default_harness()
    return SandboxMaintenance(
        sandboxes=harness.sandbox_access(),
        detached=harness.detached_uow(),
        requests=harness.request_uow(),
        owner=new_lease_owner,
        poll_seconds=settings.sandbox_watch_poll_seconds,
        lease_seconds=settings.sandbox_watch_lease_seconds,
    )


async def close_sandbox_driver() -> None:
    """lifespan 退出时关闭驱动的连接与线程池；只有创建过才关。"""
    if sandbox_driver.cache_info().currsize:
        driver = sandbox_driver()
        sandbox_driver.cache_clear()
        await driver.aclose()


def _env_compact_model() -> ResolvedModel:
    """会话没有解析出压缩模型时，按 .env 的 compact 场景现建客户端。"""
    return ResolvedModel.from_client(create_model_client(scenario="compact"))


@dataclass(frozen=True)
class Harness:
    """一套完整装配：每个字段是一项可替换的实现，按执行或读入口现建的依赖以工厂函数给出。

    - tools：平台工具集（进程级），按档位裁剪以它为底；按名查策略查本回合的策略全集；
    - scoped_tools：作用域工具来源（如 MCP），主 Agent 运行时每回合经 TurnToolResolver 解析；
      为空时不做任何 I/O，策略全集就是 tools；
    - session_factory：工作单元网关开短会话的会话工厂，只交给网关（三种网关都由它构造），运行时不持有会话；
    - scheduler：本进程调度器的提示口，网关提交后、准入与取消提交后把唤醒提示交给它；
    - models：按读脚本入口构造模型解析器（经它取工作区模型配置，读完事务即结束，不绑定任何数据库会话）；
      model_resolver() 是唯一的取法，回合配置、准入校验、子代理、记忆选择器与 Memory Job 共用；
    - memory：按本执行的工作单元网关、不属于任何执行的网关（就地执行的提取任务）与模型解析器构造记忆 Provider；
    - main_reviewer、subagent_reviewer：基于权限判定构造主 Agent 与子代理的工具调用审核员，
      权限判定一律经工作单元的读脚本（PermissionReads），不借用任何长事务；
    - compact_model：会话没有解析出压缩模型时现建的模型；
    - subagent_model：.env 端点上按子代理规格覆盖的模型名，None 表示沿用场景模型；
    - subagent_launcher：按本装配构造 Agent 工具用的子代理启动器；
    - sandbox_driver、sandbox_config：会话沙箱的驱动与配置（工厂，第一次真正用到沙箱时才取，没配置时那时报错）；
    - mcp_connector：MCP 管理入口用的连接器工厂（探测、缓存失效），None 表示本装配不提供 MCP 管理。
    """

    tools: ToolSet
    session_factory: SessionMaker
    scheduler: SchedulerHints
    memory: Callable[[UnitOfWork, DetachedUnitOfWork, ModelResolver], MemoryProvider]
    models: Callable[[ScriptReader], ModelResolver]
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
        """模型解析器：读脚本经本装配不属于任何执行的网关，读完事务即结束，建客户端在事务之外。"""
        return self.models(self.detached_uow().read)

    def memory_provider(self, uow: UnitOfWork) -> MemoryProvider:
        """属于一次执行的记忆 Provider：召回与继承经这个工作单元网关，就地执行的提取任务经不属于任何执行的网关。"""
        return self.memory(uow, self.detached_uow(), self.model_resolver())

    def unit_of_work(self, bus: RunBus) -> UnitOfWork:
        """属于一次执行的工作单元网关：会话来自本装配的 session_factory，提交后的提示交给本装配的调度器。"""
        return sql_unit_of_work(self.session_factory, bus=bus, hints=self.scheduler)

    def detached_uow(self) -> DetachedUnitOfWork:
        """不属于任何执行的工作单元网关（HTTP 请求的 get_uow）：会话来自本装配的 session_factory。"""
        return detached_unit_of_work(self.session_factory)

    def request_uow(self) -> RequestUnitOfWork:
        """请求路径上要唤醒运行的写入口：会话来自本装配的 session_factory，唤醒提示交给本装配的调度器。"""
        return request_unit_of_work(self.session_factory, hints=self.scheduler)

    def sandbox_access(self) -> SessionSandboxes:
        """会话沙箱入口：认领与绑定经不属于任何执行的网关，丢失通知的唤醒经请求网关；驱动与配置惰性取。"""
        return SessionSandboxes(
            driver=self.sandbox_driver,
            config=self.sandbox_config,
            detached=self.detached_uow(),
            requests=self.request_uow(),
        )

    def turn_leases(self) -> RunLeases:
        """lead 与 Workflow 回合的租约存储：执行包装层的租约操作各是一个事务脚本，经不属于任何执行的网关。"""
        return TurnLeases(self.detached_uow())

    def activation_leases(self) -> RunLeases:
        """队友激活的租约存储，同上。"""
        return ActivationLeases(self.detached_uow())

    def agent_runtime(
        self,
        requests: RequestUnitOfWork,
        *,
        user_id: int | None,
        workspace_id: int | None,
        llm: ModelClient | None = None,
        reviewer: ToolCallReviewer | None = None,
        memory: MemoryProvider | None = None,
    ) -> AgentRuntime:
        """装配主 Agent 运行时；llm、reviewer、memory 是本次调用的显式覆盖项。

        requests 是请求路径的读写入口：HTTP 请求给 get_request_uow 的请求网关，调度器认领的后台执行给本装配的
        request_uow()（后台执行只用它的读准备队友激活，执行内的读写经属于本执行的网关）。审核员与记忆 Provider
        按执行的工作单元网关现建（权限判定、召回经它的读脚本）；显式传入时直接用。
        """

        def reviewer_for(uow: UnitOfWork) -> ToolCallReviewer:
            if reviewer is not None:
                return reviewer
            return self.main_reviewer(PermissionReads(uow))

        def memory_for(uow: UnitOfWork) -> MemoryProvider:
            if memory is not None:
                return memory
            return self.memory_provider(uow)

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
            subagents=self.subagent_launcher(self),
            sandboxes=self.sandbox_access(),
            unit_of_work=self.unit_of_work,
            requests=requests,
            hints=self.scheduler,
            leases=self.turn_leases(),
        )

    def team_runtime(self) -> TeamRuntime:
        """调度器认领到的运行的启动：lead 与 Workflow 回合、队友激活。

        运行以会话所有者的身份执行，lead 运行时、Workflow 运行时、子代理运行器与队友执行体都按本装配、按认领现建；
        无状态，每次现建即可。
        """

        def lead(user_id: int, workspace_id: int) -> AgentRuntime:
            return self.agent_runtime(
                self.request_uow(), user_id=user_id, workspace_id=workspace_id
            )

        def workflow(user_id: int, workspace_id: int) -> WorkflowRuntime:
            return self.workflow_runtime(
                self.request_uow(), user_id=user_id, workspace_id=workspace_id
            )

        return TeamRuntime(
            uow=self.detached_uow(),
            runners=self.subagent_runner,
            teammates=self.teammate_runner,
            lead=lead,
            workflow=workflow,
            leases=self.activation_leases(),
        )

    def teammate_runner(self, bus: RunBus) -> TeammateRunner:
        """队友激活的执行体：工作单元属于这次激活的执行。"""
        return self.teammate_runner_on(self.unit_of_work(bus), bus, hints=self.scheduler)

    def teammate_runner_on(
        self, uow: UnitOfWork, bus: RunBus, hints: SchedulerHints | None = None
    ) -> TeammateRunner:
        """在给定的工作单元上装配队友执行体：权限判定经它的读脚本，不借用任何长事务。

        生产路径由 teammate_runner 给出本执行的网关；黄金测试给记账网关（不给提示口）。
        """
        return TeammateRunner(
            uow=uow,
            bus=bus,
            reviewer=self.subagent_reviewer(PermissionReads(uow)),
            sandboxes=self.sandbox_access(),
            hints=hints,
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
        llm: ModelClient | None = None,
        reviewer: ToolCallReviewer | None = None,
        memory: MemoryProvider | None = None,
    ) -> SubAgentRunner:
        """装配子代理运行器（一次性子代理、队友准备、Workflow 成员共用）；后三项是显式覆盖项。

        不开数据库会话：运行记录、工具调用的账本、权限判定与记忆继承都经绑定父执行事件出口的工作单元网关
        （子运行的写带根运行的围栏，§13.1），模型解析经读脚本。
        """
        uow = self.unit_of_work(bus)
        resolved_reviewer = reviewer
        if resolved_reviewer is None:
            resolved_reviewer = self.subagent_reviewer(PermissionReads(uow))
        resolved_memory = memory
        if resolved_memory is None:
            resolved_memory = self.memory_provider(uow)
        return SubAgentRunner(
            bus,
            llm,
            uow=uow,
            reviewer=resolved_reviewer,
            memory=resolved_memory,
            models=self.model_resolver(),
            tools=self.tools,
            subagent_model=self.subagent_model,
            sandboxes=self.sandbox_access(),
        )

    def workflow_runtime(
        self,
        requests: RequestUnitOfWork,
        *,
        user_id: int | None,
        workspace_id: int | None,
        llm: ModelClient | None = None,
    ) -> WorkflowRuntime:
        """装配 Workflow 运行时；requests 同 agent_runtime，llm 是显式覆盖项。"""
        return WorkflowRuntime(
            user_id=user_id,
            workspace_id=workspace_id,
            llm=llm,
            models=self.model_resolver(),
            runners=self.subagent_runner,
            tool_resolver=self.tool_resolver(),
            unit_of_work=self.unit_of_work,
            requests=requests,
            hints=self.scheduler,
            leases=self.turn_leases(),
        )

    def agent_service(
        self,
        requests: RequestUnitOfWork,
        *,
        user_id: int,
        workspace_id: int,
    ) -> AgentService:
        """按请求装配应用层入口：运行时绑定本次请求的请求网关与可信用户、工作区，不持有数据库会话。"""

        async def _cancel_turn(session_id: int, turn_id: UUID) -> TurnTermination:
            # 取消写经请求网关：后继回合（停止不停放队列）的唤醒提示在提交后交给调度器。
            return await cancel_turn(requests, session_id, turn_id)

        return AgentService(
            agent_runner=lambda: self.agent_runtime(
                requests,
                user_id=user_id,
                workspace_id=workspace_id,
            ),
            workflow_runner=lambda: self.workflow_runtime(
                requests,
                user_id=user_id,
                workspace_id=workspace_id,
            ),
            cancel_turn=_cancel_turn,
        )

    def mcp_admin_service(
        self,
        uow: DetachedUnitOfWork,
        *,
        user_id: int,
        workspace_id: int,
    ) -> McpAdminService:
        """按请求装配 MCP 管理入口：server 配置读写经 McpServerGatewayRegistry（请求的网关），网络动作经 mcp_connector。"""
        if self.mcp_connector is None:
            raise AgentException.message("当前装配未提供 MCP 连接器，无法管理 MCP server")
        return McpAdminService(
            registry=McpServerGatewayRegistry(uow),
            connector=self.mcp_connector(),
            workspace_id=workspace_id,
            user_id=user_id,
        )


class IsolatedSubAgentLauncher:
    """SubAgentLauncher 的实现：经组装根构造子代理运行器执行，不开数据库会话。

    事件经调用方的 bus 发到父回合的事件流；子运行的每次写是自己的短事务，带根运行的围栏（§13.1）。
    """

    def __init__(self, harness: Harness) -> None:
        self._harness = harness

    async def run(
        self,
        session_id: int,
        prompt: str,
        spec: SubAgentSpec,
        *,
        bus: RunBus,
        fence: RunFence,
        parent: ToolCallKey,
        user_id: int | None,
        workspace_id: int | None,
        parent_allowed_tool_names: frozenset[str] | None,
        allowed_skill_names: frozenset[str] | None,
        scoped: ScopedGrant | None = None,
    ) -> str:
        return await self._harness.subagent_runner(bus=bus).run(
            session_id,
            prompt,
            spec,
            fence=fence,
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
    return (mcp_tool_provider(detached_unit_of_work(AsyncSessionLocal)),)


def builtin_harness() -> Harness:
    """内置实现的完整装配：工作单元网关、内置记忆、数据库 + .env 模型解析、规则链审核员。"""
    tools = platform_tool_set()
    return Harness(
        tools=tools,
        session_factory=AsyncSessionLocal,
        scheduler=run_scheduler(),
        memory=BuiltinMemoryProvider,
        models=DatabaseModelResolver,
        main_reviewer=lambda permissions: PolicyReviewer.for_main_agent(
            permissions, policy_source=tools
        ),
        subagent_reviewer=lambda permissions: PolicyReviewer.for_subagent(
            permissions, policy_source=tools
        ),
        compact_model=_env_compact_model,
        subagent_model=resolve_subagent_model,
        subagent_launcher=IsolatedSubAgentLauncher,
        sandbox_driver=sandbox_driver,
        sandbox_config=sandbox_config,
        scoped_tools=_scoped_tool_sources(),
        mcp_connector=mcp_connector,
    )


@cache
def default_harness() -> Harness:
    """进程默认装配，首次取用时构造并缓存。"""
    return builtin_harness()


# 导入即登记进程级工具集：拿得到组装根，就一定能按名查到工具策略（同 database.engine 导入 registry）。
register_platform_tools(platform_tool_set())
