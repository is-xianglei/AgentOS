"""组装根：唯一实例化适配器、把具体类接到运行时上的地方。

运行时（runtime/）、应用层（harness/app/）、领域层（harness/domain/）只认端口与构造参数，
换模型、换存储、换记忆、换审核员都只改这里：``Harness`` 的每个字段是一项可替换的实现，
``dataclasses.replace(default_harness(), memory=...)`` 即可只换一项。

进程级单例用模块级缓存函数持有（内置工具集、MCP 运行时），内置工具集在本模块导入时登记到应用层的
``platform_tools``，供只有工具名的 feature 域按名查策略。导入本模块不连接任何外部服务：
数据库引擎惰性建连，模型客户端按调用现建，MCP 运行时首次取用时才创建、也不预先建连。
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from functools import cache
from types import MappingProxyType
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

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
from harness.adapters.tools.builtin_provider import builtin_tool_set
from harness.app.agent_service import AgentService
from harness.app.mcp_admin import McpAdminService
from harness.app.mcp_port import McpServerConnector, OAuthStateStore
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    Effort,
    ModelClient,
    ModelLookup,
    ModelResolver,
    ResolvedModel,
    ScopedToolProvider,
    SessionModelOptions,
    SubAgentLauncher,
    ToolCallReviewer,
)
from harness.app.session_port import SessionStore, TurnTermination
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
from harness.domain.tool import ScopedGrant, ToolCallKey
from mcp_server.actions import McpOAuthCatalog, McpServerCatalog, McpServerGatewayRegistry
from permission.actions import PermissionEvaluator, PermissionReads
from runtime.agent import AgentRuntime
from runtime.execution import cancel_turn, lease_seconds, new_lease_owner
from runtime.scheduler import RunScheduler
from runtime.subagent import SessionFactory, SubAgentRunner
from runtime.team import TeamRuntime
from runtime.teammate import TeammateRunner
from runtime.workflow import WorkflowRuntime
from session.actions import DatabaseSessionStore
from session.service import fence_turn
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
    """
    return SqlUnitOfWork(sessions, bus=bus, hints=hints, fences=run_fences())


def detached_unit_of_work(sessions: SessionMaker) -> DetachedUnitOfWork:
    """不属于任何执行的网关：进程级组件（MCP OAuth 存储、调度器认领）与 HTTP 请求执行与运行无关的短事务。

    没有围栏、事件出口与调度器提示口：写脚本直接返回值，交回 Outcome 在提交前报错回滚。
    """
    return DetachedSqlUnitOfWork(sessions)


def request_unit_of_work(sessions: SessionMaker, *, hints: SchedulerHints) -> RequestUnitOfWork:
    """请求里要唤醒运行的写入口（建会话、人工交互的决定与取消）：不带围栏，唤醒提示提交后交给 hints；
    请求路径没有事件流的写入权，写脚本交回事件在提交前报错回滚。"""
    return RequestSqlUnitOfWork(sessions, hints=hints)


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


def _env_compact_model() -> ResolvedModel:
    """会话没有解析出压缩模型时，按 .env 的 compact 场景现建客户端。"""
    return ResolvedModel.from_client(create_model_client(scenario="compact"))


@dataclass(frozen=True)
class Harness:
    """一套完整装配：每个字段是一项可替换的实现，按数据库会话或执行现建的依赖以工厂函数给出。

    - tools：平台工具集（进程级），按档位裁剪以它为底；按名查策略查本回合的策略全集；
    - scoped_tools：作用域工具来源（如 MCP），主 Agent 运行时每回合经 TurnToolResolver 解析；
      为空时不做任何 I/O，策略全集就是 tools；
    - session_factory：打开独立数据库会话，后台执行的准备阶段用它，工作单元网关（unit_of_work）与
      不借用调用方事务的模型解析（model_resolver、model_lookup）也用它开短会话；
    - scheduler：本进程调度器的提示口，网关提交后、准入与取消提交后把唤醒提示交给它；
    - sessions、models：按数据库会话构造会话存储（请求路径）与模型解析器；
    - memory：按本执行的工作单元网关与模型查找（model_lookup，选择器端点）构造记忆 Provider；
    - main_reviewer、subagent_reviewer：基于权限判定构造主 Agent 与子代理的工具调用审核员，
      权限判定一律经工作单元的读脚本（PermissionReads），不借用任何长事务；
    - compact_model：会话没有解析出压缩模型时现建的模型；
    - subagent_model：.env 端点上按子代理规格覆盖的模型名，None 表示沿用场景模型；
    - subagent_launcher：按本装配构造 Agent 工具用的子代理启动器；
    - mcp_connector：MCP 管理入口用的连接器工厂（探测、缓存失效），None 表示本装配不提供 MCP 管理。
    """

    tools: ToolSet
    session_factory: SessionFactory
    scheduler: SchedulerHints
    sessions: Callable[[AsyncSession], SessionStore]
    memory: Callable[[UnitOfWork, ModelLookup], MemoryProvider]
    models: Callable[[AsyncSession], ModelResolver]
    main_reviewer: Callable[[PermissionEvaluator], ToolCallReviewer]
    subagent_reviewer: Callable[[PermissionEvaluator], ToolCallReviewer]
    compact_model: Callable[[], ResolvedModel]
    subagent_model: Callable[[SubAgentSpec], str | None]
    subagent_launcher: Callable[[Harness], SubAgentLauncher]
    scoped_tools: tuple[ScopedToolProvider, ...] = ()
    mcp_connector: Callable[[], McpServerConnector] | None = None

    def model_resolver(self) -> ModelResolver:
        """不借用调用方事务的模型解析器：每次在独立短会话里查工作区模型配置，查完即关，再建客户端。"""
        return _ShortSessionModels(self.session_factory, self.models)

    def model_lookup(self) -> ModelLookup:
        """不绑定调用方会话的模型查找（记忆选择器端点）：每次在独立短会话里只按场景解析，查完即关。"""
        session_factory, models = self.session_factory, self.models

        async def resolve(workspace_id: int, user_id: int, scenario: str) -> ResolvedModel:
            async with session_factory() as db:
                return await models(db).resolve(workspace_id, user_id, scenario)

        return resolve

    def memory_provider(self, uow: UnitOfWork) -> MemoryProvider:
        """属于一次执行的记忆 Provider：召回与继承经这个工作单元网关。"""
        return self.memory(uow, self.model_lookup())

    def unit_of_work(self, bus: RunBus) -> UnitOfWork:
        """属于一次执行的工作单元网关：会话来自本装配的 session_factory，提交后的提示交给本装配的调度器。"""
        return sql_unit_of_work(self.session_factory, bus=bus, hints=self.scheduler)

    def detached_uow(self) -> DetachedUnitOfWork:
        """不属于任何执行的工作单元网关（HTTP 请求的 get_uow）：会话来自本装配的 session_factory。"""
        return detached_unit_of_work(self.session_factory)

    def request_uow(self) -> RequestUnitOfWork:
        """请求路径上要唤醒运行的写入口：会话来自本装配的 session_factory，唤醒提示交给本装配的调度器。"""
        return request_unit_of_work(self.session_factory, hints=self.scheduler)

    def agent_runtime(
        self,
        db: AsyncSession,
        *,
        user_id: int | None,
        workspace_id: int | None,
        llm: ModelClient | None = None,
        reviewer: ToolCallReviewer | None = None,
        memory: MemoryProvider | None = None,
        sessions: SessionStore | None = None,
    ) -> AgentRuntime:
        """装配主 Agent 运行时；llm、reviewer、memory、sessions 是本次调用的显式覆盖项。

        审核员与记忆 Provider 按执行的工作单元网关现建（权限判定、召回经它的读脚本）；显式传入时直接用。
        后台执行在独立数据库会话里重建运行时，只沿用这里显式传入的 llm、memory、sessions；
        没传的按新会话重新构造，与请求作用域的数据库会话脱钩。审核员不随后台执行传递。
        """
        resolved_sessions = sessions
        if resolved_sessions is None:
            resolved_sessions = self.sessions(db)

        def reviewer_for(uow: UnitOfWork) -> ToolCallReviewer:
            if reviewer is not None:
                return reviewer
            return self.main_reviewer(PermissionReads(uow))

        def memory_for(uow: UnitOfWork) -> MemoryProvider:
            if memory is not None:
                return memory
            return self.memory_provider(uow)

        def rebuild(background_db: AsyncSession) -> AgentRuntime:
            return self.agent_runtime(
                background_db,
                user_id=user_id,
                workspace_id=workspace_id,
                llm=llm,
                memory=memory,
                sessions=sessions,
            )

        return AgentRuntime(
            db,
            user_id=user_id,
            workspace_id=workspace_id,
            llm=llm,
            reviewer_for=reviewer_for,
            memory_for=memory_for,
            sessions=resolved_sessions,
            models=self.models(db),
            tools=self.tools,
            tool_resolver=self.tool_resolver(),
            compact_model=self.compact_model,
            subagents=self.subagent_launcher(self),
            unit_of_work=self.unit_of_work,
            requests=self.request_uow(),
            hints=self.scheduler,
            session_factory=self.session_factory,
            rebuild=rebuild,
        )

    def team_runtime(self) -> TeamRuntime:
        """调度器认领到的运行的启动：lead 与 Workflow 回合、队友激活。

        运行以会话所有者的身份执行，lead 运行时、Workflow 运行时、子代理运行器与队友执行体都按本装配现建；
        无状态，每次现建即可。
        """

        def lead(db: AsyncSession, user_id: int, workspace_id: int) -> AgentRuntime:
            return self.agent_runtime(db, user_id=user_id, workspace_id=workspace_id)

        def workflow(db: AsyncSession, user_id: int, workspace_id: int) -> WorkflowRuntime:
            return self.workflow_runtime(db, user_id=user_id, workspace_id=workspace_id)

        return TeamRuntime(
            session_factory=self.session_factory,
            runners=self.subagent_runner,
            teammates=self.teammate_runner,
            lead=lead,
            workflow=workflow,
        )

    def teammate_runner(self, bus: RunBus) -> TeammateRunner:
        """队友激活的执行体：工作单元属于这次激活的执行。"""
        return self.teammate_runner_on(self.unit_of_work(bus), bus)

    def teammate_runner_on(self, uow: UnitOfWork, bus: RunBus) -> TeammateRunner:
        """在给定的工作单元上装配队友执行体：权限判定经它的读脚本，不借用任何长事务。

        生产路径由 teammate_runner 给出本执行的网关；黄金测试给记账网关。
        """
        return TeammateRunner(
            uow=uow,
            bus=bus,
            reviewer=self.subagent_reviewer(PermissionReads(uow)),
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
        （子运行的写带根运行的围栏，§13.1），模型解析在独立短会话里查完即关。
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
        )

    def workflow_runtime(
        self,
        db: AsyncSession,
        *,
        user_id: int | None,
        workspace_id: int | None,
        llm: ModelClient | None = None,
        sessions: SessionStore | None = None,
    ) -> WorkflowRuntime:
        """装配 Workflow 运行时；llm、sessions 是显式覆盖项，只有它们随后台执行传递。"""
        resolved_sessions = sessions
        if resolved_sessions is None:
            resolved_sessions = self.sessions(db)

        def rebuild(background_db: AsyncSession) -> WorkflowRuntime:
            return self.workflow_runtime(
                background_db,
                user_id=user_id,
                workspace_id=workspace_id,
                llm=llm,
                sessions=sessions,
            )

        return WorkflowRuntime(
            db,
            user_id=user_id,
            workspace_id=workspace_id,
            llm=llm,
            sessions=resolved_sessions,
            models=self.models(db),
            runners=self.subagent_runner,
            tool_resolver=self.tool_resolver(),
            unit_of_work=self.unit_of_work,
            hints=self.scheduler,
            session_factory=self.session_factory,
            rebuild=rebuild,
        )

    def agent_service(
        self,
        db: AsyncSession,
        *,
        user_id: int,
        workspace_id: int,
    ) -> AgentService:
        """按请求装配应用层入口：运行时绑定本次请求的数据库会话与可信用户、工作区。"""

        async def _cancel_turn(session_id: int, turn_id: UUID) -> TurnTermination:
            termination = await cancel_turn(db, session_id, turn_id)
            # 停止不停放队列：收尾事务建出的后继回合（已提交）交给本进程调度器。
            for wake in termination.wake:
                self.scheduler.hint(wake)
            return termination

        return AgentService(
            agent_runner=lambda: self.agent_runtime(
                db,
                user_id=user_id,
                workspace_id=workspace_id,
            ),
            workflow_runner=lambda: self.workflow_runtime(
                db,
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


class _ShortSessionModels:
    """ModelResolver：每次解析在独立短会话里查工作区模型配置，查完即关（不借用调用方的事务），再建客户端。"""

    def __init__(
        self,
        session_factory: SessionFactory,
        models: Callable[[AsyncSession], ModelResolver],
    ) -> None:
        self._session_factory = session_factory
        self._models = models

    async def resolve(
        self,
        workspace_id: int | None,
        user_id: int | None,
        scenario: str,
        *,
        provider_id: str | None = None,
        effort: Effort | None = None,
    ) -> ResolvedModel:
        async with self._session_factory() as db:
            return await self._models(db).resolve(
                workspace_id, user_id, scenario, provider_id=provider_id, effort=effort
            )

    async def for_session(self, session: SessionModelOptions, scenario: str) -> ResolvedModel:
        async with self._session_factory() as db:
            return await self._models(db).for_session(session, scenario)

    async def for_frozen_job(
        self,
        workspace_id: int,
        user_id: int,
        scenario: str,
        *,
        model: str | None,
        provider_id: str | None,
    ) -> ResolvedModel:
        async with self._session_factory() as db:
            return await self._models(db).for_frozen_job(
                workspace_id, user_id, scenario, model=model, provider_id=provider_id
            )


def _scoped_tool_sources() -> tuple[ScopedToolProvider, ...]:
    """作用域工具来源：MCP 总开关打开时接上 MCP 来源，关闭时为空，回合不做任何 MCP I/O。"""
    if not settings.mcp_enabled:
        return ()
    return (mcp_tool_provider(detached_unit_of_work(AsyncSessionLocal)),)


def builtin_harness() -> Harness:
    """内置实现的完整装配：数据库会话存储、内置记忆、数据库 + .env 模型解析、规则链审核员。"""
    tools = platform_tool_set()
    return Harness(
        tools=tools,
        session_factory=AsyncSessionLocal,
        scheduler=run_scheduler(),
        sessions=DatabaseSessionStore,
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
        scoped_tools=_scoped_tool_sources(),
        mcp_connector=mcp_connector,
    )


@cache
def default_harness() -> Harness:
    """进程默认装配，首次取用时构造并缓存。"""
    return builtin_harness()


# 导入即登记进程级工具集：拿得到组装根，就一定能按名查到工具策略（同 database.engine 导入 registry）。
register_platform_tools(platform_tool_set())
