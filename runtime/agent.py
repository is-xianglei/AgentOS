"""主 Agent 运行时：请求阶段准入、人工交互的决定与取消，以及后台执行的装配。

准入只把用户发言入队（docs/short-transaction-design.md §8.3）：会话有活跃回合时注入它，没有时建 queued 回合，
提交后把唤醒提示交给本进程调度器；调度器认领之后经 launch_turn 启动后台执行（§9）。
人工交互的决定与取消各是一个写脚本（runtime/scripts/interaction.py，§11.2、§11.3），经工作单元网关提交后立即返回：
请求里不执行任何工具、不认领租约；已决定的回合回到待认领，由调度器认领后在事务之外接着执行本批工具。
后台执行体是 runtime/lead.py 的 LeadExecution：不持有数据库会话，每个时点经工作单元网关落库
（§6.2）。本运行时只在准备阶段用自己的数据库会话读回合配置（读完即结束事务）。
回合配置（模型、工具边界、Agent 绑定、委派目录）见 turn_config，工具执行见 tool_execution，回合循环见 lead_loop。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService
from core.errors import AgentException, LeaseLostError
from core.event_bus import NullStreamBus, RunBus, RunStreamBus
from core.events import ORCHESTRATOR_ACTOR
from harness.app.agent_service import ExecutionHandle
from harness.app.compaction import ContextCompaction
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelClient,
    ModelResolver,
    ResolvedModel,
    SubAgentLauncher,
    ToolCallReviewer,
)
from harness.app.session_port import SessionStore, StoredSession
from harness.app.subagent_catalog import build_teammate_spec, get_subagent_spec
from harness.app.tool_resolver import ResolvedScope, TurnToolResolver
from harness.app.tool_set import ToolSet
from harness.app.uow_port import SchedulerHints, UnitOfWork
from harness.domain.messages import UserMessage
from harness.domain.roles.subagent import AgentType
from harness.domain.tool import ScopedGrant, ToolCaller, ToolScope
from hooks import HookContext, HookEvent, get_hook_registry
from runtime.calls import RunCalls
from runtime.execution import (
    admit_and_hint,
    launch_turn_execution,
    stream_cursor,
    write_detached_run_end,
)
from runtime.lead import LeadExecution, LeadRun, TurnFences, fail_unprepared
from runtime.scripts.interaction import (
    Decided,
    DecisionInput,
    SuspensionView,
    cancel_interaction,
    decide_interaction,
    interaction_turn,
)
from runtime.scripts.calls import TurnResults
from runtime.scripts.turn import load_turn_start
from runtime.subagent import SessionFactory, TeammateLaunch
from runtime.turn_config import TurnConfiguration, configure_turn
from session.service import TurnClaim, TurnStart
from team.service import TeamService
from team_definition.service import TeamDefinitionService, TeamLaunchRoster
from tools.actions import UnitOfWorkFactory

logger = logging.getLogger(__name__)


class AgentRuntime:
    """主 Agent 运行时：准入、人工交互的请求路径与恢复前半段，按组合装配后台执行体。"""

    def __init__(
        self,
        db: AsyncSession,
        user_id: int | None = None,
        workspace_id: int | None = None,
        llm: ModelClient | None = None,
        *,
        reviewer_for: Callable[[UnitOfWork], ToolCallReviewer],
        memory_for: Callable[[UnitOfWork], MemoryProvider],
        sessions: SessionStore,
        models: ModelResolver,
        tools: ToolSet,
        tool_resolver: TurnToolResolver,
        compact_model: Callable[[], ResolvedModel],
        subagents: SubAgentLauncher,
        unit_of_work: UnitOfWorkFactory,
        hints: SchedulerHints,
        session_factory: SessionFactory,
        rebuild: Callable[[AsyncSession], AgentRuntime],
    ):
        """初始化 Agent 主运行时依赖，具体实现全部由组装根（harness/bootstrap.py）注入。

        llm 是注入的模型客户端，注入后不再按会话解析模型，后台重建运行时时随之传递；
        reviewer_for、memory_for 按本执行的工作单元网关构造审核员（权限判定经读脚本）与记忆 Provider；
        models 按会话解析主模型与压缩模型；tools 是平台工具集，tool_resolver 在后台执行里每回合解析一次
        作用域工具；compact_model 在未解析出压缩模型时现建 .env 的 compact 场景模型；
        subagents 是 Agent 工具用的子代理启动器；unit_of_work 按事件总线构造属于本执行的工作单元网关；
        hints 是本进程调度器的提示口：准入与交互取消提交之后把新建回合的唤醒提示交给它；
        session_factory 为后台执行打开独立数据库会话，rebuild 在其中重建运行时。
        """
        self.db = db
        self.user_id = user_id
        self.workspace_id = workspace_id
        self.llm = llm
        self.sessions = sessions
        # 压缩快照由执行体条件写回；未解析出压缩模型时调用组装根给的工厂现建。
        self.compact_service = ContextCompaction(default_model=compact_model)
        self.reviewer_for = reviewer_for
        self.memory_for = memory_for
        self.models = models
        self.tools = tools
        self.tool_resolver = tool_resolver
        self.subagents = subagents
        self.unit_of_work = unit_of_work
        self.hints = hints
        self._session_factory = session_factory
        self._rebuild = rebuild
        # 按会话配置之前的回合配置：默认 Agent、标准模式；注入客户端时模型取客户端自带的默认参数。
        model = None
        if llm is not None:
            model = ResolvedModel.from_client(llm)
        self.configuration = TurnConfiguration.for_lead(
            None, tools=tools, subagents=subagents, model=model
        )
        # 执行之外(准入、交互的决定与取消)没有事件流的写入权,事件直接丢弃;执行内由 bind_execution 替换。
        self.bus: RunBus = NullStreamBus()
        # 当前执行的租约持有者与它的工作单元网关；未绑定执行时为 None。
        self.lease_owner: str | None = None
        self.uow: UnitOfWork | None = None

    def bind_execution(self, bus: RunStreamBus, lease_owner: str) -> None:
        """把运行时绑定到一次后台执行的事件流与租约：工作单元网关属于这次执行。"""
        self.bus = bus
        self.lease_owner = lease_owner
        self.uow = self.unit_of_work(bus)

    def _require_uow(self) -> UnitOfWork:
        if self.uow is None:
            raise AgentException.message("运行时没有绑定执行，不能运行回合")
        return self.uow

    def _lead_run(self, session_id: int, turn_id: UUID) -> LeadRun:
        if self.lease_owner is None:
            raise AgentException.message("运行时没有绑定执行，不能运行回合")
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        return LeadRun(
            session_id=session_id,
            turn_id=turn_id,
            owner=self.lease_owner,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
        )

    async def _configure_agent(
        self,
        session: StoredSession,
        resolved: ResolvedScope | None = None,
        *,
        calls: RunCalls | None = None,
    ) -> None:
        """按会话绑定刷新回合配置；解析出压缩模型与阈值时同步给上下文压缩。

        resolved 是后台执行本回合解析出的作用域工具，calls 是执行体的工具调用落库方式；
        请求路径都不传：只用平台工具，网关只做校验、不能执行工具。
        """
        configuration = await configure_turn(
            self.db,
            session,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            models=self.models,
            tools=self.tools,
            subagents=self.subagents,
            binding=calls,
            injected=self.llm,
            resolved=resolved,
        )
        if configuration.compact_model is not None:
            self.compact_service.model = configuration.compact_model
        if configuration.compact_threshold is not None:
            self.compact_service.threshold = configuration.compact_threshold
        self.configuration = configuration

    async def _resolve_scope(self) -> ResolvedScope:
        """后台执行每回合解析一次作用域工具，身份取运行时可信的用户与工作区。

        请求路径（start、保存人工响应）不调用：解析远程工具可能要几秒，不能拖慢准入。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        scope = ToolScope(workspace_id=self.workspace_id, user_id=self.user_id)
        return await self.tool_resolver.resolve(scope)

    async def start(
        self,
        session_id: int | None,
        user_content: str,
        *,
        agent_id: int | None = None,
        team_definition_id: int | None = None,
        model_options: dict[str, Any] | None = None,
    ) -> ExecutionHandle:
        """请求阶段准入:校验目标 → 事务之外执行 UserPromptSubmit → 按需建会话、用户发言连同附加上下文入队
        (注入活跃回合或建 queued 回合)→ 校验模型配置 → 提交。

        准入失败直接以 HTTP 错误返回;成功后提交,把新建回合的唤醒提示交给调度器,由它认领并启动后台执行。
        会话有活跃回合(执行中、等待审批或待认领)时发言注入它(P1),句柄带 input_id。
        新建 Team 会话时先取 Team 名单(不可用时报错,不执行 hook),建会话后预建运行时团队与 idle 成员,
        与准入同一事务,任何一步失败都整体回滚,不留空会话。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        # 编排放在运行时:session 域反向依赖 team_definition 会成环。已有会话只校验不能切换 Team。
        roster: TeamLaunchRoster | None = None
        if session_id is None and team_definition_id is not None:
            roster = await self.db.run_sync(
                lambda sync_db: TeamDefinitionService(sync_db).require_launch_roster(
                    team_definition_id,
                    self.workspace_id,
                )
            )
        additional_context = await self._prompt_context(
            session_id,
            user_content,
            agent_id=agent_id,
            team_definition_id=team_definition_id,
            model_options=model_options,
        )
        # 没有模型选项、没有 Team 时不传对应参数，沿用会话当前设置。
        admit_kwargs: dict[str, Any] = {}
        if model_options:
            admit_kwargs["model_options"] = model_options
        if team_definition_id is not None:
            admit_kwargs["team_definition_id"] = team_definition_id
        if additional_context is not None:
            admit_kwargs["additional_context"] = additional_context
        admission = await self.sessions.admit_message(
            session_id,
            user_content,
            self.user_id,
            self.workspace_id,
            agent_id,
            **admit_kwargs,
        )
        session = admission.session
        if roster is not None:
            # 名单快照进运行时团队,之后修改或停用 Team 定义不影响本会话;回合配置据此渲染名单。
            await self.db.run_sync(
                lambda sync_db: TeamService(sync_db).seed_roster(
                    session.id,
                    team_name=roster.name,
                    members=roster.members,
                    creator_id=str(self.user_id),
                )
            )
        # 准入前解析实际模型，缺配置通过普通 JSON 错误返回；注入客户端时不解析。
        if self.llm is None:
            await self._configure_agent(session)
        return await admit_and_hint(self.db, self.hints, admission)

    async def _prompt_context(
        self,
        session_id: int | None,
        user_content: str,
        *,
        agent_id: int | None,
        team_definition_id: int | None,
        model_options: dict[str, Any] | None,
    ) -> str | None:
        """UserPromptSubmit（docs/short-transaction-design.md §8.1）：入队之前对这条发言执行一次，附加上下文随输入
        落库，组装模型请求时追加在它入史的消息之后，续跑不再执行。

        先按准入的规则读一次目标会话（校验不通过直接报错、不执行 hook），再结束读事务：hook 可能要等外部服务，
        不夹在事务里。极速模式不执行。
        """
        assert self.user_id is not None and self.workspace_id is not None
        mode = await self.sessions.message_mode(
            session_id,
            self.user_id,
            self.workspace_id,
            agent_id,
            team_definition_id,
            model_options,
        )
        await self.db.commit()
        if mode == "turbo":
            return None
        return await apply_user_prompt_hooks(session_id, UserMessage(text=user_content).text)

    async def teammate_launch(
        self,
        session_id: int,
        agent_type: AgentType | None,
        *,
        agent_id: int | None = None,
    ) -> TeammateLaunch:
        """队友一次激活的运行边界：按会话当前的 lead 配置解析，与 lead 回合继承给队友的规则一致。

        工具名单取 lead 本回合的工具集（不按 Plan Mode 裁剪），作用域工具按成员规格继承；
        极速模式没有工具，不能运行队友。agent_id 非空表示 Team 名单里的自建 Agent：规格由 Agent
        运行配置构造（每次激活现读，Agent 修改后下次激活生效，停用或删除时按激活失败收尾），
        Skill 白名单取 Agent 绑定，作用域工具取 Agent 绑定再收窄到 lead 名单，与委派自建 Agent 一致。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        # 先解析作用域工具（MCP 走网络），再读库：网络往返不落在读事务里。
        resolved = await self._resolve_scope()
        session = await self.sessions.get_required(session_id)
        await self._configure_agent(session, resolved)
        if self.configuration.turbo:
            raise AgentException.message("极速模式不能运行团队成员，请切换标准模式后再给它发消息")
        parent_names = self.configuration.tools.names
        grant = self.configuration.gateway.scoped
        if agent_id is not None:
            config = await self.db.run_sync(
                lambda sync_db: AgentDefinitionService(sync_db).get_runtime_config(
                    self.workspace_id,
                    agent_id,
                )
            )
            spec = build_teammate_spec(config)
            allowed_skill_names = frozenset(config.skill_names)
            scoped: ScopedGrant | None = None
            if grant is not None:
                scoped = grant.bound(config.tool_binding()).narrowed(parent_names)
        else:
            if agent_type is None:
                raise AgentException.message("团队成员缺少子代理类型")
            spec = get_subagent_spec(agent_type)
            allowed_skill_names = self.configuration.allowed_skill_names
            scoped = spec.inherit_scoped(grant, parent_names)
        return TeammateLaunch(
            spec=spec,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            parent_turn_id=await self.sessions.latest_turn_id(session_id),
            parent_allowed_tool_names=parent_names,
            allowed_skill_names=allowed_skill_names,
            scoped=scoped,
        )

    async def start_resume(
        self,
        session_id: int,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> ExecutionHandle:
        """提交人工交互的决定并跟随该轮次（§11.2）：决定脚本 CAS 记录后立即返回，请求里不执行任何工具、
        不认领租约；调度器认领已决定的回合后在事务外接着执行。

        事件流的游标在决定之前取：决定提交之后才可能有接着执行的事件，跟随方一个不漏；挂起那次执行晚到的
        run_end（awaiting_interaction）在下一次运行开始之前不下发。同一决定的重放与提问被取消（回合已中断，
        补写了 run_end）按订阅语义返回现状。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        # 鉴权的只读事务到此结束：请求作用域的会话不随 SSE 挂着事务。
        await self.db.commit()
        uow = self.unit_of_work(self.bus)
        turn_id = await uow.read(interaction_turn, session_id, request_id)
        cursor = await stream_cursor(turn_id)
        decided = await self.decide(session_id, request_id, kind, response_payload)
        logger.info(
            "人工交互已决定",
            extra={
                "session_id": session_id,
                "turn_id": str(decided.turn_id),
                "kind": kind,
                "replay": decided.replay,
            },
        )
        follow = "next_run"
        if decided.replay or decided.termination is not None:
            follow = "subscribe"
        return ExecutionHandle(
            turn_id=decided.turn_id,
            session_id=session_id,
            start_offset=decided.start_offset,
            start_cursor=cursor,
            follow=follow,
        )

    async def decide(
        self,
        session_id: int,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> Decided:
        """决定脚本经工作单元网关执行：提交之后唤醒提示交给调度器。格式错误、无权限与冲突以 HTTP 错误返回。

        提问被取消时回合已在脚本里中断、不再续跑：提交之后按序补写脚本交回的会话快照与 turn_end（前端据此离开
        等待交互状态），最后补写 run_end(interrupted, cancelled)；数据库是事实来源，写事件流失败只记日志。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        decision = DecisionInput(
            session_id=session_id,
            request_id=request_id,
            kind=kind,
            response_payload=response_payload,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            tools=self.tools,
        )
        decided = await self.unit_of_work(self.bus).write(None, decide_interaction, decision)
        if decided.termination is not None:
            await write_detached_run_end(
                decided.turn_id, decided.termination, cancelled=True, closing=decided.closing
            )
        return decided

    async def cancel_interaction(
        self,
        session_id: int,
        suspension_id: UUID,
    ) -> SuspensionView:
        """取消等人的暂停点（§11.3）：一个写脚本中断回合，提交后补写 run_end(interrupted, cancelled)，让快照离开
        awaiting_interaction；等待期间排队的发言由同一事务建的后继回合认领，提示随提交交给调度器。"""
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        cancelled = await self.unit_of_work(self.bus).write(
            None, cancel_interaction, session_id, suspension_id, self.user_id, self.workspace_id
        )
        termination = cancelled.termination
        # 数据库是事实来源：run_end 在终态提交之后补写，写事件流失败只记日志，不影响已提交的取消。
        await write_detached_run_end(termination.turn_id, termination, cancelled=True)
        logger.info(
            "人工交互已取消",
            extra={
                "session_id": session_id,
                "turn_id": str(termination.turn_id),
                "kind": ",".join(cancelled.kinds),
                "suspension_id": str(suspension_id),
            },
        )
        return cancelled.suspension

    async def launch_turn(self, claim: TurnClaim) -> ExecutionHandle:
        """调度器认领了回合（租约已提交）：在独立数据库会话里重建运行时、启动后台执行；待认领的新回合
        从头跑，人工交互已决定的回合接着执行挂起时那一批工具（§11.3），租约过期的回合按最后提交的阶段续跑（§6.3）。"""
        session_factory, rebuild = self._session_factory, self._rebuild

        async def body(bus: RunStreamBus) -> None:
            async with session_factory() as db:
                runtime = rebuild(db)
                runtime.bind_execution(bus, claim.owner)
                if claim.fresh:
                    await runtime._produce(claim.session_id, claim.turn_id)
                elif claim.interaction:
                    await runtime._produce_interaction(claim.session_id, claim.turn_id)
                else:
                    await runtime._produce_orphan(claim.session_id, claim.turn_id)

        return await launch_turn_execution(
            turn_id=claim.turn_id,
            session_id=claim.session_id,
            owner=claim.owner,
            start_offset=claim.start_offset,
            body=body,
            hints=self.hints,
        )

    async def _prepare_execution(
        self,
        start: TurnStart,
        resolved: ResolvedScope,
        fences: TurnFences,
    ) -> LeadExecution:
        """准备阶段（§6.2 preparing）：按会话解析回合配置，读配置用本运行时的数据库会话，读完即结束事务；
        作用域工具已在读事务之外解析好。之后的执行体不持有数据库会话。"""
        calls = self.turn_calls(fences, start.session.agent_id, resolved.policies)
        try:
            await self._configure_agent(start.session, resolved, calls=calls)
        finally:
            # 读配置的事务到此为止：执行体在事务之外调模型、执行工具。
            await self.db.rollback()
        return self.lead_execution(fences, calls)

    def turn_calls(
        self,
        fences: TurnFences,
        agent_id: int | None,
        policies: ToolSet,
    ) -> RunCalls:
        """本回合工具调用的落库方式：账本记在本回合名下，结果行写进本回合的会话消息，写带本回合的围栏。"""
        run = fences.run
        return RunCalls(
            self._require_uow(),
            session_id=run.session_id,
            caller=ToolCaller.lead(run.turn_id),
            target=TurnResults(run.session_id, run.turn_id),
            fence=fences.checkpoint,
            offset=lambda: self.bus.folded_offset,
            agent_id=agent_id,
            policies=policies,
        )

    def lead_execution(self, fences: TurnFences, calls: RunCalls) -> LeadExecution:
        """按当前回合配置装配执行体：审核员与记忆 Provider 按本执行的工作单元网关现建。"""
        uow = self._require_uow()
        return LeadExecution(
            fences=fences,
            uow=uow,
            bus=self.bus,
            configuration=self.configuration,
            calls=calls,
            reviewer=self.reviewer_for(uow),
            memory=self.memory_for(uow),
            compaction=self.compact_service,
        )

    async def _begin(
        self, session_id: int, turn_id: UUID
    ) -> tuple[TurnStart, LeadExecution] | None:
        """读现场、解析作用域工具、准备执行体；准备阶段失败时按回合失败收尾并返回 None。"""
        uow = self._require_uow()
        run = self._lead_run(session_id, turn_id)
        try:
            start = await uow.read(load_turn_start, session_id, turn_id)
            resolved = await self._resolve_scope()
            execution = await self._prepare_execution(start, resolved, TurnFences(run))
        except LeaseLostError:
            logger.info(
                "执行租约已失效，放弃本次执行",
                extra={"session_id": session_id, "turn_id": str(turn_id)},
            )
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            await fail_unprepared(uow, self.bus, run, exc)
            return None
        return start, execution

    async def _produce(self, session_id: int, turn_id: UUID) -> None:
        """后台执行:调度器认领的新回合,准备好执行体后跑完整回合;收尾由执行包装层负责。"""
        prepared = await self._begin(session_id, turn_id)
        if prepared is None:
            return
        start, execution = prepared
        await execution.run_turn(start)

    async def _produce_interaction(self, session_id: int, turn_id: UUID) -> None:
        """调度器认领的人工交互已决定的回合：接着执行挂起时那一批工具，再回到主循环（§11.3）。"""
        prepared = await self._begin(session_id, turn_id)
        if prepared is None:
            return
        start, execution = prepared
        await execution.continue_interaction(start)

    async def _produce_orphan(self, session_id: int, turn_id: UUID) -> None:
        """调度器认领的续跑执行：按最后提交的阶段接着跑（§6.3）。"""
        prepared = await self._begin(session_id, turn_id)
        if prepared is None:
            return
        start, execution = prepared
        await execution.resume(start)


async def apply_user_prompt_hooks(session_id: int | None, user_content: str) -> str | None:
    """触发 UserPromptSubmit Hook，返回要随输入落库的附加上下文（多个 hook 的结果段间空一行）。

    新会话的首条发言提交时会话还没建，session_id 为 None；由哪个回合认领此时也未知，不带 turn_id。
    """
    outcomes = await get_hook_registry().trigger(
        HookContext(
            event=HookEvent.USER_PROMPT_SUBMIT,
            session_id=session_id,
            actor=ORCHESTRATOR_ACTOR,
            user_content=user_content,
        )
    )
    extras = [o.additional_context for o in outcomes if o.additional_context]
    if extras:
        return "\n\n".join(extras)
    return None
