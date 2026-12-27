"""主 Agent 运行时：请求阶段准入、人工交互的决定与取消，以及后台执行的装配。"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import replace
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from artifact.service import ArtifactService
from core.context_usage import ContextWindow
from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import NullStreamBus, RunBus, RunStreamBus
from core.events import MAIN, ORCHESTRATOR_ACTOR, ErrorInfo, StreamEvent
from database.engine import AsyncSessionLocal
from harness.app.agent_service import ExecutionHandle
from harness.app.compaction import ContextCompaction
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelClient,
    ModelResolver,
    ResolvedModel,
    ToolCallReviewer,
)
from harness.app.sandbox_port import SandboxAccess
from harness.app.subagent_catalog import build_teammate_spec, get_subagent_spec
from harness.app.tool_resolver import ResolvedScope, TurnToolResolver
from harness.app.tool_set import ToolSet
from harness.domain.context import messages_from_rows
from harness.domain.execution import ExecutionRouting
from harness.domain.memory import TurnRef
from harness.domain.messages import UserMessage
from harness.domain.prompts.runs import render_execution_report
from harness.domain.roles.subagent import AgentType
from harness.domain.tool import ScopedGrant, SubAgentLauncher, ToolCaller, ToolScope, WakeSink
from hooks import HookContext, HookEvent, get_hook_registry
from runtime.artifact_context import load_model_artifacts
from runtime.calls import RunCalls
from runtime.execution import (
    admitted_handle,
    commit_admission,
    commit_tool_batch,
    dispatch_wakes,
    launch_turn_execution,
    stream_cursor,
    write_detached_run_end,
)
from runtime.lead import LeadExecution, LeadRun, turn_failure_info
from runtime.lead_context import estimate_context_window, lead_role
from runtime.operations.activation import read_teammate_source
from runtime.operations.admission import (
    MessageTarget,
    admit_message,
    preview_message,
    replay_client_input,
)
from runtime.operations.calls import TurnResults
from runtime.operations.config import read_context_kind, read_context_material
from runtime.operations.interaction import (
    CancelledInteraction,
    Decided,
    DecisionInput,
    cancel_interaction,
    decide_interaction,
    interaction_turn,
)
from runtime.operations.turn import load_turn_start, read_active_plan, read_skill_catalog
from runtime.subagent import TeammateLaunch
from runtime.team import TeamRuntime
from runtime.team_collaboration import TeamTurn
from runtime.team_delegation import TeamNeedsAttention, stop_pending
from runtime.turn_config import TurnConfiguration, configure_teammate_spec, configure_turn
from runtime.workflow import WorkflowRuntime
from session.contexts import get_context_kind
from session.service import SessionService, SessionView, TurnLaunch, TurnStart
from team.service import ActivationLaunch

logger = logging.getLogger(__name__)


class AgentRuntime:
    """主 Agent 运行时：准入、人工交互的请求路径与恢复前半段，按组合装配后台执行体。"""

    def __init__(
        self,
        user_id: UUID | None = None,
        workspace_id: UUID | None = None,
        llm: ModelClient | None = None,
        *,
        reviewer_for: Callable[[AsyncSession], ToolCallReviewer],
        memory_for: Callable[[], MemoryProvider],
        models: ModelResolver,
        tools: ToolSet,
        tool_resolver: TurnToolResolver,
        compact_model: Callable[[], ResolvedModel],
        subagents: SubAgentLauncher,
        team_for: Callable[[], TeamRuntime],
        workflow_for: Callable[[], WorkflowRuntime],
        sandboxes: SandboxAccess,
        wake: WakeSink,
    ):
        """初始化 Agent 主运行时依赖，具体实现全部由组装根（harness/bootstrap.py）注入。

        llm 是注入的模型客户端，注入后不再按会话解析模型；
        reviewer_for、memory_for 按执行现建审核员（权限判定经读取操作）与记忆 Provider；
        models 是模型解析器（读取操作取工作区模型配置，不绑定会话）；tools 是平台工具集，tool_resolver 在后台
        执行里每回合解析一次作用域工具；compact_model 在未解析出压缩模型时现建 .env 的 compact 场景模型；
        subagents 是 Agent 工具用的子代理启动器；sandboxes 是会话沙箱入口（工具经它按调用拿门面）；
        wake 收集执行期间产生的后继运行提示，请求路径在提交后直接启动；
        每个后台执行使用独立的 AsyncSession。
        """
        self.user_id = user_id
        self.workspace_id = workspace_id
        self.llm = llm
        # 压缩快照由执行体条件写回；未解析出压缩模型时调用组装根给的工厂现建。
        self.compact_service = ContextCompaction(default_model=compact_model)
        self.reviewer_for = reviewer_for
        self.memory_for = memory_for
        self.models = models
        self.tools = tools
        self.tool_resolver = tool_resolver
        self.subagents = subagents
        self.team_for = team_for
        self.workflow_for = workflow_for
        self.sandboxes = sandboxes
        self._wake = wake
        # 按会话配置之前的回合配置：默认 Agent；注入客户端时模型取客户端自带的默认参数。
        model = None
        if llm is not None:
            model = ResolvedModel.from_client(llm)
        self.configuration = TurnConfiguration.for_lead(
            None, tools=tools, subagents=subagents, model=model
        )
        # 执行之外没有事件流订阅方；后台启动时由 bind_execution 替换。
        self.bus: RunBus = NullStreamBus()

    def bind_execution(self, bus: RunStreamBus) -> None:
        """把运行时绑定到一次后台执行的事件流。"""
        self.bus = bus

    def _lead_run(self, session_id: UUID, turn_id: UUID) -> LeadRun:
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        return LeadRun(
            session_id=session_id,
            turn_id=turn_id,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
        )

    async def _configure_agent(
        self,
        db: AsyncSession,
        session: SessionView,
        resolved: ResolvedScope | None = None,
        *,
        calls: RunCalls | None = None,
        coordinated_team: bool = False,
        turn_id: UUID | None = None,
    ) -> None:
        """按会话绑定刷新回合配置；解析出压缩模型时同步给上下文压缩。

        配置经读取操作读、模型经模型解析器解析，各自读完事务即结束。resolved 是后台执行本回合解析出的作用域工具，
        calls 是执行体的工具调用落库方式；请求路径都不传：只用平台工具，网关只做校验、不能执行工具。
        """
        configuration = await configure_turn(
            db,
            session,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            models=self.models,
            tools=self.tools,
            subagents=self.subagents,
            binding=calls,
            injected=self.llm,
            coordinated_team=coordinated_team,
            turn_id=turn_id,
            resolved=resolved,
        )
        if configuration.compact_model is not None:
            self.compact_service.model = configuration.compact_model
        if calls is not None:
            # 上下文可覆盖同名平台工具。意图和恢复必须沿用网关最终选定的策略。
            calls.policies = configuration.policies
        self.configuration = configuration

    async def _resolve_scope(self) -> ResolvedScope:
        """后台执行每回合解析一次作用域工具，身份取运行时可信的用户与工作区。

        请求路径（start、保存人工响应）不调用：解析远程工具可能要几秒，不能拖慢准入。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        scope = ToolScope(workspace_id=self.workspace_id, user_id=self.user_id)
        return await self.tool_resolver.resolve(scope)

    async def estimate_compacted_context(
        self, db: AsyncSession, session: SessionView, history: list[dict[str, Any]],
    ) -> ContextWindow | None:
        """预览压缩后的主 Agent 输入，记忆采用最近一轮已经冻结的召回。"""
        resolved = await self._resolve_scope()
        configuration = await configure_turn(
            db,
            session,
            user_id=session.user_id,
            workspace_id=session.workspace_id,
            models=self.models,
            tools=self.tools,
            subagents=self.subagents,
            binding=None,
            injected=self.llm,
            resolved=resolved,
            resolve_compactor=False,
        )
        model = configuration.require_model()
        settings = configuration.round_settings(session)
        if not settings.model_id:
            return None

        catalog = await read_skill_catalog(
            db, session.workspace_id, configuration.skill_ids, configuration.builtin_skill_names
        )
        plan = await read_active_plan(db, session.id)
        material = await read_context_material(
            db, session, configuration.context_kind, configuration.context_id, turn_id=None,
        )
        latest_turn = await SessionService(db).latest_turn_id(session.id)
        memory = None
        if latest_turn is not None:
            turn = TurnRef(session.workspace_id, session.user_id, session.id, latest_turn)
            memory = await self.memory_for().inherited(db, turn)
        await db.commit()

        messages = await load_model_artifacts(
            messages_from_rows(history),
            workspace_id=session.workspace_id,
            user_id=session.user_id,
        )
        if memory is not None and memory.message_prefix:
            messages += (UserMessage(text=memory.message_prefix),)
        role = lead_role(
            session,
            configuration,
            skills_catalog=catalog,
            memory=memory,
            active_plan=plan,
            context_material=material,
        )
        tools = configuration.tools_for_mode(plan is not None)
        context = role.context(messages, tools.to_specs())
        return await estimate_context_window(context, model, settings)

    async def start(
        self,
        db: AsyncSession,
        session_id: UUID | None,
        user_content: str,
        *,
        agent_id: UUID | None = None,
        team_definition_id: UUID | None = None,
        model_options: dict[str, Any] | None = None,
        client_input_id: str | None = None,
        artifact_ids: list[UUID] | None = None,
        application_context: dict[str, Any] | None = None,
        routing: ExecutionRouting | None = None,
    ) -> ExecutionHandle:
        """校验本次执行对象及模型，执行 UserPromptSubmit，将原文、附加上下文和执行快照入队。

        新会话先分配真实 ID 供 Hook 使用，准入成功后统一提交并唤醒后台执行。
        已入队的客户端发言 ID 直接跟随原任务。并发重复请求以唯一索引先写入的一方为准。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        target = MessageTarget(
            session_id=session_id,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            agent_id=agent_id,
            routing=routing,
            team_definition_id=team_definition_id,
            model_options=model_options or None,
            client_input_id=client_input_id,
            application_context=application_context,
            artifact_ids=artifact_ids or None,
        )
        if client_input_id is not None:
            replay = await replay_client_input(db, target, user_content)
            if replay is not None:
                return admitted_handle(replay)
        if artifact_ids:
            artifact_references = await ArtifactService(db).require_submission_references(
                artifact_ids,
                self.workspace_id,
                self.user_id,
            )
            target = replace(target, artifact_references=artifact_references)
        if session_id is None:
            opened = await SessionService(db).open_for_message(
                user_content,
                self.user_id,
                self.workspace_id,
                agent_id=agent_id,
                team_definition_id=team_definition_id,
                routing=routing,
            )
            target = replace(target, session_id=opened.id, new_session=True)
        preview = await preview_message(db, target)
        assert target.session_id is not None and preview.session is not None
        # 准入前解析实际模型，缺配置通过普通 JSON 错误返回；注入客户端时不解析。
        if self.llm is None:
            await self._configure_agent(db, preview.session)
        # Hook 可能调用外部服务，完成后再写入用户发言。
        additional_context = await apply_user_prompt_hooks(
            target.session_id, UserMessage(text=user_content).text
        )
        admitted = await admit_message(db, target, user_content, additional_context)
        return await commit_admission(db, admitted)

    async def teammate_launch(
        self,
        db: AsyncSession,
        session_id: UUID,
        agent_type: AgentType | None,
        *,
        agent_id: UUID | None = None,
        activation: ActivationLaunch,
    ) -> TeammateLaunch:
        """普通队友继承会话配置，单轮协作按实际轮次、成员绑定和只读范围准备。"""
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        # 先解析作用域工具（MCP 走网络），再读库：网络往返不落在读事务里。
        resolved = await self._resolve_scope()
        source = await read_teammate_source(
            db, session_id, self.workspace_id, agent_id, activation=activation,
        )
        if source.session.user_id != self.user_id:
            raise AgentException.message("队友激活与会话用户不匹配", status_code=403)
        coordinated = source.assignment is not None
        await self._configure_agent(db, source.session, resolved, coordinated_team=coordinated)
        if coordinated and self.configuration.context_id != source.context_id:
            raise AgentException.message("成员所属业务上下文已变更", status_code=409)
        parent_names = self.configuration.tools.names
        grant = self.configuration.gateway.scoped
        if source.agent is not None:
            config = source.agent
            spec = build_teammate_spec(config)
            if coordinated:
                spec = configure_teammate_spec(spec, source, self.configuration.context_kind)
            allowed_skill_names: frozenset[str] | None = frozenset(config.skill_names)
            scoped: ScopedGrant | None = None
            if grant is not None and not source.read_only:
                scoped = grant.bound(config.tool_binding()).narrowed(parent_names)
        else:
            if agent_type is None:
                raise AgentException.message("团队成员缺少子代理类型")
            spec = get_subagent_spec(agent_type)
            allowed_skill_names = self.configuration.allowed_skill_names
            # 内置队友使用普通工作区工具，不能把主线的额外授权解释成同名工作区技能。
            if allowed_skill_names is not None:
                allowed_skill_names = allowed_skill_names.difference(
                    self.configuration.builtin_skill_names
                )
            scoped = spec.inherit_scoped(grant, parent_names)
        return TeammateLaunch(
            spec=spec,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            parent_turn_id=source.latest_turn_id,
            parent_allowed_tool_names=parent_names,
            allowed_skill_names=allowed_skill_names,
            scoped=scoped,
        )

    async def start_resume(
        self,
        db: AsyncSession,
        session_id: UUID,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> ExecutionHandle:
        """提交人工交互的决定并跟随该轮次（§11.2）：决定操作 CAS 记录后立即返回，请求里不执行任何工具、
        决定提交后由本进程启动后台执行。

        事件流的游标在决定之前取：决定提交之后才可能有接着执行的事件，跟随方一个不漏；挂起那次执行晚到的
        run_end（awaiting_interaction）在下一次运行开始之前不下发。同一决定的重放与提问被取消（回合已中断，
        补写了 run_end）按订阅语义返回现状。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        turn_id = await interaction_turn(db, session_id, request_id)
        cursor = await stream_cursor(turn_id)
        decided = await self.decide(db, session_id, request_id, kind, response_payload)
        await db.commit()
        await dispatch_wakes(decided.wake)
        if decided.termination is not None:
            await write_detached_run_end(
                decided.turn_id,
                decided.termination,
                cancelled=True,
                closing=decided.termination.closing,
            )
        logger.info(
            "人工交互已决定",
            extra={
                "session_id": session_id,
                "turn_id": str(decided.turn_id),
                "kind": kind,
                "replay": decided.replay,
            },
        )
        follow: Literal["next_run", "subscribe"] = "next_run"
        if decided.replay or decided.termination is not None:
            follow = "subscribe"
        return ExecutionHandle(
            turn_id=decided.turn_id,
            session_id=session_id,
            start_cursor=cursor,
            follow=follow,
        )

    async def decide(
        self,
        db: AsyncSession,
        session_id: UUID,
        request_id: UUID,
        kind: str,
        response_payload: dict[str, Any],
    ) -> Decided:
        """在当前请求会话中保存决定，并在提交后派发运行提示。格式错误、无权限与冲突以 HTTP 错误返回。

        提问被取消时回合已在脚本里中断、不再续跑：提交之后按序补写终态带回的会话快照与 turn_end（前端据此离开
        等待交互状态），最后补写 run_end(interrupted, cancelled)；数据库是事实来源，写事件流失败只记日志。
        """
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        # 人工审批请求在 HTTP 请求路径执行；此时 self.tools 通常只有平台工具。
        # 只有审批修改参数时才需要 schema 校验，在线配置的 apply_draft 等上下文工具
        # 必须补回同一份注册表；普通 allow_once / always_allow 不增加额外读事务。
        decision_tools = self.tools
        if kind == "tool_approval" and response_payload.get("updated_input") is not None:
            context_kind = await read_context_kind(db, session_id)
            if context_kind is not None:
                context = get_context_kind(context_kind)
                if context is not None:
                    scoped = context.tools_for(decision_tools.names)
                    decision_tools = decision_tools.with_tools(*scoped)
        decision = DecisionInput(
            session_id=session_id,
            request_id=request_id,
            kind=kind,
            response_payload=response_payload,
            user_id=self.user_id,
            workspace_id=self.workspace_id,
            tools=decision_tools,
        )
        decided = await decide_interaction(db, decision)
        return decided

    async def cancel_interaction(
        self,
        db: AsyncSession,
        session_id: UUID,
        suspension_id: UUID,
    ) -> CancelledInteraction:
        """取消等人的暂停点（§11.3）：一个写入操作中断回合，提交后按序补写会话快照、turn_end 与 run_end(interrupted,
        cancelled)，让快照离开 awaiting_interaction（与提问被取消、停止按钮同一条收尾）；等待期间排队的发言由同一事务
        建的后继回合认领，提示随提交交给调度器。交回暂停点与轮次终态（接口据此给出会话运行态与后继回合）。"""
        if self.user_id is None or self.workspace_id is None:
            raise AgentException.message("缺少可信用户或工作区上下文")
        cancelled = await cancel_interaction(
            db, session_id, suspension_id, self.user_id, self.workspace_id
        )
        termination = cancelled.termination
        await db.commit()
        await dispatch_wakes(termination.wake)
        # 数据库是事实来源：run_end 在终态提交之后补写，写事件流失败只记日志，不影响已提交的取消。
        await write_detached_run_end(
            termination.turn_id, termination, cancelled=True, closing=termination.closing
        )
        logger.info(
            "人工交互已取消",
            extra={
                "session_id": session_id,
                "turn_id": str(termination.turn_id),
                "kind": ",".join(cancelled.kinds),
                "suspension_id": str(suspension_id),
            },
        )
        return cancelled

    async def launch_turn(self, launch: TurnLaunch) -> ExecutionHandle:
        """启动已转为运行状态的回合。"""

        async def body(bus: RunStreamBus, db: AsyncSession) -> None:
            self.bind_execution(bus)
            await self._produce(db, launch, bus)

        return await launch_turn_execution(
            turn_id=launch.turn_id,
            session_id=launch.session_id,
            body=body,
            failure_event=lambda exc: StreamEvent.error_event(
                MAIN, launch.session_id, turn_failure_info(exc)
            ),
        )

    async def _prepare_execution(
        self,
        db: AsyncSession,
        start: TurnStart,
        resolved: ResolvedScope,
        run: LeadRun,
    ) -> LeadExecution:
        """准备阶段（§6.2 preparing）：按会话解析回合配置，配置与模型各是一次读取操作；作用域工具已在读之外解析好。"""
        calls = self.turn_calls(db, run, start.session.agent_id, resolved.policies)
        async with AsyncSessionLocal() as config_db:
            coordinated = (
                start.turn.origin == "user" and start.session.team_definition_id is not None
            )
            await self._configure_agent(
                config_db,
                start.session,
                resolved,
                calls=calls,
                coordinated_team=coordinated,
                turn_id=run.turn_id,
            )
        return self.lead_execution(run, calls, db)

    def turn_calls(
        self,
        db: AsyncSession,
        run: LeadRun,
        agent_id: UUID | None,
        policies: ToolSet,
    ) -> RunCalls:
        """本回合工具调用的落库方式：账本记在本回合名下，结果行写进本回合的会话消息，写带本回合的执行权检查。"""
        return RunCalls(
            db=db,
            session_id=run.session_id,
            caller=ToolCaller.lead(run.turn_id),
            target=TurnResults(run.session_id, run.turn_id),
            bus=self.bus,
            agent_id=agent_id,
            policies=policies,
            sandboxes=self.sandboxes,
            wake=self._wake,
        )

    def lead_execution(
        self, run: LeadRun, calls: RunCalls, db: AsyncSession
    ) -> LeadExecution:
        """按当前回合配置装配执行体：审核员与记忆 Provider 按执行现建。"""
        return LeadExecution(
            run=run,
            bus=self.bus,
            configuration=self.configuration,
            calls=calls,
            reviewer=self.reviewer_for(db),
            memory=self.memory_for(),
            compaction=self.compact_service,
        )

    async def _begin(
        self, db: AsyncSession, session_id: UUID, turn_id: UUID
    ) -> tuple[TurnStart, LeadExecution]:
        """读现场、解析作用域工具并准备执行体。"""
        run = self._lead_run(session_id, turn_id)
        async with AsyncSessionLocal() as read_db:
            start = await load_turn_start(read_db, session_id, turn_id)
        resolved = await self._resolve_scope()
        execution = await self._prepare_execution(db, start, resolved, run)
        return start, execution

    async def _produce(
        self, db: AsyncSession, launch: TurnLaunch, bus: RunStreamBus
    ) -> None:
        """按回合快照执行，业务工具和审批始终由当前上下文授权的主线处理。"""
        start, execution = await self._begin(db, launch.session_id, launch.turn_id)
        if self.configuration.context_id != launch.context_id:
            raise AgentException.message("本轮业务上下文已变更，请重新发言", status_code=409)
        if start.turn.origin == "user" and start.session.team_definition_id is not None:
            roster = launch.delegated_team
            if roster is None or roster.definition_id != start.session.team_definition_id:
                raise AgentException.message("本轮团队名单快照无效", status_code=409)
            # 首次委派前也可能挂起，恢复时始终按本轮冻结名单装配相同的工具边界。
            execution.team = TeamTurn(
                db,
                start=start,
                roster=roster,
                configuration=self.configuration,
                runtime=self.team_for(),
                bus=bus,
            )

        async def run_workflow() -> bool:
            report = await self.workflow_for().run_in_context(
                db,
                bus,
                launch,
                self.configuration.scoped,
                context_kind=self.configuration.context_kind,
            )
            if report is None:
                return False
            await SessionService(db).attach_execution_report(
                launch.turn_id, render_execution_report(report)
            )
            await commit_tool_batch(db)
            return True

        try:
            if launch.interaction:
                await execution.continue_interaction(start)
            elif launch.workflow_id is not None:
                await execution.run_turn(start, run_workflow)
            else:
                await execution.run_turn(start)
        except TeamNeedsAttention as exc:
            try:
                await commit_tool_batch(db)
            finally:
                await stop_pending(db, launch.turn_id)
            successor = await SessionService(db).abandon_turn(
                launch.session_id, launch.turn_id, exc.parent_id
            )
            self._wake(successor)
            error = ErrorInfo(
                code="TURN_NEEDS_ATTENTION",
                message=f"团队成员「{exc.member.name}」执行中断，结果未知，未自动重试",
                fatal=True,
            )
            await bus.emit(StreamEvent.error_event(MAIN, launch.session_id, error))
        except (asyncio.CancelledError, Exception) as exc:
            if execution.team and execution.team.state.phase not in ("lead_only", "completed"):
                # 业务失败保留已执行的工具账本。取消和数据库错误沿用执行包装层的回滚语义。
                try:
                    rollback = (asyncio.CancelledError, SQLAlchemyError, DatabaseTimeoutError)
                    if not isinstance(exc, rollback):
                        await commit_tool_batch(db)
                finally:
                    await stop_pending(db, launch.turn_id)
            raise


async def apply_user_prompt_hooks(session_id: UUID, user_content: str) -> str | None:
    """触发 UserPromptSubmit Hook，返回要随输入落库的附加上下文（多个 hook 的结果段间空一行）。

    新会话已在准入之前建好，session_id 总是真实会话；这条输入由哪个回合认领要到轮次边界才确定，不带 turn_id。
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
