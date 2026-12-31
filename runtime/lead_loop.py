"""主 Agent 的回合循环：组装本回合的角色与工具，按 LeadLoopPolicy 跑共用的 ReAct 骨架。

轮次认领、读取上下文和保存模型结果各有事务边界。主模型、压缩模型与图片下载在事务外执行。
一批工具正常结束后提交本批写入，下一轮再读取模型上下文。
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, replace
from typing import Any, Protocol
from uuid import UUID

from core.config import settings
from core.errors import AgentException
from core.event_bus import RunBus
from core.events import MAIN, StreamEvent
from database.engine import AsyncSessionLocal
from harness.app.compaction import ContextCompaction
from harness.app.context_budget import assess_context
from harness.app.loop import (
    LoopExit,
    LoopPolicy,
    LoopRound,
    ModelRequest,
    StepResult,
    run_react_loop,
)
from harness.app.memory_port import MemoryProvider
from harness.app.ports import ModelSettings
from harness.domain.budget import ToolCallBudget
from harness.domain.context import Context, messages_from_rows
from harness.domain.memory import TurnRef
from harness.domain.messages import ToolCall, UserMessage, tool_use_ids
from harness.domain.roles.assistant import Assistant
from harness.domain.roles.compactor import Compactor
from runtime.artifact_context import bind_artifacts, load_model_artifacts
from runtime.calls import RunCalls
from runtime.execution import commit_tool_batch
from runtime.lead_context import lead_role
from runtime.operations.config import read_context_material
from runtime.operations.turn import (
    SuspendedInteraction,
    append_turn_message,
    begin_turn_round,
    load_turn_context,
    read_active_plan,
    read_skill_catalog,
    save_turn_snapshot,
)
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.team_collaboration import TeamTurn
from runtime.tool_execution import default_tool_budget
from runtime.turn_config import TurnConfiguration
from session.contexts import get_context_kind
from session.service import SessionView, TurnContext, TurnView

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LeadRun:
    """lead 一次执行的身份：会话、轮次与可信的用户、工作区。"""

    session_id: UUID
    turn_id: UUID
    user_id: UUID
    workspace_id: UUID

    def memory_turn(self) -> TurnRef:
        return TurnRef(
            workspace_id=self.workspace_id,
            user_id=self.user_id,
            session_id=self.session_id,
            turn_id=self.turn_id,
        )


class LeadLoopExecution(Protocol):
    """回合循环依赖的执行状态和工具调用入口。"""

    run: LeadRun
    team: TeamTurn | None
    bus: RunBus
    configuration: TurnConfiguration
    calls: RunCalls
    memory: MemoryProvider
    compaction: ContextCompaction

    async def stop_hooks(self, messages: list[dict[str, Any]]) -> str | None: ...

    async def run_tool_calls(
        self,
        assistant_message_id: UUID,
        tool_calls: list[ToolCall],
        done_ids: list[str],
        budget: ToolCallBudget,
    ) -> SuspendedInteraction | None: ...


@dataclass(frozen=True)
class TurnLoopResult:
    """一次 Turn 主循环的结果：挂起时带要发布的交互（挂起操作已提交），完成时带最终助手消息 ID。"""

    suspended: bool
    completed_message_id: UUID | None = None
    interaction: SuspendedInteraction | None = None


class LeadLoopPolicy(LoopPolicy[TurnLoopResult]):
    """主 Agent 的循环策略：上下文每轮从当前会话加载并按需压缩。

    没有工具调用时先跑 Stop hook（可要求续跑一轮）；工具阶段经执行体的工具执行者执行，可能挂起等待
    人工交互；用完轮次后不带工具再调一次收尾。回合级的工具预算、角色与
    「LLM调用开始/完成」「回合结束」观测日志都在这里。
    """

    def __init__(
        self,
        execution: LeadLoopExecution,
        *,
        session: SessionView,
        turn: TurnView,
        rendered_memories: str | None,
        role: Assistant,
        budget: ToolCallBudget,
        assembler: TurnEventAssembler,
        step: AgentStep,
    ) -> None:
        self._execution = execution
        self._configuration = execution.configuration
        self._session = session
        self._turn = turn
        self._session_id = session.id
        self._rendered_memories = rendered_memories
        self._role = role
        self._budget = budget
        self._assembler = assembler
        self._step = step
        # 观测用计时与轮次计数，仅供日志使用，不参与业务控制流。
        self._started = time.perf_counter()
        self._rounds = 0
        self._round_started = 0.0
        self._round_settings: ModelSettings | None = None
        self._current: list[dict[str, Any]] = []
        self._assistant_message_id: UUID | None = None
        self._stop_reason: str | None = None
        self._answer = ""

    async def before_round(self, loop_round: LoopRound) -> None:
        # 运行中追加的用户发言和 lead 收件（合计至多 20 条、2 万字）合并成一条用户消息入史。
        # 阶段推进到 model；认领事件在提交后发出。
        execution = self._execution
        stream_offset = await execution.bus.reserve()
        try:
            async with AsyncSessionLocal.begin() as db:
                started = await begin_turn_round(
                    db,
                    self._session_id,
                    self._turn.id,
                    stream_offset=stream_offset,
                )
            for event in started.events:
                await execution.bus.emit(event)
        finally:
            await execution.bus.release(stream_offset)
        claimed = started.inputs
        if claimed.user_inputs:
            logger.info(
                "lead 回合认领了运行中追加的用户发言",
                extra={
                    "session_id": self._session_id,
                    "turn_id": str(self._turn.id),
                    "count": claimed.user_inputs,
                },
            )
        if claimed.team_mails:
            logger.info(
                "lead 收到队友消息",
                extra={
                    "session_id": self._session_id,
                    "turn_id": str(self._turn.id),
                    "count": claimed.team_mails,
                },
            )

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        # 只压缩当前 Turn 之前的历史，原始请求和本轮工具轨迹始终完整保留。
        request = await self._load_request()
        self._round_settings = request.settings
        self._rounds += 1
        round_model = self._configuration.llm_attribution(self._round_settings)[1]
        self._round_started = time.perf_counter()
        logger.info(
            "LLM调用开始",
            extra={
                "session_id": self._session_id,
                "turn_id": str(self._turn.id),
                "round": self._rounds,
                "model": round_model,
                "msg_count": len(request.context.messages),
            },
        )
        return request

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        logger.info(
            "LLM调用完成",
            extra={
                "session_id": self._session_id,
                "turn_id": str(self._turn.id),
                "round": self._rounds,
                "duration_ms": round((time.perf_counter() - self._round_started) * 1000, 2),
            },
        )
        self._stop_reason = reply.llm_result.stop_reason
        if self._step.defer_answer and not reply.tool_calls:
            # 已委派的最终答复先等新交付、Stop hook 和验收，不能提前成为历史消息。
            self._assistant_message_id = None
            return
        # 落库中立块:库中不存任何 provider wire 形状,出站翻译由各 Client 现编。
        assert self._round_settings is not None
        self._assistant_message_id = await self._add_assistant(reply, self._round_settings)

    async def on_no_tool_calls(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[TurnLoopResult] | None:
        team = self._execution.team
        if team and self._step.defer_answer and await team.settle():
            # 即使发起请求时已收齐正式交付，迟到的补充邮件也会使候选失效。
            self._step.discard_answer()
            return None
        # Stop:回合即将结束时触发。hook 可返回 continuation 强制续跑
        # (作为一条 user 消息注入),否则正常结束本回合。
        continuation = await self._execution.stop_hooks(self._current)
        if continuation is None:
            if self._step.defer_answer:
                assert self._round_settings is not None
                self._assistant_message_id = await self._add_assistant(reply, self._round_settings)
            return LoopExit(await self._finish())
        if self._step.defer_answer:
            self._step.discard_answer()
        # 续跑的 user 消息落库时阶段回到 model：此后中断从已落库的历史重新发起本轮调用。
        async with AsyncSessionLocal.begin() as db:
            await append_turn_message(
                db,
                self._session_id,
                self._turn.id,
                "user",
                UserMessage(text=continuation).to_content(),
                "model",
                None,
                None,
            )
        return None

    async def execute_tools(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[TurnLoopResult] | None:
        assert self._assistant_message_id is not None
        interaction = await self._execution.run_tool_calls(
            self._assistant_message_id,
            list(reply.tool_calls),
            done_ids=[],
            budget=self._budget,
        )
        if interaction is None:
            await commit_tool_batch(self._execution.calls.db)
            return None
        return LoopExit(TurnLoopResult(suspended=True, interaction=interaction))

    async def flush(self) -> None:
        """正常工具批次已提交，挂起由执行包装层提交。"""

    async def on_exhausted(self) -> TurnLoopResult:
        # 达到轮数上限:禁用工具最后调一次 LLM,产出最终答复(优雅降级)。
        self._assistant_message_id = await self._finalize_without_tools()
        self._stop_reason = self._assembler.last_result.stop_reason or "max_iterations"
        return await self._finish()

    async def _read_request_state(self) -> tuple[TurnContext, str | None, str | None]:
        """一并读取消息、计划和业务材料，等待团队回信时不占用数据库连接。"""
        async with AsyncSessionLocal() as db:
            source = await load_turn_context(db, self._turn.id, self._rendered_memories)
            plan = await read_active_plan(db, self._session_id)
            material = await read_context_material(
                db, self._session, self._configuration.context_kind, self._configuration.context_id,
                turn_id=self._turn.id,
            )
        return source, plan, material

    async def _load_request(self, *, final: bool = False) -> ModelRequest:
        """先组装完整输入再决定是否压缩。只有历史可替换，当前轮和收尾调用共用相同预算。"""
        execution = self._execution
        source, plan, material = await self._read_request_state()
        team = execution.team
        received = False
        if team:
            received = await team.before_request(source.current)
            if final:
                # 最后一批工具可能刚交回构建回执，先启动已指定的审查，再等齐回信。
                received = await team.settle() or received
        self._step.defer_answer = team is not None and team.state.phase != "lead_only"
        if received:
            # 等待期间计划和画布都可能变化，不能将新交付与旧状态拼在一起。
            source, plan, material = await self._read_request_state()
        self._assembler.tool_ids.reserve(tool_use_ids(source.current))
        history = Compactor().micro_compact(source.history)
        self._current = source.current
        messages = await load_model_artifacts(
            messages_from_rows(history + source.current),
            workspace_id=execution.run.workspace_id,
            user_id=execution.run.user_id,
        )
        role = replace(self._role, plan_content=plan, context_material=material)
        if final:
            context = role.final_context(messages)
        else:
            tools = self._configuration.tools_for_mode(plan is not None)
            context = role.context(messages, tools.to_specs())
        model = self._configuration.require_model()
        settings = self._configuration.round_settings(self._session)
        budget = await assess_context(context, model, settings)

        async def prepare_summary(request: Context[None]) -> Context[None]:
            artifacts = {}
            for message in messages[:len(history)]:
                if isinstance(message, UserMessage):
                    for artifact in message.artifacts:
                        artifacts[artifact.artifact_id] = artifact
            return replace(request, messages=bind_artifacts(request.messages, artifacts))

        candidate = await execution.compaction.maybe_compact(
            self._session_id,
            history,
            source.through_message_id,
            budget=budget,
            prepare_context=prepare_summary,
        )
        if candidate is None:
            return ModelRequest(context, replace(settings, budget=budget))

        current = context.messages[len(history):]
        compressed = replace(context, messages=(candidate.message, *current))
        revised = await assess_context(
            compressed, model, settings, compare_measured=budget.measured_input_tokens is not None,
        )
        # 重新计数可能超时并回退到估算，不能让可发送的原请求因此变成超限请求。
        if revised.exhausted and not budget.exhausted:
            return ModelRequest(context, replace(settings, budget=budget))
        if (
            budget.measured_input_tokens is not None
            and revised.measured_input_tokens is not None
            and revised.measured_input_tokens >= budget.measured_input_tokens
        ):
            return ModelRequest(context, replace(settings, budget=budget))

        # 即使本轮后续失败，仍可保留有效的历史摘要。基线已变化时仅供本次请求使用。
        assert source.through_message_id is not None
        rows = candidate.rows()
        async with AsyncSessionLocal.begin() as db:
            saved = await save_turn_snapshot(
                db,
                self._session_id,
                source.snapshot_id,
                rows,
                candidate.message.text,
                source.through_message_id,
            )
        logger.info(
            "上下文自动压缩完成",
            extra={
                "session_id": self._session_id,
                "history_tokens_before": candidate.tokens_before,
                "history_tokens_after": candidate.tokens_after,
                "snapshot_saved": saved,
            },
        )
        return ModelRequest(compressed, replace(settings, budget=revised))

    async def _add_assistant(self, reply: StepResult, round_settings: ModelSettings) -> UUID:
        """assistant 消息落库，阶段同一次写推进：带工具调用的进 tools，否则进 finalizing。"""
        if self._step.defer_answer and not reply.tool_calls:
            team = self._execution.team
            assert team is not None
            await team.finish(reply.text)
            replacement = None
            if team.state.phase == "blocked":
                replacement = f"本轮团队验收未通过。{team.state.note}。"
            elif team.state.phase != "completed":
                raise AgentException.message("团队验收尚未结束，已停止发布答复")
            reply = await self._step.publish_answer(replacement=replacement)
        self._answer = reply.text
        provider, effective_model = self._configuration.llm_attribution(round_settings)
        phase = "tools" if reply.tool_calls else "finalizing"
        await self._execution.bus.flush()
        async with AsyncSessionLocal.begin() as db:
            return await append_turn_message(
                db,
                self._session_id,
                self._turn.id,
                "assistant",
                reply.assistant_blocks,
                phase,
                provider,
                effective_model,
                stream_offset=self._execution.bus.folded_offset,
                context_window=self._assembler.last_context_window,
            )

    async def _finalize_without_tools(self) -> UUID:
        """禁用工具再调一次 LLM,产出最终答复并落库。

        沿用同一装配器,使收尾这次调用的块 index 接在前面的块之后,不从 0 重来。
        """
        request = await self._load_request(final=True)
        reply = await self._step.run(request.context, request.settings)
        return await self._add_assistant(reply, request.settings)

    async def _finish(self) -> TurnLoopResult:
        """回合正常结束：记「回合结束」日志并发出 turn_end。"""
        assert self._assistant_message_id is not None
        # 独答标记持有轮次锁，随 complete_turn 提交，须晚于独立事务写入最终消息。
        if self._execution.team and self._execution.team.state.phase == "lead_only":
            await self._execution.team.finish(self._answer)
        usage = self._assembler.last_result.usage
        logger.info(
            "回合结束",
            extra={
                "session_id": self._session_id,
                "turn_id": str(self._turn.id),
                "stop_reason": self._stop_reason,
                "rounds": self._rounds,
                "in_tokens": usage.input_tokens if usage else None,
                "out_tokens": usage.output_tokens if usage else None,
                "duration_ms": round((time.perf_counter() - self._started) * 1000, 2),
            },
        )
        await self._execution.bus.emit(
            StreamEvent.turn_end(
                MAIN,
                self._session_id,
                self._stop_reason,
                self._assembler.last_result.usage,
            )
        )
        return TurnLoopResult(
            suspended=False,
            completed_message_id=self._assistant_message_id,
        )


async def run_lead_turn(
    execution: LeadLoopExecution,
    session: SessionView,
    turn: TurnView,
    budget: ToolCallBudget | None = None,
) -> TurnLoopResult:
    """运行主 Agent 一个回合的 ReAct 循环,事件以协议形式 emit 到执行的事件流。

    返回结果包含是否挂起；成功结束时还包含最终助手消息 ID。
    """
    configuration = execution.configuration
    session_id = session.id
    # 装配器跨本回合多次 LLM 调用共用:块 index 需在 turn 内全局递增连号,
    # 这是它唯一的跨调用状态(详见装配器 docstring)。
    assembler = TurnEventAssembler(
        MAIN,
        session_id,
        turn_id=turn.id,
        source_of=configuration.policies.source_of,
    )

    workspace_id = execution.run.workspace_id

    # skill catalog 每次 run 取一次缓存复用(仅主代理注入,§15.2):进 for 循环前取一次,
    # 循环内各轮共用,避免每轮 loop 都打 DB。
    async with AsyncSessionLocal() as db:
        skills_catalog = await read_skill_catalog(
            db, workspace_id, configuration.skill_ids, configuration.builtin_skill_names
        )
    # 召回内部在事务外调用选择器模型，并单独写入冻结结果。
    memory_recall = await execution.memory.recall(
        TurnRef(
            workspace_id=turn.workspace_id,
            user_id=turn.user_id,
            session_id=turn.session_id,
            turn_id=turn.id,
        ),
    )
    # 会话加载时将选中正文拼到本轮起始消息的请求副本，角色只据此统计用量。
    rendered_memories = memory_recall.message_prefix if memory_recall else None

    # 技能目录与召回正文按回合复用，计划、业务材料和可用工具按请求组装。
    role = lead_role(session, configuration, skills_catalog=skills_catalog, memory=memory_recall)
    model = configuration.require_model()
    kind = get_context_kind(configuration.context_kind) if configuration.context_kind else None
    step = AgentStep(
        model,
        assembler,
        execution.bus.emit,
        report_context_usage=True,
        retry_bus=execution.bus,
        turn_id=turn.id,
        guard_tool_markup=bool(kind and kind.guard_tool_markup),
    )
    # 一次 Turn 内跨所有 LLM 回合共享工具预算；恢复人工交互时由调用方传入
    # continuation 中持久化的同一实例，避免重建运行时后额度被重置。
    if budget is None:
        budget = default_tool_budget()

    policy = LeadLoopPolicy(
        execution,
        session=session,
        turn=turn,
        rendered_memories=rendered_memories,
        role=role,
        budget=budget,
        assembler=assembler,
        step=step,
    )
    return await run_react_loop(policy, step, max_rounds=settings.max_tool_iterations)
