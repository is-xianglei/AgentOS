"""主 Agent 的回合循环：组装本回合的角色与工具，按 LeadLoopPolicy 跑共用的 ReAct 骨架。

执行体（runtime/lead.py 的 LeadExecution）使用本次后台执行的数据库会话。轮次边界认领用户发言与队友收件并把阶段推进到 model、assistant 消息落库时
阶段推进到 tools 或 finalizing、Stop hook 要求续跑的 user 消息、工具调用的账本与结果行；上下文经读取操作加载，
压缩在事务外调模型、按读到的快照条件写回。模型调用、Hook 与 I/O 型工具都在事务之外。
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING, Any

from core.config import settings
from core.events import MAIN, RuntimeEvent, StreamEvent
from harness.app.loop import (
    LoopExit,
    LoopPolicy,
    LoopRound,
    ModelRequest,
    StepResult,
    run_react_loop,
)
from harness.app.ports import ModelSettings
from harness.app.tool_set import ToolSet
from harness.domain.budget import ToolCallBudget
from harness.domain.context import Context, messages_from_rows
from harness.domain.memory import TurnRef
from harness.domain.messages import UserMessage, tool_use_ids
from harness.domain.roles.assistant import Assistant
from runtime.artifact_context import load_model_artifacts
from runtime.operations.turn import (
    SuspendedInteraction,
    append_turn_message,
    begin_turn_round,
    load_turn_context,
    read_skill_catalog,
    save_turn_snapshot,
)
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.tool_execution import default_tool_budget
from session.service import SessionView, TurnView

if TYPE_CHECKING:
    from runtime.lead import LeadExecution

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TurnLoopResult:
    """一次 Turn 主循环的结果：挂起时带要发布的交互（挂起操作已提交），完成时带最终助手消息 ID。"""

    suspended: bool
    completed_message_id: int | None = None
    interaction: SuspendedInteraction | None = None


class LeadLoopPolicy(LoopPolicy[TurnLoopResult]):
    """主 Agent 的循环策略：上下文每轮从当前会话加载并按需压缩。

    没有工具调用时先跑 Stop hook（可要求续跑一轮）；工具阶段经执行体的工具执行者执行，可能挂起等待
    人工交互；用完轮次后不带工具再调一次收尾。回合级的工具预算、角色与
    「LLM调用开始/完成」「回合结束」观测日志都在这里。
    """

    def __init__(
        self,
        execution: LeadExecution,
        *,
        session: SessionView,
        turn: TurnView,
        rendered_memories: str | None,
        role: Assistant,
        tools: ToolSet,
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
        self._tools = tools
        self._budget = budget
        self._assembler = assembler
        self._step = step
        # 观测用计时与轮次计数，仅供日志使用，不参与业务控制流。
        self._started = time.perf_counter()
        self._rounds = 0
        self._round_started = 0.0
        self._round_settings: ModelSettings | None = None
        self._context: list[dict[str, Any]] = []
        self._assistant_message_id: int | None = None
        self._stop_reason: str | None = None

    async def before_round(self, loop_round: LoopRound) -> None:
        # 轮次边界：认领运行中追加的用户发言与 lead 收件（合计至多 20 条、2 万字）合并成一条用户消息入史，
        # 阶段推进到 model；认领事件在当前数据库会话写入后发出。
        execution = self._execution
        db = execution.calls.db
        stream_offset = await execution.bus.reserve()
        started = await begin_turn_round(
            db,
            self._session_id,
            self._turn.id,
            stream_offset=stream_offset,
        )
        if not started.events:
            await execution.bus.release(stream_offset)
        for event in started.events:
            await execution.bus.emit(event)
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
        execution = self._execution
        self._context = await self._load_messages()
        self._round_settings = self._configuration.round_settings(self._session)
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
                "msg_count": len(self._context),
            },
        )
        messages = await load_model_artifacts(
            execution.calls.db,
            messages_from_rows(self._context),
            workspace_id=execution.run.workspace_id,
            user_id=execution.run.user_id,
        )
        context = self._role.context(messages, self._tools.to_specs())
        return ModelRequest(context=context, settings=self._round_settings)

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
        # 落库中立块:库中不存任何 provider wire 形状,出站翻译由各 Client 现编。
        assert self._round_settings is not None
        self._assistant_message_id = await self._add_assistant(reply, self._round_settings)

    async def on_no_tool_calls(
        self,
        loop_round: LoopRound,
        reply: StepResult,
    ) -> LoopExit[TurnLoopResult] | None:
        # Stop:回合即将结束时触发。hook 可返回 continuation 强制续跑
        # (作为一条 user 消息注入),否则正常结束本回合。
        continuation = await self._execution.stop_hooks(self._context)
        if continuation is None:
            return LoopExit(await self._finish())
        # 续跑的 user 消息落库时阶段回到 model：此后中断从已落库的历史重新发起本轮调用。
        db = self._execution.calls.db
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
            return None
        return LoopExit(TurnLoopResult(suspended=True, interaction=interaction))

    async def flush(self) -> None:
        """每一步已各自提交，没有待刷新的写入。"""

    async def on_exhausted(self) -> TurnLoopResult:
        # 达到轮数上限:禁用工具最后调一次 LLM,产出最终答复(优雅降级)。
        self._assistant_message_id = await self._finalize_without_tools()
        self._stop_reason = self._assembler.last_result.stop_reason or "max_iterations"
        return await self._finish()

    async def _load_messages(self) -> list[dict[str, Any]]:
        """加载本轮上下文：可压缩的历史在前（按需先压缩），本轮消息在后。"""
        execution = self._execution
        context = await load_turn_context(
            execution.calls.db, self._turn.id, self._rendered_memories
        )
        # 本回合已落库的工具调用（恢复人工交互、续跑时含此前的）占用的 ID 不再分给模型的新调用。
        self._assembler.tool_ids.reserve(tool_use_ids(context.current))
        history = await execution.compaction.maybe_compact(
            self._session_id,
            context.history,
            through_message_id=context.through_message_id,
            save=self._snapshot_saver(context.snapshot_id),
            prepare_context=self._prepare_compaction_context,
        )
        return history + context.current

    async def _prepare_compaction_context(self, context: Context[None]) -> Context[None]:
        """L2 摘要实际读取图片，附件字节只在压缩模型调用期间存在于内存。"""
        execution = self._execution
        messages = await load_model_artifacts(
            execution.calls.db,
            context.messages,
            workspace_id=execution.run.workspace_id,
            user_id=execution.run.user_id,
        )
        return Context(
            instruction=context.instruction,
            messages=messages,
            tools=context.tools,
            output_type=context.output_type,
        )

    def _snapshot_saver(self, base_snapshot_id: int | None) -> Any:
        """压缩快照的条件写回：以读上下文时的最新快照为基线。"""
        execution = self._execution

        async def save(
            messages: list[dict[str, Any]], summary: str, through_message_id: int
        ) -> bool:
            db = execution.calls.db
            return await save_turn_snapshot(
                db,
                self._session_id,
                base_snapshot_id,
                messages,
                summary,
                through_message_id,
            )

        return save

    async def _add_assistant(self, reply: StepResult, round_settings: ModelSettings) -> int:
        """assistant 消息落库，阶段同一次写推进：带工具调用的进 tools，否则进 finalizing。"""
        provider, effective_model = self._configuration.llm_attribution(round_settings)
        phase = "tools" if reply.tool_calls else "finalizing"
        db = self._execution.calls.db
        await self._execution.bus.flush()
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
        )

    async def _finalize_without_tools(self) -> int:
        """禁用工具再调一次 LLM,产出最终答复并落库。

        沿用同一装配器,使收尾这次调用的块 index 接在前面的块之后,不从 0 重来。
        """
        round_settings = self._configuration.round_settings(self._session)
        context = await self._load_messages()
        messages = await load_model_artifacts(
            self._execution.calls.db,
            messages_from_rows(context),
            workspace_id=self._execution.run.workspace_id,
            user_id=self._execution.run.user_id,
        )
        reply = await self._step.run(
            self._role.final_context(messages),
            round_settings,
        )
        return await self._add_assistant(reply, round_settings)

    async def _finish(self) -> TurnLoopResult:
        """回合正常结束：记「回合结束」日志并发出 turn_end。"""
        assert self._assistant_message_id is not None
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
    execution: LeadExecution,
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

    # 回合开始:主线 turn_start,主线的 segment 加 1,本次执行的块 index 从 0 编。
    await execution.bus.emit(StreamEvent.turn_start(MAIN, session_id))
    # 本回合有作用域工具来源不可用(如 MCP server 连不上)时紧随其后通知前端;没有故障不发,
    # 现有事件序列不变。故障文本可直接展示,不带地址与凭证,授权地址由前端凭 server_id 自己请求。
    faults = configuration.scoped.faults
    if faults:
        await execution.bus.emit(
            RuntimeEvent.tool_sources(session_id, [fault.to_dict() for fault in faults])
        )

    workspace_id = execution.run.workspace_id

    # skill catalog 每次 run 取一次缓存复用(仅主代理注入,§15.2):进 for 循环前取一次,
    # 循环内各轮共用,避免每轮 loop 都打 DB。
    db = execution.calls.db
    skills_catalog = await read_skill_catalog(db, workspace_id, configuration.skill_ids)
    # 已冻结时复用同一回合的召回结果，否则选择后写入本次执行会话。
    memory_recall = await execution.memory.recall(
        db,
        TurnRef(
            workspace_id=turn.workspace_id,
            user_id=turn.user_id,
            session_id=turn.session_id,
            turn_id=turn.id,
        ),
    )
    rendered_memories = None
    if memory_recall is not None:
        # 正文由会话加载拼到本轮起始的用户消息前面，目录由角色放进系统提示末段。
        rendered_memories = memory_recall.message_prefix

    # 会话绑定了 Agent 时用 Agent 的提示词，否则用会话自带的系统提示。
    if configuration.agent_id is not None:
        session_prompt = configuration.agent_prompt
    else:
        session_prompt = session.system_prompt
    # 上下文片段追加在会话提示之后：切换上下文是换世界观，不换 Agent。
    if configuration.context_prompt:
        session_prompt = (
            f"{session_prompt}\n\n{configuration.context_prompt}"
            if session_prompt
            else configuration.context_prompt
        )
    active_plan = await execution.executor.active_plan()
    active_tools = configuration.tools_for_mode(active_plan is not None)
    # 系统指令按回合冻结：块形式携带缓存断点，tools + 稳定段跨回合复用，
    # 完整指令供本回合内多轮工具迭代复用。工作目录与日期在这里读取，角色不读进程状态。
    role = Assistant(
        cwd=str(Path.cwd()),
        today=date.today(),
        skills_catalog=skills_catalog,
        # 可委派 Agent 目录与 Team 名单已在回合配置的 lead 分支加载。
        delegate_catalog=configuration.delegate_catalog,
        team_roster=configuration.team_roster,
        session_prompt=session_prompt,
        memory=memory_recall,
        plan_content=active_plan,
    )
    model = configuration.require_model()
    step = AgentStep(
        model.client,
        assembler,
        execution.bus.emit,
        report_context_usage=True,
        context_length=model.context_length,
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
        tools=active_tools,
        budget=budget,
        assembler=assembler,
        step=step,
    )
    return await run_react_loop(policy, step, max_rounds=settings.max_tool_iterations)
