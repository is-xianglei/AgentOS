"""队友的一次激活，由一个后台执行会话贯穿工作周期和工具调用。"""

import logging
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.event_bus import RunBus, StreamBus
from core.events import MAIN, ErrorInfo, StreamEvent, teammate_actor
from harness.app.loop import (
    LoopExit,
    LoopPolicy,
    LoopRound,
    ModelRequest,
    StepResult,
    run_react_loop,
)
from harness.app.ports import ToolCallReviewer
from harness.app.sandbox_port import SandboxAccess
from harness.domain.budget import ToolCallBudget
from harness.domain.context import messages_from_rows
from harness.domain.messages import (
    AssistantMessage,
    ToolCall,
    ToolResult,
    dangling_tool_calls,
    tool_use_ids,
)
from harness.domain.roles.teammate import Teammate, is_identity_block
from harness.domain.sandbox import SANDBOX_TMP_ROOT
from harness.domain.tool import ToolCaller, ToolContext, ToolOutput, WakeSink
from runtime.artifact_context import load_model_artifacts
from runtime.calls import RunCalls, resolve_dangling
from runtime.operations.activation import (
    abandon_activation,
    append_activation_step,
    begin_activation_round,
    end_activation_cycle,
    fail_activation,
    load_activation,
    read_member_status,
)
from runtime.operations.calls import MemberResults
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.subagent import (
    ActivationEnd,
    ReviewedCalls,
    SubAgentLoopRun,
    TeammatePlan,
    execute_reviewed_tool_calls,
)
from team.service import CycleOutcome, MemberView
from tools.actions import ToolGateway
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)

# teammate 每个工作周期的 ReAct 轮次上限。比一次性子代理默认值略放宽,因为 teammate 还要
# 处理收件箱与认领任务;但仍设硬上限以防失控空转。
TEAMMATE_MAX_ROUNDS = 12
# 一次激活最多连续跑几个工作周期，到达后交给后继激活，限制单次后台执行的时长。
TEAMMATE_MAX_CYCLES_PER_ACTIVATION = 5

_CYCLE_ENDS = {
    CycleOutcome.IDLE: ActivationEnd.IDLE,
    CycleOutcome.SHUTDOWN: ActivationEnd.SHUTDOWN,
    CycleOutcome.HANDOVER: ActivationEnd.HANDOVER,
}


@dataclass(frozen=True)
class ActivationRef:
    """一次激活执行的身份：会话、成员与激活。"""

    session_id: UUID
    member_id: UUID
    activation_id: UUID

    def caller(self, member_name: str) -> ToolCaller:
        """账本里的发起方：本次激活里的这个成员。"""
        return ToolCaller.teammate(self.activation_id, member_name)


class _Abandoned(Exception):
    """续跑时遇到结果未知、不可重放的工具调用，激活已转需要人工处理。"""


@dataclass
class _Activation:
    """一次激活执行的现场：身份、角色、工具网关、循环参数与内存里的历史（与已落库的一致）。"""

    ref: ActivationRef
    member: MemberView
    plan: TeammatePlan
    teammate: Teammate
    calls: RunCalls
    run: SubAgentLoopRun
    assembler: TurnEventAssembler
    step: AgentStep
    messages: list[dict[str, Any]]

    def reviewed(self, reviewer: ToolCallReviewer, bus: StreamBus) -> ReviewedCalls:
        run = self.run
        return ReviewedCalls(
            reviewer=reviewer,
            emit=bus.emit,
            origin=run.origin,
            policies=run.policies,
            gateway=run.tool_gateway,
            spec=run.spec,
            session_id=run.session_id,
            actor=run.actor,
            parent_turn_id=run.parent_turn_id,
            user_id=run.user_id,
            workspace_id=run.workspace_id,
            allowed_skill_names=run.allowed_skill_names,
        )


class TeammateLoopPolicy(LoopPolicy[str]):
    """队友一个工作周期的循环策略，内存里的历史与数据库记录保持一致。

    每轮开始是轮次边界（认领收件与任务入史，阶段推进到 model）；assistant 消息落库时阶段推进到 tools 或
    finalizing；工具调用的记录与结果行同一次写。同意关停后不再调模型，直接结束本周期。
    队友历史全落库，截断后下个周期接着推进，所以轮次耗尽同样不抛异常。
    """

    def __init__(self, runner: TeammateRunner, work: _Activation) -> None:
        self._runner = runner
        self._work = work

    async def before_round(self, loop_round: LoopRound) -> None:
        work = self._work
        start = await begin_activation_round(
            self._runner.db,
            work.ref.member_id,
            work.ref.activation_id,
            work.teammate.identity_block(),
        )
        work.messages.extend({"role": role, "content": content} for role, content in start.rows)

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        work = self._work
        messages = await load_model_artifacts(
            self._runner.db,
            messages_from_rows(work.messages),
            workspace_id=work.run.workspace_id,
            user_id=work.run.user_id,
        )
        context = work.teammate.context(
            messages,
            work.run.tool_registry.to_specs(),
        )
        return ModelRequest(context=context, settings=work.run.model_settings)

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        work = self._work
        result = reply.llm_result
        content = AssistantMessage.from_turn(
            result.text, result.tool_calls, result.thinking
        ).to_content()
        phase = "finalizing"
        if result.tool_calls:
            phase = "tools"
        await self._runner._bus.flush()
        await append_activation_step(
            self._runner.db,
            work.ref.member_id,
            work.ref.activation_id,
            (("assistant", content),),
            phase,
            getattr(work.plan.llm, "provider", None),
            work.run.model_settings.model_id or None,
            stream_offset=self._runner._bus.folded_offset,
        )
        work.messages.append({"role": "assistant", "content": content})

    async def execute_tools(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str] | None:
        work = self._work
        await self._runner.execute(work, reply.tool_calls)
        # 关停回应已在它自己的事务里提交，这里读到的是已提交的成员状态。
        status = await read_member_status(
            self._runner.db, work.ref.session_id, work.member.name
        )
        if status == "shutdown":
            return LoopExit(reply.text or "已同意关停，结束工作。")
        return None

    async def on_no_tool_calls(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str]:
        return LoopExit(reply.text)

    async def flush(self) -> None:
        """循环策略接口要求的收尾钩子；当前激活的数据库写入在执行结束时统一提交。"""

    async def on_exhausted(self) -> str:
        session_id = self._work.ref.session_id
        logger.warning(
            "teammate 轮次耗尽,本周期结束,会话 ID=%s 成员=%s",
            session_id,
            self._work.member.name,
            extra={"session_id": session_id},
        )
        return (
            f"[注意] 已达 {TEAMMATE_MAX_ROUNDS} 轮工具调用上限,本周期到此结束,收到新消息后会继续。"
        )


class TeammateRunner:
    """运行队友的一次激活，复用本次后台执行的数据库会话和激活事件流。"""

    def __init__(
        self,
        *,
        bus: RunBus,
        db: AsyncSession,
        reviewer: ToolCallReviewer,
        sandboxes: SandboxAccess,
        wake: WakeSink,
    ) -> None:
        self._bus = bus
        self.db = db
        self._reviewer = reviewer
        # 会话沙箱入口：队友与 lead 共用会话的沙箱，命令以自己的档位运行。
        self._sandboxes = sandboxes
        # 唤醒提示口：写入提交后经它唤醒对方运行。
        self._wake = wake

    async def run(self, ref: ActivationRef, plan: TeammatePlan) -> ActivationEnd:
        """连续若干个工作周期，直到转空闲、关停或交给后继激活。

        出错时成员转空闲并通知 lead，不自动重试；进程关闭时执行包装层取消当前任务。
        """
        state = await load_activation(self.db, ref.activation_id, ref.member_id)
        logger.info(
            "队友激活开始",
            extra={
                "session_id": ref.session_id,
                "activation_id": str(ref.activation_id),
                "member_name": state.member.name,
            },
        )
        work = self._prepare(ref, plan, state.member, state.history)
        resume = state.phase
        try:
            for index in range(TEAMMATE_MAX_CYCLES_PER_ACTIVATION):
                last_cycle = index == TEAMMATE_MAX_CYCLES_PER_ACTIVATION - 1
                outcome = await self._cycle(work, last_cycle=last_cycle, resume=resume)
                resume = None
                if outcome is not CycleOutcome.CONTINUE:
                    return _CYCLE_ENDS[outcome]
        except _Abandoned:
            return ActivationEnd.NEEDS_ATTENTION
        except Exception as exc:
            # 先落日志：客户端断连时事件送不出去，服务端日志是唯一现场。
            logger.exception(
                "队友激活失败",
                extra={
                    "session_id": ref.session_id,
                    "activation_id": str(ref.activation_id),
                    "member_name": work.member.name,
                },
            )
            await self._fail(ref, exc)
            await self._bus.emit(
                StreamEvent.error_event(
                    MAIN,
                    ref.session_id,
                    ErrorInfo(code="TEAMMATE_RUN_FAILED", message=str(exc), fatal=True),
                )
            )
            return ActivationEnd.FAILED
        # 最后一个周期的收尾不会是 CONTINUE（有未读时交给后继激活）。
        raise AgentException.message("队友激活的周期收尾没有结束激活")

    async def fail_before_start(self, ref: ActivationRef, exc: Exception) -> None:
        """准备阶段（运行边界、模型、记忆）解析不出：按激活失败收尾，否则成员一直 working。"""
        await self._fail(ref, exc)

    async def _fail(self, ref: ActivationRef, exc: Exception) -> None:
        try:
            wakes = await fail_activation(self.db, ref.member_id, ref.activation_id, str(exc))
            self._wake(wakes)
        except Exception:
            logger.exception(
                "记录队友激活失败状态失败",
                extra={"session_id": ref.session_id, "activation_id": str(ref.activation_id)},
            )

    def _prepare(
        self,
        ref: ActivationRef,
        plan: TeammatePlan,
        member: MemberView,
        history: tuple[tuple[str, Any], ...],
    ) -> _Activation:
        launch = plan.launch
        spec = launch.spec
        # teammate 人格头:在 spec.system_prompt 之上拼接 name/role/team 身份,不改 spec。
        teammate = Teammate(
            spec=spec,
            session_id=ref.session_id,
            name=member.name,
            role=member.role,
            memory_prefix=plan.memory_prefix,
        )
        # 激活流只有这个队友一个产出者,事件都在主线上;身份由团队流的 team_activation 给出。
        actor = teammate_actor(member.name)
        calls = RunCalls(
            db=self.db,
            session_id=ref.session_id,
            caller=ref.caller(member.name),
            target=MemberResults(ref.member_id, ref.activation_id),
            bus=self._bus,
            agent_id=spec.agent_id,
            policies=plan.policies,
            sandboxes=self._sandboxes,
            wake=self._wake,
        )
        gateway = ToolGateway.from_registry(
            calls,
            plan.tool_registry,
            "teammate",
            principal_name=member.name,
            policies=plan.policies,
            agent_id=spec.agent_id,
            allowed_skill_names=launch.allowed_skill_names,
            shell_access=spec.shell_access,
            shell_tmp_root=spec.shell_tmp_root(SANDBOX_TMP_ROOT),
            scoped=launch.scoped,
        )
        assembler = TurnEventAssembler(
            MAIN, ref.session_id, turn_id=ref.activation_id, source_of=plan.policies.source_of
        )
        # 已落库历史里用过的工具调用 ID 不再分给模型的新调用（续跑、跨激活时历史里已有）。
        assembler.tool_ids.reserve(tool_use_ids(history_rows(history)))
        run = SubAgentLoopRun(
            session_id=ref.session_id,
            actor=actor,
            origin=MAIN,
            spec=spec,
            tool_registry=plan.tool_registry,
            tool_gateway=gateway,
            policies=plan.policies,
            model_settings=plan.model_settings,
            budget=ToolCallBudget(
                total_limit=max(1, TEAMMATE_MAX_ROUNDS * 4),
                per_tool_limit=max(1, TEAMMATE_MAX_ROUNDS * 2),
            ),
            parent_turn_id=launch.parent_turn_id,
            user_id=launch.user_id,
            workspace_id=launch.workspace_id,
            allowed_skill_names=launch.allowed_skill_names,
        )
        messages = history_rows(history)
        if messages and not is_identity_block(messages[0].get("content")):
            # 读时修复：身份块缺失的旧历史在请求里补上，不改已落库的历史。
            messages.insert(0, {"role": "user", "content": teammate.identity_block()})
        return _Activation(
            ref=ref,
            member=member,
            plan=plan,
            teammate=teammate,
            calls=calls,
            run=run,
            assembler=assembler,
            step=AgentStep(plan.llm, assembler, self._bus.emit),
            messages=messages,
        )

    async def _cycle(
        self,
        work: _Activation,
        *,
        last_cycle: bool,
        resume: str | None,
    ) -> CycleOutcome:
        """一个工作周期：跑 ReAct（每一步各自落库），再一次写收尾并决定去向。"""
        ref = work.ref
        await self._bus.emit(StreamEvent.turn_start(MAIN, ref.session_id))
        report: str | None = None
        if resume == "finalizing":
            # 最终答复已落库：直接以它收尾，不调模型、不重放（末尾的 assistant 会被当成续写前缀）。
            report = _final_text(work.messages)
        if report is None and resume == "tools":
            await self._resume_tools(work)
            # 中断前最后执行的可能是同意关停的回应：已关停就不再调模型，直接收尾。
            status = await read_member_status(
                self.db, ref.session_id, work.member.name
            )
            if status == "shutdown":
                report = "已同意关停，结束工作。"
        # 已从历史恢复答复或在工具阶段关停时，本周期没有新的模型用量。
        stop_reason = None
        usage = None
        if report is None:
            policy = TeammateLoopPolicy(self, work)
            report = await run_react_loop(policy, work.step, max_rounds=TEAMMATE_MAX_ROUNDS)
            result = work.assembler.last_result
            stop_reason = result.stop_reason
            usage = result.usage
        end = await end_activation_cycle(
            self.db,
            ref.member_id,
            ref.activation_id,
            report,
            last_cycle,
        )
        self._wake(end.wake)
        await self._bus.emit(StreamEvent.turn_end(MAIN, ref.session_id, stop_reason, usage))
        logger.info(
            "队友工作周期结束",
            extra={
                "session_id": ref.session_id,
                "activation_id": str(ref.activation_id),
                "member_name": work.member.name,
                "outcome": end.outcome.value,
            },
        )
        return end.outcome

    async def execute(
        self,
        work: _Activation,
        tool_calls: list[ToolCall],
        existing: dict[str, LedgerEntry] | None = None,
    ) -> None:
        """审核并逐个执行工具调用，记录与结果行经 RunCalls 落库后再追加到内存历史。

        existing 是续跑时沿用的账本记录（按 tool_use id）：再执行一次而不是新记意图。
        """
        await execute_reviewed_tool_calls(
            work.reviewed(self._reviewer, self._bus),
            tool_calls,
            work.messages,
            budget=work.run.budget,
            results=work.calls,
            existing=existing,
        )

    async def _resume_tools(self, work: _Activation) -> None:
        """工具阶段续跑（§6.3）：最后一条 assistant 里第一个没有结果的调用按账本处理（runtime/calls.py 的
        resolve_dangling），它之后的都确定没有执行（逐个顺序执行），照常执行。"""
        _, dangling = dangling_tool_calls(work.messages)
        if not dangling:
            return
        first = dangling[0]
        registry = work.run.tool_registry
        tool = registry.get(first.tool_name) if first.tool_name in registry.names else None
        resolution = await resolve_dangling(
            work.calls, tool, first, lambda: self._reconcile_context(work)
        )
        if resolution.kind == "abandon":
            await self._abandon(work, first)
        existing: dict[str, LedgerEntry] = {}
        if resolution.output is not None:
            self._settled(work, first, resolution.output)
            dangling = dangling[1:]
        elif resolution.existing is not None:
            existing[first.id] = resolution.existing
        logger.info(
            "队友激活续跑：接着执行没有结果的工具调用",
            extra={
                "session_id": work.ref.session_id,
                "activation_id": str(work.ref.activation_id),
                "count": len(dangling),
            },
        )
        await self.execute(work, dangling, existing)

    def _settled(self, work: _Activation, tool_call: ToolCall, output: ToolOutput) -> None:
        """续跑时按账本补上了结果行的调用（tool_result 已随补结果的写发出）：追加到内存历史，与落库的一致。"""
        work.messages.append(
            {
                "role": "tool",
                "content": ToolResult(
                    tool_call_id=tool_call.id,
                    tool_name=tool_call.tool_name,
                    arguments=tool_call.arguments,
                    content=output.text,
                    is_error=output.is_error,
                ).to_content(),
            }
        )

    async def _abandon(self, work: _Activation, tool_call: ToolCall) -> None:
        ref = work.ref
        logger.warning(
            "队友激活续跑遇到结果未知且不可重放的工具调用，转需要人工处理，工具=%s",
            tool_call.tool_name,
            extra={"session_id": ref.session_id, "activation_id": str(ref.activation_id)},
        )
        wakes = await abandon_activation(
            self.db,
            ref.member_id,
            ref.activation_id,
            tool_call.id,
            tool_call.tool_name,
        )
        self._wake(wakes)
        await self._bus.emit(
            StreamEvent.error_event(
                MAIN,
                ref.session_id,
                ErrorInfo(
                    code="TEAMMATE_NEEDS_ATTENTION",
                    message=f"工具 {tool_call.tool_name} 执行中断，结果未知，未自动重试",
                    fatal=True,
                ),
            )
        )
        raise _Abandoned

    def _reconcile_context(self, work: _Activation) -> ToolContext:
        launch = work.plan.launch
        return ToolContext(
            session_id=work.ref.session_id,
            user_id=launch.user_id,
            workspace_id=launch.workspace_id,
            principal_name=work.member.name,
            profile="teammate",
            allowed_skill_names=launch.allowed_skill_names,
            shell_access=launch.spec.shell_access,
            shell_tmp_root=launch.spec.shell_tmp_root(SANDBOX_TMP_ROOT),
        )


def history_rows(history: tuple[tuple[str, Any], ...]) -> list[dict[str, Any]]:
    return [{"role": role, "content": content} for role, content in history]


def _final_text(messages: list[dict[str, Any]]) -> str | None:
    """历史以不带工具调用的 assistant 消息结尾时返回它的文本，否则 None。"""
    if not messages or messages[-1].get("role") != "assistant":
        return None
    message = AssistantMessage.from_content(messages[-1]["content"])
    if message.tool_calls:
        return None
    return message.text
