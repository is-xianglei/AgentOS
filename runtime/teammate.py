"""队友的一次激活：若干工作周期，每个时点经工作单元网关落库（docs/short-transaction-design.md §10.2）。

执行体不持有数据库会话：轮次边界（收件认领入史、认领任务、阶段推进到 model）、assistant 消息、每个工具调用
（调用记录、事务型工具的写入与结果行同一次提交）、周期收尾、激活终态，各是一个带激活围栏的工作单元；
模型调用与 I/O 型工具都在事务之外。周期收尾在锁内判断继续、转空闲、关停或交给后继激活。
被调度器续跑的激活从已落库的历史接着跑（§6.3）：模型阶段重新发起本轮调用；工具阶段从第一个没有结果的调用
接着执行，它若是 I/O 型工具按重放策略处理；收尾阶段以已落库的最终答复收尾，不再调模型。
"""

import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

from pydantic import BaseModel

from core.errors import AgentException, LeaseLostError
from core.event_bus import RunBus, StreamBus
from core.events import ErrorInfo, StreamEvent, TeamRef, teammate_actor
from harness.app.loop import (
    LoopExit,
    LoopPolicy,
    LoopRound,
    ModelRequest,
    StepResult,
    run_react_loop,
)
from harness.app.ports import ToolCallReviewer
from harness.app.tool_set import ToolSet
from harness.app.uow_port import RunFence, UnitOfWork
from harness.domain.budget import ToolCallBudget
from harness.domain.context import messages_from_rows
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult, tool_use_ids
from harness.domain.roles.teammate import Teammate, is_identity_block
from harness.domain.tool import (
    ReconcileVerdict,
    Reconcilable,
    ReplayPolicy,
    ScriptReader,
    ToolContext,
    ToolOutput,
    TransactionalTool,
)
from runtime.scripts.activation import (
    TeammateCall,
    abandon_activation,
    append_activation_step,
    apply_teammate_tool,
    begin_activation_round,
    end_activation_cycle,
    fail_activation,
    fail_teammate_call,
    finish_teammate_call,
    load_activation,
    read_member_status,
    record_teammate_result,
    reject_teammate_call,
    settle_teammate_call,
    start_teammate_call,
)
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.subagent import (
    ActivationEnd,
    ReviewedCalls,
    SubAgentLoopRun,
    TeammatePlan,
    emit_tool_result,
    execute_reviewed_tool_calls,
)
from team.service import CycleOutcome, MemberView
from tools.actions import CallSite, ToolGateway

logger = logging.getLogger(__name__)

# teammate 每个工作周期的 ReAct 轮次上限。比一次性子代理默认值略放宽,因为 teammate 还要
# 处理收件箱与认领任务;但仍设硬上限以防失控空转。
TEAMMATE_MAX_ROUNDS = 12
# 一次激活最多连续跑几个工作周期;到达后交给后继激活,避免单个执行的事件流与租约无限延长。
TEAMMATE_MAX_CYCLES_PER_ACTIVATION = 5

_CYCLE_ENDS = {
    CycleOutcome.IDLE: ActivationEnd.IDLE,
    CycleOutcome.SHUTDOWN: ActivationEnd.SHUTDOWN,
    CycleOutcome.HANDOVER: ActivationEnd.HANDOVER,
}


@dataclass(frozen=True)
class ActivationRef:
    """一次激活执行的身份：会话、成员、激活与本次执行的租约持有者。"""

    session_id: int
    member_id: int
    activation_id: UUID
    owner: str

    @property
    def fence(self) -> RunFence:
        """执行中的检查点：只改激活行的普通列，与外键检查的 KEY SHARE 兼容。"""
        return RunFence("activation", self.activation_id, self.owner)

    @property
    def terminal(self) -> RunFence:
        """周期收尾与激活终态：可能结束激活，与投递在成员行锁上握手（§8.3）。"""
        return RunFence("activation", self.activation_id, self.owner, lock="terminal")


class _Abandoned(Exception):
    """续跑时遇到结果未知、不可重放的工具调用，激活已转需要人工处理。"""


class TeammateCalls:
    """队友工具调用的落库方式：工具网关的 CallBinding 与结果收尾（ToolResultSink）。

    执行前绑定当前调用（审核后的入参），网关里的每个落库动作是一个带激活围栏的工作单元，调用记录与
    结果行同一次提交，事务型工具的业务写入也在其中；没经网关的调用（被拒、预算耗尽）在收尾时只写结果行。
    """

    def __init__(
        self,
        uow: UnitOfWork,
        ref: ActivationRef,
        *,
        agent_id: int | None,
        policies: ToolSet,
    ) -> None:
        self._uow = uow
        self._ref = ref
        self._agent_id = agent_id
        self._policies = policies
        self._current: ToolCall | None = None
        # 已在网关里写过结果行的调用 ID。
        self._written: str | None = None

    @property
    def db(self) -> None:
        """队友不持有长事务会话。"""
        return None

    @property
    def read(self) -> ScriptReader:
        return self._uow.read

    def bind(self, tool_call: ToolCall) -> None:
        self._current = tool_call
        self._written = None

    def call_for(self, tool_call: ToolCall) -> TeammateCall:
        ref = self._ref
        return TeammateCall(
            session_id=ref.session_id,
            member_id=ref.member_id,
            activation_id=ref.activation_id,
            tool_use_id=tool_call.id,
            tool_name=tool_call.tool_name,
            arguments=tool_call.arguments,
            source=self._policies.source_of(tool_call.tool_name),
            agent_id=self._agent_id,
        )

    def ledger(self, site: CallSite) -> _TeammateLedger:
        if self._current is None or self._current.tool_name != site.tool_name:
            raise AgentException.message(
                "队友的工具调用没有绑定到当前调用", {"tool_name": site.tool_name}
            )
        return _TeammateLedger(self._uow, self._ref.fence, self.call_for(self._current), self)

    def mark_written(self, tool_use_id: str) -> None:
        self._written = tool_use_id

    async def settle(self, tool_call: ToolCall, output: str, is_error: bool) -> None:
        written = self._written == tool_call.id
        self._current = None
        self._written = None
        if written:
            return
        await self._uow.write(
            self._ref.fence,
            record_teammate_result,
            self.call_for(tool_call),
            ToolOutput(text=output, is_error=is_error),
        )

    async def record_applied(self, tool_call: ToolCall, output: ToolOutput) -> None:
        """续跑时对账确认已生效的调用：补成功的调用记录与结果行，不再执行。"""
        await self._uow.write(
            self._ref.fence,
            settle_teammate_call,
            self.call_for(tool_call),
            tool_call.arguments,
            output,
        )


class _TeammateLedger:
    """一次队友工具调用的 CallLedger：每个落库动作一个带激活围栏的工作单元，结果行随记录一起写。"""

    def __init__(
        self,
        uow: UnitOfWork,
        fence: RunFence,
        call: TeammateCall,
        owner: TeammateCalls,
    ) -> None:
        self._uow = uow
        self._fence = fence
        self._call = call
        self._owner = owner
        self._input_args: dict[str, Any] = {}

    def _written(self) -> None:
        self._owner.mark_written(self._call.tool_use_id)

    async def reject(self, tool_name: str, input_args: dict[str, Any], message: str) -> None:
        await self._uow.write(self._fence, reject_teammate_call, self._call, input_args, message)
        self._written()

    async def start(self, tool_name: str, input_args: dict[str, Any]) -> object:
        self._input_args = input_args
        return await self._uow.write(self._fence, start_teammate_call, self._call, input_args)

    async def fail(self, ref: object, message: str) -> None:
        assert isinstance(ref, int)
        await self._uow.write(
            self._fence, fail_teammate_call, self._call, ref, self._input_args, message
        )
        self._written()

    async def finish(self, ref: object, output: ToolOutput) -> None:
        assert isinstance(ref, int)
        await self._uow.write(self._fence, finish_teammate_call, self._call, ref, output)
        self._written()

    async def settle(self, tool_name: str, input_args: dict[str, Any], output: ToolOutput) -> None:
        await self._uow.write(self._fence, settle_teammate_call, self._call, input_args, output)
        self._written()

    async def apply(
        self,
        tool: TransactionalTool,
        args: BaseModel,
        ctx: ToolContext,
        tool_name: str,
        input_args: dict[str, Any],
    ) -> ToolOutput:
        try:
            output = await self._uow.write(
                self._fence, apply_teammate_tool, self._call, input_args, tool, args, ctx
            )
        except LeaseLostError:
            raise
        except Exception as exc:
            # 业务写入已随它的工作单元回滚：另记一笔失败的调用与错误结果，再把异常交给调用方。
            await self._uow.write(
                self._fence, fail_teammate_call, self._call, None, input_args, str(exc)
            )
            self._written()
            raise
        self._written()
        return output


@dataclass
class _Activation:
    """一次激活执行的现场：身份、角色、工具网关、循环参数与内存里的历史（与已落库的一致）。"""

    ref: ActivationRef
    member: MemberView
    plan: TeammatePlan
    teammate: Teammate
    calls: TeammateCalls
    run: SubAgentLoopRun
    assembler: TurnEventAssembler
    step: AgentStep
    messages: list[dict[str, Any]]

    def reviewed(self, reviewer: ToolCallReviewer, bus: StreamBus) -> ReviewedCalls:
        run = self.run
        return ReviewedCalls(
            reviewer=reviewer,
            emit=bus.emit,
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
    """队友一个工作周期的循环策略：每一步经工作单元落库，内存里的历史与落库的一致。

    每轮开始是轮次边界（认领收件与任务入史，阶段推进到 model）；assistant 消息落库时阶段推进到 tools 或
    finalizing；工具调用的记录与结果行同一次写。同意关停后不再调模型，直接结束本周期。
    队友历史全落库，截断后下个周期接着推进，所以轮次耗尽同样不抛异常。
    """

    def __init__(self, runner: TeammateRunner, work: _Activation) -> None:
        self._runner = runner
        self._work = work

    async def before_round(self, loop_round: LoopRound) -> None:
        work = self._work
        start = await self._runner.uow.write(
            work.ref.fence,
            begin_activation_round,
            work.ref.member_id,
            work.ref.activation_id,
            work.teammate.identity_block(),
        )
        work.messages.extend({"role": role, "content": content} for role, content in start.rows)

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        work = self._work
        context = work.teammate.context(
            messages_from_rows(work.messages),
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
        await self._runner.uow.write(
            work.ref.fence,
            append_activation_step,
            work.ref.member_id,
            work.ref.activation_id,
            (("assistant", content),),
            phase,
            getattr(work.plan.llm, "provider", None),
            work.run.model_settings.model_id or None,
        )
        work.messages.append({"role": "assistant", "content": content})

    async def execute_tools(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str] | None:
        work = self._work
        await self._runner.execute(work, reply.tool_calls)
        # 关停回应在它自己的工作单元里已提交，这里读到的是已提交的成员状态。
        status = await self._runner.uow.read(
            read_member_status, work.ref.session_id, work.member.name
        )
        if status == "shutdown":
            return LoopExit(reply.text or "已同意关停，结束工作。")
        return None

    async def on_no_tool_calls(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str]:
        return LoopExit(reply.text)

    async def flush(self) -> None:
        """每一步已在自己的工作单元里提交，没有待刷新的写入。"""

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
    """运行队友的一次激活：执行体不持有数据库会话，每个时点经 uow（属于本次执行，事件出口是激活的事件流）落库。

    reviewer 判定权限经读脚本（PermissionReads），不借用任何长事务；组装根按执行构造。
    """

    def __init__(self, *, uow: UnitOfWork, bus: RunBus, reviewer: ToolCallReviewer) -> None:
        self.uow = uow
        self._bus = bus
        self._reviewer = reviewer

    async def run(self, ref: ActivationRef, plan: TeammatePlan) -> ActivationEnd:
        """连续若干个工作周期，直到转空闲、关停或交给后继激活。

        出错时成员转空闲并通知 lead，不自动重试；租约丢失（被接手）与取消（进程关闭）原样抛出，
        执行包装层交还租约，调度器按最后提交的阶段续跑。
        """
        state = await self.uow.read(load_activation, ref.activation_id, ref.member_id)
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
        except LeaseLostError:
            raise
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
                    work.run.actor,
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
            await self.uow.write(
                ref.terminal, fail_activation, ref.member_id, ref.activation_id, str(exc)
            )
        except LeaseLostError:
            return
        except Exception:
            logger.exception(
                "记录队友激活失败状态失败，等待租约过期后续跑",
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
        calls = TeammateCalls(self.uow, ref, agent_id=spec.agent_id, policies=plan.policies)
        gateway = ToolGateway.from_registry(
            calls,
            plan.tool_registry,
            "teammate",
            principal_name=member.name,
            policies=plan.policies,
            agent_id=spec.agent_id,
            allowed_skill_names=launch.allowed_skill_names,
            shell_access=spec.shell_access,
            shell_tmp_root=spec.shell_tmp_root(Path(tempfile.gettempdir())),
            scoped=launch.scoped,
        )
        team_ref: TeamRef | None = None
        if member.team_id is not None:
            team_ref = TeamRef(id=member.team_id)
        # 队友的 actor:role=teammate,唯一键 name,run_id 为激活 ID。
        actor = teammate_actor(
            member.name, run_id=str(ref.activation_id), task=member.prompt, team=team_ref
        )
        assembler = TurnEventAssembler(
            actor, ref.session_id, turn_id=ref.activation_id, source_of=plan.policies.source_of
        )
        # 已落库历史里用过的工具调用 ID 不再分给模型的新调用（续跑、跨激活时历史里已有）。
        assembler.tool_ids.reserve(tool_use_ids(history_rows(history)))
        run = SubAgentLoopRun(
            session_id=ref.session_id,
            actor=actor,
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
        """一个工作周期：跑 ReAct（每一步各自落库），再在一个工作单元里收尾并决定去向。"""
        ref = work.ref
        await self._bus.emit(StreamEvent.turn_start(work.run.actor, ref.session_id))
        report: str | None = None
        if resume == "finalizing":
            # 最终答复已落库：直接以它收尾，不调模型、不重放（末尾的 assistant 会被当成续写前缀）。
            report = _final_text(work.messages)
        if report is None and resume == "tools":
            await self._resume_tools(work)
            # 中断前最后执行的可能是同意关停的回应：已关停就不再调模型，直接收尾。
            status = await self.uow.read(read_member_status, ref.session_id, work.member.name)
            if status == "shutdown":
                report = "已同意关停，结束工作。"
        if report is None:
            policy = TeammateLoopPolicy(self, work)
            report = await run_react_loop(policy, work.step, max_rounds=TEAMMATE_MAX_ROUNDS)
        outcome = await self.uow.write(
            ref.terminal,
            end_activation_cycle,
            ref.member_id,
            ref.activation_id,
            report,
            last_cycle,
        )
        result = work.assembler.last_result
        await self._bus.emit(
            StreamEvent.turn_end(work.run.actor, ref.session_id, result.stop_reason, result.usage)
        )
        logger.info(
            "队友工作周期结束",
            extra={
                "session_id": ref.session_id,
                "activation_id": str(ref.activation_id),
                "member_name": work.member.name,
                "outcome": outcome.value,
            },
        )
        return outcome

    async def execute(self, work: _Activation, tool_calls: list[ToolCall]) -> None:
        """审核并逐个执行工具调用，结果经 TeammateCalls 落库后再追加到内存历史。"""
        await execute_reviewed_tool_calls(
            work.reviewed(self._reviewer, self._bus),
            tool_calls,
            work.messages,
            budget=work.run.budget,
            results=work.calls,
        )

    async def _resume_tools(self, work: _Activation) -> None:
        """工具阶段续跑（§6.3）：最后一条 assistant 里第一个没有结果的调用之后的都确定没有执行（逐个顺序执行），
        照常执行；第一个是事务型工具的，效果与结果同一次提交，没有结果就是没执行，直接执行；
        是 I/O 型的按重放策略：safe 重新执行，reconcile 先对账，never 与查不到的工具转需要人工处理。
        """
        dangling = _dangling_calls(work.messages)
        if not dangling:
            return
        first = dangling[0]
        registry = work.run.tool_registry
        tool = registry.get(first.tool_name) if first.tool_name in registry.names else None
        if tool is None:
            await self._abandon(work, first)
        if not isinstance(tool, TransactionalTool):
            replay = work.plan.policies.policy_for(first.tool_name).replay
            if replay is ReplayPolicy.RECONCILE and isinstance(tool, Reconcilable):
                verdict = await tool.reconcile(first.arguments, self._reconcile_context(work))
                if verdict.verdict is ReconcileVerdict.UNKNOWN:
                    await self._abandon(work, first)
                if verdict.output is not None:
                    await self._record_applied(work, first, verdict.output)
                    dangling = dangling[1:]
            elif replay is not ReplayPolicy.SAFE:
                await self._abandon(work, first)
        logger.info(
            "队友激活续跑：接着执行没有结果的工具调用",
            extra={
                "session_id": work.ref.session_id,
                "activation_id": str(work.ref.activation_id),
                "count": len(dangling),
            },
        )
        await self.execute(work, dangling)

    async def _record_applied(
        self, work: _Activation, tool_call: ToolCall, output: ToolOutput
    ) -> None:
        await work.calls.record_applied(tool_call, output)
        await emit_tool_result(
            self._bus.emit,
            work.run.actor,
            work.ref.session_id,
            tool_call,
            output.text,
            is_error=output.is_error,
            source=work.plan.policies.source_of(tool_call.tool_name),
        )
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
        await self.uow.write(
            ref.terminal,
            abandon_activation,
            ref.member_id,
            ref.activation_id,
            tool_call.id,
            tool_call.tool_name,
        )
        await self._bus.emit(
            StreamEvent.error_event(
                work.run.actor,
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
            shell_tmp_root=launch.spec.shell_tmp_root(Path(tempfile.gettempdir())),
            read=self.uow.read,
        )


def history_rows(history: tuple[tuple[str, Any], ...]) -> list[dict[str, Any]]:
    return [{"role": role, "content": content} for role, content in history]


def _last_assistant(messages: list[dict[str, Any]]) -> int | None:
    for index in range(len(messages) - 1, -1, -1):
        if messages[index].get("role") == "assistant":
            return index
    return None


def _dangling_calls(messages: list[dict[str, Any]]) -> list[ToolCall]:
    """最后一条 assistant 消息里还没有配对结果的工具调用，保持原顺序。"""
    index = _last_assistant(messages)
    if index is None:
        return []
    calls = AssistantMessage.from_content(messages[index]["content"]).tool_calls
    answered = {
        ToolResult.from_content(row["content"]).tool_call_id
        for row in messages[index + 1 :]
        if row.get("role") == "tool"
    }
    return [call for call in calls if call.id not in answered]


def _final_text(messages: list[dict[str, Any]]) -> str | None:
    """历史以不带工具调用的 assistant 消息结尾时返回它的文本，否则 None。"""
    if not messages or messages[-1].get("role") != "assistant":
        return None
    message = AssistantMessage.from_content(messages[-1]["content"])
    if message.tool_calls:
        return None
    return message.text
