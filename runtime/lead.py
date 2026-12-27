"""lead 回合的执行体。

LeadExecution 与调用方共用本次后台执行的 AsyncSession。领域 Service 负责数据访问，执行体在模型、Hook、
记忆选择器、压缩模型和工具调用之间编排；后台执行包装层负责提交和异常终态。
run_turn 执行新回合，continue_interaction 接续用户已决定的人工交互。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from core.errors import AgentException, DatabaseTimeoutError
from core.event_bus import RunBus
from core.events import (
    MAIN,
    ORCHESTRATOR_ACTOR,
    Actor,
    ErrorInfo,
    RuntimeEvent,
    StreamEvent,
)
from database.engine import AsyncSessionLocal
from harness.app.compaction import ContextCompaction
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelConnectionError,
    ModelOutputLimitError,
    ModelStatusError,
    ModelToolArgumentsError,
    ToolCallReviewer,
)
from harness.domain.budget import ToolCallBudget
from harness.domain.memory import TurnRef
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult
from harness.domain.review import check_plan_arguments
from harness.domain.tool import ToolContext, ToolOutput
from hooks import HookContext, HookEvent, get_hook_registry
from runtime.calls import RunCalls, resolve_dangling
from runtime.execution import commit_tool_batch, defer_after_commit
from runtime.lead_loop import TurnLoopResult, run_lead_turn
from runtime.operations.interaction import (
    ROUTES_KEY,
    ApprovedCall,
    InteractionBatch,
    grant_always_allow,
    load_interaction_batch,
)
from runtime.operations.turn import (
    SuspendedInteraction,
    SuspendRequest,
    abandon_turn,
    complete_turn,
    publish_decided_result,
    read_task_snapshot,
    resume_turn_running,
    suspend_turn,
)
from runtime.team_collaboration import TeamTurn
from runtime.tool_execution import (
    ROUTE_CHANGED_MESSAGE,
    LeadToolExecutor,
    ToolApprovalRequired,
    default_tool_budget,
    route_changed,
)
from runtime.turn_config import TurnConfiguration
from session.service import TurnStart
from tools.actions import TEAM_TOOL_BLOCKED
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)


def turn_failure_info(exc: Exception) -> ErrorInfo:
    """主循环失败时推给客户端的错误信息。

    只有 AgentException 的消息是面向用户的业务文案;其余异常的 str() 可能含连接串、
    上游原始响应等内部细节,一律换成固定文案,详情只进服务端日志。
    数据库时限的消息由网关给出、不含内部细节,照原文展示;事务已回滚,可以重试。
    """
    if isinstance(exc, AgentException):
        return ErrorInfo(code="TURN_FAILED", message=exc.message, fatal=True)
    if isinstance(exc, DatabaseTimeoutError):
        return ErrorInfo(code="TURN_FAILED", message=exc.message, retriable=True, fatal=True)
    if isinstance(exc, ModelToolArgumentsError):
        return ErrorInfo(
            code="TURN_FAILED",
            message="模型连续返回无效的工具参数，请从当前会话继续",
            retriable=True,
            fatal=True,
        )
    if isinstance(exc, ModelOutputLimitError):
        return ErrorInfo(
            code="TURN_FAILED",
            message="模型连续达到输出上限，工具未执行，请缩短任务后继续",
            retriable=True,
            fatal=True,
        )
    transient = isinstance(exc, ModelConnectionError) or (
        isinstance(exc, ModelStatusError) and (exc.status_code == 429 or exc.status_code >= 500)
    )
    if transient:
        return ErrorInfo(
            code="TURN_FAILED",
            message="模型服务暂时不可用，请稍后重试",
            retriable=True,
            fatal=True,
        )
    return ErrorInfo(code="TURN_FAILED", message="本轮处理失败，请稍后重试", fatal=True)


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


class _Abandoned(Exception):
    """续跑时遇到结果未知、不可重放的工具调用，回合已转需要人工处理。"""


class LeadExecution:
    """lead 回合的执行体，通过 RunCalls 使用本次运行的数据库会话和事件出口。"""

    def __init__(
        self,
        *,
        run: LeadRun,
        bus: RunBus,
        configuration: TurnConfiguration,
        calls: RunCalls,
        reviewer: ToolCallReviewer,
        memory: MemoryProvider,
        compaction: ContextCompaction,
    ) -> None:
        self.run = run
        self.team: TeamTurn | None = None
        self.bus = bus
        self.configuration = configuration
        self.calls = calls
        self.db = calls.db
        self.memory = memory
        self.compaction = compaction
        self._reviewer = reviewer
        self.executor: LeadToolExecutor

    async def _prepare_tools(self) -> None:
        """装配本轮工具，审批续跑使用相同的名单和权限边界。"""
        if self.team is not None:
            self.configuration = await self.team.lead_configuration()
        self.executor = LeadToolExecutor(
            configuration=self.configuration,
            reviewer=self._reviewer,
            calls=self.calls,
            bus=self.bus,
            session_id=self.run.session_id,
            turn_id=self.run.turn_id,
            user_id=self.run.user_id,
            workspace_id=self.run.workspace_id,
        )

    async def stop_hooks(self, messages: list[dict[str, Any]]) -> str | None:
        return await apply_stop_hooks(
            self.run.session_id, self.run.turn_id, ORCHESTRATOR_ACTOR, messages
        )

    # ---- 入口 ----

    async def run_turn(
        self, start: TurnStart, run_workflow: Callable[[], Awaitable[bool]] | None = None
    ) -> None:
        """Team 和 Agent 直接进入主循环，Workflow 先运行已选择的流程。"""
        await self._guard(self._run_turn(start, run_workflow))

    async def _run_turn(
        self, start: TurnStart, run_workflow: Callable[[], Awaitable[bool]] | None
    ) -> None:
        await self._open(start)
        await self._start_segment()
        if run_workflow is not None and not await run_workflow():
            return
        await self._prepare_tools()
        result = await run_lead_turn(self, start.session, start.turn)
        await self._finish(start, result)

    async def _start_segment(self) -> None:
        """在成员进度和主线回复之前只发送一次开场事件。"""
        session_id = self.run.session_id
        await self.bus.emit(StreamEvent.turn_start(MAIN, session_id))
        faults = self.configuration.scoped.faults
        if faults:
            await self.bus.emit(
                RuntimeEvent.tool_sources(session_id, [fault.to_dict() for fault in faults])
            )

    async def continue_interaction(self, start: TurnStart) -> None:
        """人工交互已决定的回合：从挂起时那一批工具接着执行，处理完回到主循环（§11.3）。"""
        await self._guard(self._continue_interaction(start))

    async def _continue_interaction(self, start: TurnStart) -> None:
        await self._prepare_tools()
        batch = await load_interaction_batch(self.db, self.run.turn_id)
        if batch is None:
            raise AgentException.message(
                "回合缺少已决定的人工交互", {"turn_id": str(self.run.turn_id)}
            )
        await self._continue(start, batch)

    async def _continue(self, start: TurnStart, batch: InteractionBatch) -> None:
        """执行本批工具（已批准的目标调用 CAS 成 running 后在锁外执行，其余照常审核执行，可能在同一暂停点上再次
        挂起）；处理完由恢复操作完结暂停点，再以挂起时冻结的预算回到主循环。"""
        budget = ToolCallBudget.from_dict(batch.budget_state, default=default_tool_budget())
        logger.info(
            "接着执行人工交互已决定的一批工具",
            extra={
                "session_id": self.run.session_id,
                "turn_id": str(self.run.turn_id),
                "suspension_id": str(batch.suspension_id),
                "approved": batch.approved is not None,
            },
        )
        await self._open(start)
        # 委派工具在返回前就会发布协作进度。即使分工经过人工审批，也先开始这一段。
        resuming_delegation = self.team is not None and any(
            call.tool_name in ("TeamDelegate", "TeamWait") for call in batch.tool_calls
        )
        if resuming_delegation:
            await self._start_segment()
        interaction = await self._resume_batch(start, batch, budget)
        if interaction is not None:
            return
        await resume_turn_running(
            self.db,
            self.run.session_id,
            self.run.turn_id,
            batch.suspension_id,
        )
        await commit_tool_batch(self.db)
        if not resuming_delegation:
            await self._start_segment()
        result = await run_lead_turn(self, start.session, start.turn, budget)
        await self._finish(start, result)

    # ---- 工具 ----

    async def run_tool_calls(
        self,
        assistant_message_id: UUID,
        tool_calls: list[ToolCall],
        done_ids: list[str],
        budget: ToolCallBudget,
        *,
        expected_routes: Mapping[str, Any] | None = None,
        existing_suspension_id: UUID | None = None,
    ) -> SuspendedInteraction | None:
        """按原始顺序执行一批工具；需要人工交互时写入挂起状态并返回它。

        主循环、续跑与恢复人工交互的后半段共用；existing_suspension_id 非空表示在同一暂停点上继续挂起。
        """
        approval = await self.executor.execute(
            ORCHESTRATOR_ACTOR,
            assistant_message_id,
            tool_calls,
            done_ids,
            budget,
            expected_routes=expected_routes,
        )
        if approval is None:
            if self.team and self.team.state.phase == "blocked":
                # 网关已将委派失败写入账本，保留真实错误，不能让下一次回复覆盖失败终态。
                await commit_tool_batch(self.db)
                raise AgentException.message(self.team.state.note)
            return None
        if self.team:
            # 人工交互期间轮次不再运行，先处理在途邮件，恢复后直接读取已提交的交付。
            await self.team.settle()
        return await self._suspend(
            assistant_message_id,
            approval,
            done_ids,
            budget,
            expected_routes or {},
            existing_suspension_id,
        )

    async def _suspend(
        self,
        assistant_message_id: UUID,
        approval: ToolApprovalRequired,
        done_ids: list[str],
        budget: ToolCallBudget,
        expected_routes: Mapping[str, Any],
        existing_suspension_id: UUID | None,
    ) -> SuspendedInteraction:
        """挂起操作（§11.1）：冻结续跑状态，需要人工交互的调用记 awaiting_interaction，会话与轮次等人。

        在同一暂停点上再次挂起时，沿用上次冻结的路由快照：剩余调用以模型最初看到的工具为准。
        """
        remaining = approval.remaining
        target = remaining[0]
        continuation: dict[str, Any] = {
            "assistant_message_id": str(assistant_message_id),
            "pending": [
                {
                    "tool_use_id": call.id,
                    "tool_name": call.tool_name,
                    "input": call.arguments,
                    "tool_call_id": None,
                }
                for call in remaining
            ],
            "done_tool_use_ids": list(done_ids),
            "tool_budget": budget.to_dict(),
        }
        # 只有待执行调用里有作用域工具才多出这个键，内置工具的 continuation 形状不变。
        routes = self._route_snapshots(remaining, expected_routes)
        if routes:
            continuation[ROUTES_KEY] = routes
        policies = self.configuration.policies
        if policies.policy_for(target.tool_name).requires_approval:
            reason = "危险工具默认需审批"
        else:
            reason = "该工具已被配置为需审批"
        request = SuspendRequest(
            session_id=self.run.session_id,
            turn_id=self.run.turn_id,
            call=self.calls.call_for(target, message_id=assistant_message_id),
            kind=approval.kind,
            continuation=continuation,
            approval_reason=reason,
            approval_source=policies.source_of(target.tool_name),
            existing_suspension_id=existing_suspension_id,
        )
        interaction = await suspend_turn(self.db, request)
        defer_after_commit(lambda: self.bus.emit(interaction.event()))
        logger.info(
            "人工交互挂起，等待用户响应",
            extra={
                "session_id": self.run.session_id,
                "turn_id": str(self.run.turn_id),
                "kind": approval.kind,
                "suspension_id": str(interaction.suspension_id),
            },
        )
        return interaction

    def _route_snapshots(
        self,
        calls: list[ToolCall],
        expected_routes: Mapping[str, Any],
    ) -> dict[str, Any]:
        """待执行调用里冻结了路由快照的那些（MCP 工具），按 tool_use_id 存，内置工具不出现。

        上次挂起已冻结过的调用沿用原快照，不用本回合的覆盖。
        """
        policies = self.configuration.policies
        routes: dict[str, Any] = {}
        for call in calls:
            snapshot = expected_routes.get(call.id) or policies.route_snapshot_of(call.tool_name)
            if snapshot is not None:
                routes[call.id] = snapshot
        return routes

    async def _resume_batch(
        self,
        start: TurnStart,
        batch: InteractionBatch,
        budget: ToolCallBudget,
    ) -> SuspendedInteraction | None:
        """本批工具：已有结果的跳过（决定写下的目标结果在事件流里补发一次）；第一个没有结果的调用若是已批准的
        目标调用，按账本 CAS 执行；若在账本里已有别的记录（上一次执行中途失联留下的）按账本处理；其余照常审核执行。"""
        answered = _answered_ids(start, batch.assistant_message_id)
        done_ids = list(batch.done_ids)
        done_ids.extend(
            call.id for call in batch.tool_calls if call.id in answered and call.id not in done_ids
        )
        target = batch.tool_calls[0]
        if target.id in answered:
            await self._publish_answer(target)
        pending = [call for call in batch.tool_calls if call.id not in done_ids]
        if pending:
            first = pending[0]
            entry = (await self.calls.entries((first.id,))).get(first.id)
            approved = batch.approved
            if (
                entry is not None
                and entry.status == "awaiting_interaction"
                and approved is not None
                and approved.call.id == first.id
            ):
                await self._run_approved(batch, approved, entry)
                done_ids.append(first.id)
            elif entry is not None:
                await self._resolve_first(batch.assistant_message_id, first, done_ids)
        return await self.run_tool_calls(
            batch.assistant_message_id,
            list(batch.tool_calls),
            done_ids,
            budget,
            expected_routes=batch.expected_routes,
            existing_suspension_id=batch.suspension_id,
        )

    async def _run_approved(
        self,
        batch: InteractionBatch,
        approved: ApprovedCall,
        entry: LedgerEntry,
    ) -> None:
        """执行已批准的目标调用：审批通过后不再重新审核，靠挂起时冻结的路由快照保证执行的就是批准的那个工具；
        已变更的记为拒绝、不写「始终允许」规则。账本 CAS awaiting_interaction → running 落空即已执行或已决定，
        不会执行第二次（§7.4）。"""
        call = approved.call
        if route_changed(self.configuration, call, batch.expected_routes):
            logger.warning(
                "MCP 工具在审批期间已变更，已批准的调用未执行",
                extra={
                    "session_id": self.run.session_id,
                    "turn_id": str(self.run.turn_id),
                    "tool_name": call.tool_name,
                },
            )
            await self.calls.settle_awaiting(call, entry, ToolOutput.error(ROUTE_CHANGED_MESSAGE))
            return
        # 暂停期间可能更新领域工具或进入规划模式。过期审批不能执行或写入长期授权。
        scope = await self._resume_tool_scope(call)
        if scope is None:
            unavailable = ToolOutput.error("当前会话不允许该工具或参数，请按当前可用能力重新请求。")
            await self.calls.settle_awaiting(call, entry, unavailable)
            return
        round_tool_names, plan_mode = scope
        if self.team and not self.team.tool_allowed(call.tool_name):
            denied = ToolOutput.error(TEAM_TOOL_BLOCKED)
            await self.calls.settle_awaiting(call, entry, denied)
            return
        if approved.always_allow_scope is not None:
            await grant_always_allow(
                self.db,
                self.run.session_id,
                self.run.workspace_id,
                call.tool_name,
                approved.always_allow_scope,
            )
        await self.executor.execute_one(
            ORCHESTRATOR_ACTOR,
            batch.assistant_message_id,
            call,
            existing=entry,
            round_tool_names=round_tool_names,
            plan_mode=plan_mode,
        )

    async def _publish_answer(self, target: ToolCall) -> None:
        """目标调用已有的结果（决定操作写下的拒绝、回答等；请求路径没有事件流的写入权）在事件流里发一次。"""
        await self.calls.write_events(
            publish_decided_result,
            self.run.session_id,
            self.run.turn_id,
            target.id,
            self.configuration.policies.source_of(target.tool_name),
        )

    async def _resolve_first(self, message_id: UUID, first: ToolCall, done_ids: list[str]) -> None:
        """第一个缺结果的调用按账本处理：补上结果或沿用记录再执行一次的记入 done_ids；结果未知且不可重放的
        转需要人工处理（抛 _Abandoned）；账本里没有意图的什么都不做，交给后面照常审核执行。"""
        tools = self.configuration.tools
        tool = tools.get(first.tool_name) if first.tool_name in tools.names else None
        resolution = await resolve_dangling(self.calls, tool, first, self._reconcile_context)
        if resolution.kind == "abandon":
            await self._abandon(first)
        if resolution.output is not None:
            # 结果行与 tool_result 已在补结果操作中写入并发出。
            done_ids.append(first.id)
        elif resolution.existing is not None:
            # 允许重放只说明副作用安全，不能恢复当前模式已撤销的权限。
            scope = await self._resume_tool_scope(first)
            if scope is None:
                await self._abandon(first)
                return
            round_tool_names, plan_mode = scope
            await self.executor.execute_one(
                ORCHESTRATOR_ACTOR,
                message_id,
                first,
                existing=resolution.existing,
                round_tool_names=round_tool_names,
                plan_mode=plan_mode,
            )
            done_ids.append(first.id)

    async def _resume_tool_scope(self, call: ToolCall) -> tuple[frozenset[str], bool] | None:
        """恢复不重复扣预算或审批，但须在授予权限前核对本次生效的工具和参数。"""
        plan_mode = await self.executor.active_plan() is not None
        names = self.configuration.tools_for_mode(plan_mode).names
        if (
            call.tool_name not in names
            or call.tool_name not in self.configuration.gateway.registry.names
        ):
            return None
        if plan_mode and check_plan_arguments(call.tool_name, call.arguments) is not None:
            return None
        # 等待审批期间平台可能新增同名只读技能，不能把旧脚本的批准写成长期授权。
        if (
            call.tool_name == "SkillRun"
            and call.arguments.get("skill_name") in self.configuration.builtin_skill_names
        ):
            return None
        return names, plan_mode

    def _reconcile_context(self) -> ToolContext:
        configuration = self.configuration
        return ToolContext(
            session_id=self.run.session_id,
            turn_id=self.run.turn_id,
            user_id=self.run.user_id,
            workspace_id=self.run.workspace_id,
            principal_name=configuration.principal_name,
            profile=configuration.profile,
            allowed_skill_names=configuration.allowed_skill_names,
        )

    # ---- 开场、收尾与失败 ----

    async def _open(self, start: TurnStart) -> None:
        """会话级控制事件与首帧任务基线：前端据此建立 UI；断线重连后同样据此重建，无需额外轮询。"""
        session = start.session
        await self.bus.emit(RuntimeEvent.session_ready(session.id, session.title, session.status))
        async with AsyncSessionLocal() as db:
            snapshot = await read_task_snapshot(db, session.id, "baseline")
        await self.bus.emit(snapshot)

    async def _finish(self, start: TurnStart, result: TurnLoopResult) -> None:
        """回合正常结束：终态操作完成回合、会话回到 idle，同一事务登记记忆写入；最后一个轮次边界之后才到达的
        输入由同一事务建的后继回合接着处理（写入后由本进程启动）。挂起的已由挂起操作提交。"""
        if result.suspended:
            return
        assert result.completed_message_id is not None
        # 自动回合不写入记忆：自动回合的起始消息是队友消息摘要，不是用户的话。
        memory: MemoryProvider | None = None
        if start.turn.origin == "user":
            memory = self.memory
        completed = await complete_turn(
            self.db,
            self.run.session_id,
            self.run.turn_id,
            result.completed_message_id,
            memory,
            self.run.memory_turn(),
        )
        logger.debug(
            "回合完成状态已写入当前数据库会话",
            extra={"session_id": str(self.run.session_id), "turn_id": str(self.run.turn_id)},
        )
        # 执行包装层提交数据库会话后才发出唤醒，并运行记忆的后续动作。
        self.calls.wake(completed.wake)
        if completed.ticket is not None:
            ticket = completed.ticket
            memory = self.memory
            defer_after_commit(lambda: memory.after_commit(ticket))

    async def _guard(self, work: Awaitable[None]) -> None:
        """需要人工处理的回合已收尾，其余异常交给后台执行包装层。"""
        session_id, turn_id = self.run.session_id, str(self.run.turn_id)
        try:
            await work
        except _Abandoned:
            return
        except asyncio.CancelledError:
            logger.warning("会话处理被取消", extra={"session_id": session_id, "turn_id": turn_id})
            raise

    async def _abandon(self, tool_call: ToolCall) -> None:
        logger.warning(
            "lead 回合续跑遇到结果未知且不可重放的工具调用，转需要人工处理，工具=%s",
            tool_call.tool_name,
            extra={"session_id": self.run.session_id, "turn_id": str(self.run.turn_id)},
        )
        self.calls.wake(
            await abandon_turn(self.db, self.run.session_id, self.run.turn_id, tool_call.id)
        )
        await self.bus.emit(
            StreamEvent.error_event(
                MAIN,
                self.run.session_id,
                ErrorInfo(
                    code="TURN_NEEDS_ATTENTION",
                    message=f"工具 {tool_call.tool_name} 执行中断，结果未知，未自动重试",
                    fatal=True,
                ),
            )
        )
        raise _Abandoned


def _final_message_id(start: TurnStart) -> UUID | None:
    """本回合以不带工具调用的 assistant 消息结尾时返回它的 ID（finalizing 阶段的最终答复），否则 None。"""
    if not start.messages:
        return None
    last = start.messages[-1]
    if last.role != "assistant" or AssistantMessage.from_content(last.content).tool_calls:
        return None
    return last.id


def _results_after(start: TurnStart, assistant_message_id: UUID) -> list[ToolResult]:
    """这条 assistant 消息之后已有的结果行。"""
    results: list[ToolResult] = []
    after = False
    for message in start.messages:
        if message.id == assistant_message_id:
            after = True
            continue
        if after and message.role == "tool":
            results.append(ToolResult.from_content(message.content))
    return results


def _answered_ids(start: TurnStart, assistant_message_id: UUID) -> set[str]:
    """这条 assistant 消息之后已经有结果行的调用。"""
    return {result.tool_call_id for result in _results_after(start, assistant_message_id)}


async def apply_stop_hooks(
    session_id: UUID,
    turn_id: UUID,
    actor: Actor,
    messages: list[dict[str, Any]] | None = None,
) -> str | None:
    """触发 Stop hook,返回首个非空 continuation(强制续跑),无则 None。

    messages 仅包含本轮原始输入和工具轨迹，排除历史与临时材料。Stop hook 需要据此判断这一轮
    实际做了什么(如改了哪些文件、是否已走过验收),不能只凭会话 ID 猜。
    """
    outcomes = await get_hook_registry().trigger(
        HookContext(
            event=HookEvent.STOP,
            session_id=session_id,
            actor=actor,
            turn_id=turn_id,
            messages=messages,
        )
    )
    for outcome in outcomes:
        if outcome.continuation:
            return outcome.continuation
    return None
