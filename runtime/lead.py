"""lead 回合的执行体（docs/short-transaction-design.md §6.2、§6.3、§7.3、§13）。

LeadExecution 不持有数据库会话：回合的每个时点是一个带轮次围栏的工作单元（脚本在 runtime/scripts/turn.py，
规则在 session、team、tools 等域的 Service），模型调用、Hook、记忆选择器、压缩模型与 I/O 型工具都在事务之外。
三个入口：
- run_turn：调度器认领的新回合（召回 → 主循环 → 完成或挂起；UserPromptSubmit 已在提交发言时执行，附加上下文随输入落库）；
- resume：调度器认领的租约过期回合，按最后提交的阶段续跑（model 及之前重新发起本轮调用；tools 从第一个缺结果的
  调用按账本接着执行；finalizing 以已落库的最终答复直接完成），先发 run_resumed；
- continue_interaction：调度器认领的人工交互已决定的回合（§11.3）：决定脚本已记下决定（拒绝、回答、Plan Mode 进出
  的结果已写），这里在事务外执行已批准的工具（账本 CAS awaiting_interaction → running，至多一次）与本批剩余的工具，
  处理完再回到主循环；续跑时暂停点仍在 resuming 的同样从本批接着执行。
失败时已落库的部分保留，终态脚本补齐悬空调用的配对结果；取消由执行包装层按落库水位收尾，进程关闭只交还租约。
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from core.errors import AgentException, DatabaseTimeoutError, LeaseLostError
from core.event_bus import RunBus
from core.events import (
    ORCHESTRATOR_ACTOR,
    Actor,
    ErrorInfo,
    RunEvent,
    RuntimeEvent,
    StreamEvent,
    ToolInfo,
)
from harness.app.compaction import ContextCompaction
from harness.app.memory_port import MemoryProvider
from harness.app.ports import (
    ModelConnectionError,
    ModelStatusError,
    ToolCallReviewer,
)
from harness.app.uow_port import RunFence, UnitOfWork
from harness.domain.budget import ToolCallBudget
from harness.domain.memory import TurnRef
from harness.domain.messages import AssistantMessage, ToolCall, ToolResult, dangling_tool_calls
from harness.domain.tool import ToolContext, ToolOutput
from hooks import HookContext, HookEvent, get_hook_registry
from runtime.calls import RunCalls, resolve_dangling
from runtime.lead_loop import TurnLoopResult, run_lead_turn
from runtime.scripts.interaction import (
    ROUTES_KEY,
    ApprovedCall,
    InteractionBatch,
    grant_always_allow,
    load_interaction_batch,
)
from runtime.scripts.turn import (
    SuspendedInteraction,
    SuspendRequest,
    abandon_turn,
    complete_turn,
    fail_turn,
    read_task_snapshot,
    resume_turn_running,
    suspend_turn,
)
from runtime.tool_execution import (
    ROUTE_CHANGED_MESSAGE,
    LeadToolExecutor,
    ToolApprovalRequired,
    default_tool_budget,
    route_changed,
)
from runtime.turn_config import TurnConfiguration
from session.service import TurnStart
from tools.service import LedgerEntry

logger = logging.getLogger(__name__)

# 执行中的检查点允许的轮次状态：调度器认领之后（含人工交互已决定的回合）轮次一律是 running。
_RUNNING = frozenset({"running"})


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
    """lead 一次执行的身份：会话、轮次、租约持有者与可信的用户、工作区。"""

    session_id: int
    turn_id: UUID
    owner: str
    user_id: int
    workspace_id: int

    def fence(self, allow: frozenset[str], *, terminal: bool = False) -> RunFence:
        lock = "terminal" if terminal else "checkpoint"
        return RunFence("turn", self.turn_id, self.owner, lock=lock, allow=allow)

    def memory_turn(self) -> TurnRef:
        return TurnRef(
            workspace_id=self.workspace_id,
            user_id=self.user_id,
            session_id=self.session_id,
            turn_id=self.turn_id,
        )


class TurnFences:
    """一次执行写轮次时的围栏，执行体与它的工具调用落库（RunCalls）共用这一份。"""

    def __init__(self, run: LeadRun) -> None:
        self.run = run

    def checkpoint(self) -> RunFence:
        """检查点：只改轮次行的普通列，与外键检查的 KEY SHARE 兼容。"""
        return self.run.fence(_RUNNING)

    def terminal(self) -> RunFence:
        """挂起与终态：改轮次状态与完成消息，取 FOR UPDATE。"""
        return self.run.fence(_RUNNING, terminal=True)

    def recall(self) -> RunFence:
        """记忆冻结写要改 memory_context_id（唯一键列），一开始就取 FOR UPDATE，不在事务里升级。"""
        return self.run.fence(_RUNNING, terminal=True)


class _Abandoned(Exception):
    """续跑时遇到结果未知、不可重放的工具调用，回合已转需要人工处理。"""



class LeadExecution:
    """lead 回合的执行体：每个时点经 uow（属于本次执行，事件出口是回合的事件流）落库，不持有数据库会话。

    calls 是本回合工具调用的落库方式（回合配置里的工具网关绑定的同一个 RunCalls）；reviewer 判定权限经读脚本；
    memory 的召回自管事务、完成时的写入登记在终态脚本里；compaction 的快照经条件写回落库。
    """

    def __init__(
        self,
        *,
        fences: TurnFences,
        uow: UnitOfWork,
        bus: RunBus,
        configuration: TurnConfiguration,
        calls: RunCalls,
        reviewer: ToolCallReviewer,
        memory: MemoryProvider,
        compaction: ContextCompaction,
    ) -> None:
        run = fences.run
        self.run = run
        self.fences = fences
        self.uow = uow
        self.bus = bus
        self.configuration = configuration
        self.calls = calls
        self.memory = memory
        self.compaction = compaction
        self.executor = LeadToolExecutor(
            configuration=configuration,
            reviewer=reviewer,
            calls=calls,
            uow=uow,
            bus=bus,
            session_id=run.session_id,
            turn_id=run.turn_id,
            user_id=run.user_id,
            workspace_id=run.workspace_id,
        )

    # ---- 围栏与落库 ----

    @property
    def terminal(self) -> RunFence:
        return self.fences.terminal()

    @property
    def recall_fence(self) -> RunFence:
        return self.fences.recall()

    def fence(self) -> RunFence:
        """检查点：只改轮次行的普通列，与外键检查的 KEY SHARE 兼容。"""
        return self.fences.checkpoint()

    def offset(self) -> int | None:
        """写消息时记下的落库水位：事件流已折叠到的 offset。"""
        return self.bus.folded_offset

    async def stop_hooks(self, messages: list[dict[str, Any]]) -> str | None:
        return await apply_stop_hooks(
            self.run.session_id, self.run.turn_id, ORCHESTRATOR_ACTOR, messages
        )

    # ---- 入口 ----

    async def run_turn(self, start: TurnStart) -> None:
        """调度器认领的新回合。"""
        await self._guard(self._run_turn(start))

    async def _run_turn(self, start: TurnStart) -> None:
        await self._open(start)
        result = await run_lead_turn(self, start.session, start.turn)
        await self._finish(start, result)

    async def resume(self, start: TurnStart) -> None:
        """调度器认领的租约过期回合：先发 run_resumed，再按最后提交的阶段续跑（§6.3）。"""
        await self.bus.emit(
            RunEvent.run_resumed(
                str(self.run.turn_id), attempt=start.attempt, watermark=start.watermark
            )
        )
        logger.warning(
            "续跑租约过期的 lead 回合",
            extra={
                "session_id": self.run.session_id,
                "turn_id": str(self.run.turn_id),
                "phase": start.phase,
                "attempt": start.attempt,
            },
        )
        await self._guard(self._resume(start))

    async def _resume(self, start: TurnStart) -> None:
        batch = await self.uow.read(load_interaction_batch, self.run.turn_id)
        if batch is not None:
            # 人工交互已决定、本批工具没处理完就失联：从本批接着执行，账本保证已批准的工具至多一次。
            await self._continue(start, batch)
            return
        if start.phase == "finalizing":
            # 最终答复已落库：直接以它完成，不调模型、不重跑 Stop hook。
            final = _final_message_id(start)
            if final is not None:
                await self._finish(
                    start, TurnLoopResult(suspended=False, completed_message_id=final)
                )
                return
        await self._open(start)
        if start.phase == "tools":
            interaction = await self._resume_tools(start)
            if interaction is not None:
                return
        result = await run_lead_turn(self, start.session, start.turn)
        await self._finish(start, result)

    async def continue_interaction(self, start: TurnStart) -> None:
        """调度器认领的人工交互已决定的回合：从挂起时那一批工具接着执行，处理完回到主循环（§11.3）。"""
        await self._guard(self._continue_interaction(start))

    async def _continue_interaction(self, start: TurnStart) -> None:
        batch = await self.uow.read(load_interaction_batch, self.run.turn_id)
        if batch is None:
            raise AgentException.message(
                "回合缺少已决定的人工交互", {"turn_id": str(self.run.turn_id)}
            )
        await self._continue(start, batch)

    async def _continue(self, start: TurnStart, batch: InteractionBatch) -> None:
        """执行本批工具（已批准的目标调用 CAS 成 running 后在锁外执行，其余照常审核执行，可能在同一暂停点上再次
        挂起）；处理完由恢复脚本完结暂停点，再以挂起时冻结的预算回到主循环。"""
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
        interaction = await self._resume_batch(start, batch, budget)
        if interaction is not None:
            return
        await self.uow.write(
            self.fence(),
            resume_turn_running,
            self.run.session_id,
            self.run.turn_id,
            batch.suspension_id,
        )
        result = await run_lead_turn(self, start.session, start.turn, budget)
        await self._finish(start, result)

    # ---- 工具 ----

    async def run_tool_calls(
        self,
        assistant_message_id: int,
        tool_calls: list[ToolCall],
        done_ids: list[str],
        budget: ToolCallBudget,
        *,
        expected_routes: Mapping[str, Any] | None = None,
        existing_suspension_id: UUID | None = None,
    ) -> SuspendedInteraction | None:
        """按原始顺序执行一批工具；需要人工交互时挂起（挂起脚本提交后发出交互事件）并返回它。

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
            return None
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
        assistant_message_id: int,
        approval: ToolApprovalRequired,
        done_ids: list[str],
        budget: ToolCallBudget,
        expected_routes: Mapping[str, Any],
        existing_suspension_id: UUID | None,
    ) -> SuspendedInteraction:
        """挂起脚本（§11.1）：冻结续跑状态，需要人工交互的调用记 awaiting_interaction，会话与轮次等人。

        在同一暂停点上再次挂起时，沿用上次冻结的路由快照：剩余调用以模型最初看到的工具为准。
        """
        remaining = approval.remaining
        target = remaining[0]
        continuation: dict[str, Any] = {
            "assistant_message_id": assistant_message_id,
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
        interaction = await self.uow.write(self.terminal, suspend_turn, request)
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

    async def _resume_tools(self, start: TurnStart) -> SuspendedInteraction | None:
        """工具阶段续跑（§6.3）：最后一条 assistant 里第一个缺结果的调用按账本处理（runtime/calls.py 的
        resolve_dangling），它之后的都确定没有执行（逐个顺序执行），照常审核执行。"""
        index, dangling = dangling_tool_calls(start.rows())
        if index is None or not dangling:
            return None
        message_id = start.messages[index].id
        done_ids: list[str] = []
        await self._resolve_first(message_id, dangling[0], done_ids)
        logger.info(
            "lead 回合续跑：接着执行没有结果的工具调用",
            extra={
                "session_id": self.run.session_id,
                "turn_id": str(self.run.turn_id),
                "count": len(dangling) - len(done_ids),
            },
        )
        return await self.run_tool_calls(message_id, dangling, done_ids, default_tool_budget())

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
            await self._emit_answer(start, batch.assistant_message_id, target)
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
            output = ToolOutput.error(ROUTE_CHANGED_MESSAGE)
            await self.calls.settle_awaiting(call, entry, output)
            await self._emit_result(call, output.text, output.is_error)
            return
        if approved.always_allow_scope is not None:
            await self.uow.write(
                self.fence(),
                grant_always_allow,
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
            round_tool_names=await self._round_tool_names(),
        )

    async def _emit_answer(
        self, start: TurnStart, assistant_message_id: int, target: ToolCall
    ) -> None:
        """目标调用已有的结果（决定脚本写下的拒绝、回答等；请求路径没有事件流的写入权）在事件流里发一次。"""
        result = _result_of(start, assistant_message_id, target.id)
        if result is not None:
            await self._emit_result(target, result.content, result.is_error)

    async def _emit_result(self, tool_call: ToolCall, output: str, is_error: bool) -> None:
        await self.bus.emit(
            StreamEvent.tool_result(
                ORCHESTRATOR_ACTOR,
                self.run.session_id,
                _tool_info(self.configuration, tool_call, output, is_error),
            )
        )

    async def _resolve_first(self, message_id: int, first: ToolCall, done_ids: list[str]) -> None:
        """第一个缺结果的调用按账本处理：补上结果或沿用记录再执行一次的记入 done_ids；结果未知且不可重放的
        转需要人工处理（抛 _Abandoned）；账本里没有意图的什么都不做，交给后面照常审核执行。"""
        tools = self.configuration.tools
        tool = tools.get(first.tool_name) if first.tool_name in tools.names else None
        resolution = await resolve_dangling(self.calls, tool, first, self._reconcile_context)
        if resolution.kind == "abandon":
            await self._abandon(first)
        if resolution.output is not None:
            await self._emit_result(first, resolution.output.text, resolution.output.is_error)
            done_ids.append(first.id)
        elif resolution.existing is not None:
            await self.executor.execute_one(
                ORCHESTRATOR_ACTOR,
                message_id,
                first,
                existing=resolution.existing,
                round_tool_names=await self._round_tool_names(),
            )
            done_ids.append(first.id)

    async def _round_tool_names(self) -> frozenset[str]:
        """本轮实际生效的工具名单（按此刻的 Plan 状态），委派自建 Agent 时据此裁剪被委派方的工具。"""
        plan = await self.executor.active_plan()
        return self.configuration.tools_for_mode(plan is not None).names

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
            read=self.uow.read,
        )

    # ---- 开场、收尾与失败 ----

    async def _open(self, start: TurnStart) -> None:
        """会话级控制事件与首帧任务基线：前端据此建立 UI；断线重连后同样据此重建，无需额外轮询。"""
        session = start.session
        await self.bus.emit(RuntimeEvent.session_ready(session.id, session.title, session.status))
        snapshot = await self.uow.read(read_task_snapshot, session.id, "baseline")
        await self.bus.emit(snapshot)

    async def _finish(self, start: TurnStart, result: TurnLoopResult) -> None:
        """回合正常结束：终态脚本完成回合、会话回到 idle，同一事务登记记忆写入；最后一个轮次边界之后才到达的
        输入由同一事务建的后继回合接着处理（提示随提交交给调度器）。挂起的已由挂起脚本提交。"""
        if result.suspended:
            return
        assert result.completed_message_id is not None
        # 极速模式与自动回合不写入记忆：自动回合的起始消息是队友消息摘要，不是用户的话。
        memory: MemoryProvider | None = None
        if not self.configuration.turbo and start.turn.origin == "user":
            memory = self.memory
        ticket = await self.uow.write(
            self.terminal,
            complete_turn,
            self.run.session_id,
            self.run.turn_id,
            result.completed_message_id,
            memory,
            self.run.memory_turn(),
        )
        logger.debug(
            "回合完成状态已提交",
            extra={"session_id": str(self.run.session_id), "turn_id": str(self.run.turn_id)},
        )
        if ticket is not None:
            await self.memory.after_commit(ticket)

    async def _guard(self, work: Awaitable[None]) -> None:
        """执行失败时已落库的部分保留，终态脚本补齐配对结果、回合与会话 failed，再补发 error 事件。

        失租（被取消或被接手）只停止写入，终态由清除租约的一方负责；取消原样抛出，执行包装层按落库水位收尾。
        """
        session_id, turn_id = self.run.session_id, str(self.run.turn_id)
        try:
            await work
        except _Abandoned:
            return
        except LeaseLostError:
            logger.info(
                "执行租约已失效，本次执行停止写入",
                extra={"session_id": session_id, "turn_id": turn_id},
            )
        except asyncio.CancelledError:
            logger.warning("会话处理被取消", extra={"session_id": session_id, "turn_id": turn_id})
            raise
        except Exception as exc:
            logger.exception("处理会话消息失败", extra={"session_id": session_id, "turn_id": turn_id})
            if await self.fail():
                # 先写终态再 emit:run_end 到收尾时才分配 offset,必然排在其后。emit 内部已吞掉写入失败。
                await self.bus.emit(
                    StreamEvent.error_event(ORCHESTRATOR_ACTOR, session_id, turn_failure_info(exc))
                )

    async def fail(self) -> bool:
        """写失败终态；返回终态是否归本次执行（租约已失效、轮次已不在执行中时为 False，调用方不再报告失败；
        写库本身失败时轮次仍是失败的，返回 True）。"""
        try:
            await self.uow.write(self.terminal, fail_turn, self.run.session_id, self.run.turn_id)
        except LeaseLostError:
            logger.info(
                "执行租约已失效，异常终态由清除租约的一方负责",
                extra={"session_id": self.run.session_id, "turn_id": str(self.run.turn_id)},
            )
            return False
        except Exception:
            logger.exception(
                "持久化交互轮次异常终态失败",
                extra={"session_id": self.run.session_id, "turn_id": str(self.run.turn_id)},
            )
        return True

    async def _abandon(self, tool_call: ToolCall) -> None:
        logger.warning(
            "lead 回合续跑遇到结果未知且不可重放的工具调用，转需要人工处理，工具=%s",
            tool_call.tool_name,
            extra={"session_id": self.run.session_id, "turn_id": str(self.run.turn_id)},
        )
        await self.uow.write(
            self.terminal, abandon_turn, self.run.session_id, self.run.turn_id, tool_call.id
        )
        await self.bus.emit(
            StreamEvent.error_event(
                ORCHESTRATOR_ACTOR,
                self.run.session_id,
                ErrorInfo(
                    code="TURN_NEEDS_ATTENTION",
                    message=f"工具 {tool_call.tool_name} 执行中断，结果未知，未自动重试",
                    fatal=True,
                ),
            )
        )
        raise _Abandoned


def _tool_info(
    configuration: TurnConfiguration,
    tool_call: ToolCall,
    output: str,
    is_error: bool,
) -> ToolInfo:
    return ToolInfo(
        id=tool_call.id,
        name=tool_call.tool_name,
        output=output,
        is_error=is_error,
        source=configuration.policies.source_of(tool_call.tool_name),
    )


def _final_message_id(start: TurnStart) -> int | None:
    """本回合以不带工具调用的 assistant 消息结尾时返回它的 ID（finalizing 阶段的最终答复），否则 None。"""
    if not start.messages:
        return None
    last = start.messages[-1]
    if last.role != "assistant" or AssistantMessage.from_content(last.content).tool_calls:
        return None
    return last.id


def _results_after(start: TurnStart, assistant_message_id: int) -> list[ToolResult]:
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


def _answered_ids(start: TurnStart, assistant_message_id: int) -> set[str]:
    """这条 assistant 消息之后已经有结果行的调用。"""
    return {result.tool_call_id for result in _results_after(start, assistant_message_id)}


def _result_of(start: TurnStart, assistant_message_id: int, tool_use_id: str) -> ToolResult | None:
    for result in _results_after(start, assistant_message_id):
        if result.tool_call_id == tool_use_id:
            return result
    return None


async def apply_stop_hooks(
    session_id: int,
    turn_id: UUID,
    actor: Actor,
    messages: list[dict[str, Any]] | None = None,
) -> str | None:
    """触发 Stop hook,返回首个非空 continuation(强制续跑),无则 None。

    messages 为本回合送进 LLM 的完整上下文:Stop hook 需要据此判断这一轮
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


async def fail_unprepared(uow: UnitOfWork, bus: RunBus, run: LeadRun, exc: Exception) -> None:
    """准备阶段（读现场、解析作用域工具、回合配置）就失败：按回合失败收尾并补发 error 事件。"""
    logger.exception(
        "处理会话消息失败", extra={"session_id": run.session_id, "turn_id": str(run.turn_id)}
    )
    fences = TurnFences(run)
    try:
        await uow.write(fences.terminal(), fail_turn, run.session_id, run.turn_id)
    except LeaseLostError:
        logger.info(
            "执行租约已失效，异常终态由清除租约的一方负责",
            extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
        )
        return
    except Exception:
        logger.exception(
            "持久化交互轮次异常终态失败",
            extra={"session_id": run.session_id, "turn_id": str(run.turn_id)},
        )
    await bus.emit(
        StreamEvent.error_event(ORCHESTRATOR_ACTOR, run.session_id, turn_failure_info(exc))
    )
