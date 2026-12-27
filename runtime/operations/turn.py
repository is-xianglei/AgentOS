"""lead 回合执行所需的会话、交互、消息与状态操作。"""

from copy import deepcopy
from dataclasses import dataclass
from typing import Any, cast
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.events import MAIN, BusEvent, InteractionInfo, RuntimeEvent, StreamEvent, ToolInfo
from core.wake import WakeHint
from harness.app.memory_port import MemoryProvider
from harness.domain.memory import MemoryWriteTicket, TurnRef
from interaction.schemas import (
    AskUserQuestionRequestPayload,
    InteractionKind,
    InteractionRequestCreate,
)
from interaction.service import InteractionService
from plan.service import PlanService
from runtime.operations.calls import RunCall
from session.service import RoundInputs, SessionService, TurnContext, TurnStart
from skill.actions import load_builtin_skills
from skill.service import SkillService
from task.service import TaskService
from tools.service import ToolService


@dataclass(frozen=True)
class SuspendedInteraction:
    """挂起提交之后发布给客户端的交互事件快照。"""

    session_id: UUID
    suspension_id: UUID
    request_id: UUID
    kind: InteractionKind
    request_payload: dict[str, Any]
    schema_version: int
    tool_use_id: str

    def event(self) -> StreamEvent:
        return StreamEvent.interaction_request(
            MAIN,
            self.session_id,
            InteractionInfo(
                request_id=str(self.request_id),
                suspension_id=str(self.suspension_id),
                kind=self.kind,
                schema_version=self.schema_version,
                request_payload=self.request_payload,
                tool_use_id=self.tool_use_id,
            ),
        )


@dataclass(frozen=True)
class SuspendRequest:
    """一次挂起要写的全部内容（§11.1）：需要人工交互的调用（账本里记 awaiting_interaction）、冻结的续跑状态、
    交互类型，以及审批载荷里要展示的原因与工具来源（由动作层按本回合的策略全集算好）。

    existing_suspension_id 非空表示在同一暂停点上继续挂起（恢复执行时同一批里的下一项交互）。
    """

    session_id: UUID
    turn_id: UUID
    call: RunCall
    kind: InteractionKind
    continuation: dict[str, Any]
    approval_reason: str
    approval_source: str | None
    existing_suspension_id: UUID | None


@dataclass(frozen=True)
class RoundStarted:
    """轮次边界的写入结果：认领到的输入，与提交后要发出的事件（认领到用户发言时的 input_claimed，P3）。"""

    inputs: RoundInputs
    events: tuple[BusEvent, ...] = ()


@dataclass(frozen=True)
class TurnCompleted:
    """回合完成的写入结果：记忆写入票据（本回合不写记忆时为 None）与提交后交给调度器的唤醒提示。"""

    ticket: MemoryWriteTicket | None
    wake: tuple[WakeHint, ...] = ()


# ---------- 读取操作 ----------


async def load_turn_start(db: AsyncSession, session_id: UUID, turn_id: UUID) -> TurnStart:
    return await SessionService(db).turn_start(session_id, turn_id)


async def load_turn_context(db: AsyncSession, turn_id: UUID, rendered_memories: str | None) -> TurnContext:
    """本轮上下文：本轮认领的输入带的 UserPromptSubmit 附加上下文按输入取出、追加在各自入史的消息之后（§8.1）。"""
    return await SessionService(db).turn_context(turn_id, rendered_memories)


async def read_task_snapshot(db: AsyncSession, session_id: UUID, reason: str) -> RuntimeEvent:
    """本会话全量任务的快照事件（首帧基线），读到的是已提交的数据。"""
    return await TaskService(db).snapshot_event(session_id, reason)


async def read_skill_catalog(
    db: AsyncSession,
    workspace_id: UUID,
    skill_ids: tuple[UUID, ...] | None,
    builtin_skill_names: tuple[str, ...] = (),
) -> str:
    ids = list(skill_ids) if skill_ids is not None else None
    service = SkillService(db, builtin_skills=load_builtin_skills(builtin_skill_names))
    return await service.get_catalog(workspace_id, ids)


async def read_active_plan(db: AsyncSession, session_id: UUID) -> str | None:
    """进行中的计划正文；不在 Plan Mode 时为 None。"""
    plan = await PlanService(db).get_active(session_id)
    if plan is None:
        return None
    return plan.content


# ---------- 执行中的写入操作 ----------


async def begin_turn_round(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    stream_offset: int | None = None,
) -> RoundStarted:
    """轮次边界（§8.2）：认领未消费的用户发言与 lead 的队友收件（合计至多 20 条、2 万字）合并成一条 user 消息
    入史，阶段 → model，同一次提交；超出的留给下一个边界或终态操作。

    认领到用户发言时交回 input_claimed（P3：前端据此结束这些发言的「排队中」），只认领到队友收件或什么都没认领时
    没有事件。
    """
    claimed = await SessionService(db).claim_round_inputs(
        session_id, turn_id, stream_offset=stream_offset
    )
    if claimed.message_id is None or not claimed.input_ids:
        return RoundStarted(claimed)
    event = RuntimeEvent.input_claimed(
        session_id,
        str(turn_id),
        claimed.message_id,
        claimed.input_ids,
        claimed.client_input_ids,
    )
    event.sequence = stream_offset
    return RoundStarted(claimed, events=(event,))


async def append_turn_message(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    role: str,
    content: Any,
    phase: str | None,
    provider: str | None,
    model: str | None,
    stream_offset: int | None = None,
    context_window: dict[str, Any] | None = None,
) -> UUID:
    """本回合的一步（assistant 消息、Stop hook 要求续跑的 user 消息），同一次写推进阶段，返回消息 ID。"""
    return await SessionService(db).append_turn_message(
        session_id,
        turn_id,
        role,
        content,
        phase=phase,
        provider=provider,
        model=model,
        stream_offset=stream_offset,
        context_window=context_window,
    )


async def save_turn_snapshot(
    db: AsyncSession,
    session_id: UUID,
    base_snapshot_id: UUID | None,
    messages: list[dict[str, Any]],
    summary: str,
    through_message_id: UUID,
) -> bool:
    """压缩快照的条件写回（§12）：会话最新快照仍是读上下文时的基线才写，返回是否写入。"""
    snapshot_id = await SessionService(db).save_compact_snapshot_if_current(
        session_id, base_snapshot_id, messages, summary, through_message_id
    )
    return snapshot_id is not None


async def suspend_turn(db: AsyncSession, request: SuspendRequest) -> SuspendedInteraction:
    """挂起等人（§11.1）：账本记 awaiting_interaction（唯一键已占），暂停点与交互请求，会话与轮次进入
    awaiting_interaction；交互请求事件随返回值交回，提交之后发出。"""
    target = request.call.tool_call
    record_id = await ToolService(db).record_awaiting(request.call.ledger, target.arguments)
    continuation = deepcopy(request.continuation)
    for item in continuation["pending"]:
        item["tool_call_id"] = str(record_id) if item["tool_use_id"] == target.id else None
    payload = await _request_payload(db, request)
    create = InteractionRequestCreate(
        kind=request.kind,
        request_payload=payload,
        tool_call_id=record_id,
        tool_use_id=target.id,
    )
    interactions = InteractionService(db)
    if request.existing_suspension_id is None:
        suspension, created = await interactions.create_suspension_with_request(
            request.session_id,
            request.turn_id,
            continuation,
            {"mode": "sequential"},
            create,
        )
    else:
        suspension, created = await interactions.continue_suspension_with_request(
            request.existing_suspension_id,
            continuation,
            create,
        )
    await SessionService(db).suspend_turn(request.session_id, request.turn_id)
    return SuspendedInteraction(
        session_id=request.session_id,
        suspension_id=suspension.id,
        request_id=created.id,
        kind=cast(InteractionKind, created.kind),
        request_payload=dict(created.request_payload),
        schema_version=created.schema_version,
        tool_use_id=target.id,
    )


async def _request_payload(db: AsyncSession, request: SuspendRequest) -> dict[str, Any]:
    target = request.call.tool_call
    if request.kind == "tool_approval":
        tool: dict[str, Any] = {
            "id": target.id,
            "name": target.tool_name,
            "input": target.arguments,
        }
        # 作用域工具（MCP）带来源供前端标注；审批响应的请求路径只装配平台工具，
        # 没法按它的 schema 校验改过的入参，所以本期不允许审批时改参数。内置工具的载荷不变。
        if request.approval_source is not None:
            tool["source"] = request.approval_source
        return {
            "tool": tool,
            "reason": request.approval_reason,
            "allowed_decisions": ["allow_once", "always_allow", "deny"],
            "can_update_input": request.approval_source is None,
        }
    if request.kind == "user_question":
        return AskUserQuestionRequestPayload.model_validate(target.arguments).model_dump(
            mode="json",
            by_alias=True,
            exclude_none=True,
        )
    if request.kind == "enter_plan_mode":
        return {"message": "是否进入只读Plan Mode？"}
    if request.kind == "exit_plan_mode":
        plan = await PlanService(db).get_active_required(request.session_id)
        return {
            "plan_id": str(plan.id),
            "plan": plan.content,
            "plan_version": plan.version,
            "allowedPrompts": target.arguments.get("allowedPrompts", []),
        }
    raise ValueError(f"不支持的人工交互类型: {request.kind}")


async def publish_decided_result(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    tool_use_id: str,
    source: str | None,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """接着执行的运行在事件流里补发决定写下的结果（请求路径没有事件流的写入权）：事件随返回值交回，
    提交之后发出。"""
    result = await SessionService(db).stamp_turn_result(
        turn_id, tool_use_id, stream_offset=stream_offset
    )
    event = StreamEvent.tool_result(
        MAIN,
        session_id,
        ToolInfo(
            id=result.tool_call_id,
            name=result.tool_name,
            output=result.content,
            is_error=result.is_error,
            source=source,
        ),
    )
    event.sequence = stream_offset
    return (event,)


async def resume_turn_running(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    suspension_id: UUID,
) -> None:
    """决定之后的执行把挂起时那一批工具处理完：暂停点完结，阶段推进到 tools，接着跑主循环。"""
    await InteractionService(db).mark_suspension_resolved(suspension_id)
    await SessionService(db).finish_interaction_batch(turn_id)


async def complete_turn(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    completed_message_id: UUID,
    memory: MemoryProvider | None,
    memory_turn: TurnRef | None,
) -> TurnCompleted:
    """终态：回合完成、会话回到 idle，回合完成的记忆写入在同一事务里登记（§12，「回合完成与记忆入队同事务」）；
    有未消费输入时建后继回合，提示随返回值交回，提交之后交给调度器（§8.3）。

    memory 为 None 表示本回合不写记忆（队友消息触发的自动回合）。
    """
    wake = await SessionService(db).complete_turn(session_id, turn_id, completed_message_id)
    ticket = None
    if memory is not None and memory_turn is not None:
        ticket = await memory.on_turn_completed(db, memory_turn)
    return TurnCompleted(ticket, wake=wake)


async def abandon_turn(
    db: AsyncSession,
    session_id: UUID,
    turn_id: UUID,
    uncertain_tool_use_id: str,
) -> tuple[WakeHint, ...]:
    """终态：结果未知且不可重放，转需要人工处理（§6.3、P2）；有未消费输入时建后继回合。"""
    return await SessionService(db).abandon_turn(session_id, turn_id, uncertain_tool_use_id)


