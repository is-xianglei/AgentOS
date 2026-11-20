"""lead 回合的事务脚本（docs/short-transaction-design.md §6.2、§7.3、§8.2、§11.1、§12）。

执行体（runtime/lead.py 的 LeadExecution）不持有数据库会话，每个时点是一个带轮次围栏的工作单元：
轮次边界（认领用户发言与队友收件入史、阶段 → model）、assistant 消息（阶段 → tools / finalizing）、每个工具调用
（runtime/scripts/calls.py）、压缩快照的条件写回、挂起、完成、失败与需要人工处理；终态脚本在同一事务里认领
越过最后一个边界的输入建后继回合（§8.3）。模型调用、记忆选择器、压缩模型与 I/O 型工具都在事务之外。
调度器认领待执行与租约过期的回合经不属于任何执行的网关。
"""

from copy import deepcopy
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from core.events import ORCHESTRATOR_ACTOR, InteractionInfo, RuntimeEvent, StreamEvent, ToolInfo
from harness.app.memory_port import MemoryProvider
from harness.app.uow_port import Outcome
from harness.domain.memory import MemoryWriteTicket, TurnRef
from interaction.schemas import AskUserQuestionRequestPayload, InteractionRequestCreate
from interaction.service import InteractionService
from plan.service import PlanService
from runtime.scripts.calls import RunCall
from session.service import RoundInputs, SessionService, TurnClaims, TurnContext, TurnStart
from skill.service import SkillService
from task.service import TaskService
from tools.service import ToolService


@dataclass(frozen=True)
class SuspendedInteraction:
    """挂起提交之后发布给客户端的交互事件快照。"""

    session_id: int
    suspension_id: UUID
    request_id: UUID
    kind: str
    request_payload: dict[str, Any]
    schema_version: int

    def event(self) -> StreamEvent:
        return StreamEvent.interaction_request(
            ORCHESTRATOR_ACTOR,
            self.session_id,
            InteractionInfo(
                request_id=str(self.request_id),
                suspension_id=str(self.suspension_id),
                kind=self.kind,
                schema_version=self.schema_version,
                request_payload=self.request_payload,
            ),
        )


@dataclass(frozen=True)
class SuspendRequest:
    """一次挂起要写的全部内容（§11.1）：需要人工交互的调用（账本里记 awaiting_interaction）、冻结的续跑状态、
    交互类型，以及审批载荷里要展示的原因与工具来源（由动作层按本回合的策略全集算好）。

    existing_suspension_id 非空表示在同一暂停点上继续挂起（恢复执行时同一批里的下一项交互）。
    """

    session_id: int
    turn_id: UUID
    call: RunCall
    kind: str
    continuation: dict[str, Any]
    approval_reason: str
    approval_source: str | None
    existing_suspension_id: UUID | None


# ---------- 读脚本 ----------


def load_turn_start(db: Session, session_id: int, turn_id: UUID) -> TurnStart:
    return SessionService(db).turn_start(session_id, turn_id)


def load_turn_context(db: Session, turn_id: UUID, rendered_memories: str | None) -> TurnContext:
    """本轮上下文：本轮认领的输入带的 UserPromptSubmit 附加上下文按输入取出、追加在各自入史的消息之后（§8.1）。"""
    return SessionService(db).turn_context(turn_id, rendered_memories)


def read_task_snapshot(db: Session, session_id: int, reason: str) -> RuntimeEvent:
    """本会话全量任务的快照事件（首帧基线），读到的是已提交的数据。"""
    return TaskService(db).snapshot_event(session_id, reason)


def read_skill_catalog(db: Session, workspace_id: int, skill_ids: tuple[int, ...] | None) -> str:
    ids = list(skill_ids) if skill_ids is not None else None
    return SkillService(db).get_catalog(workspace_id, ids)


def read_active_plan(db: Session, session_id: int) -> str | None:
    """进行中的计划正文；不在 Plan Mode 时为 None。"""
    plan = PlanService(db).get_active(session_id)
    if plan is None:
        return None
    return plan.content


# ---------- 执行中的写脚本（带轮次围栏） ----------


def begin_turn_round(
    db: Session,
    session_id: int,
    turn_id: UUID,
    claim_team: bool,
    offset: int | None,
) -> Outcome[RoundInputs]:
    """轮次边界（§8.2）：认领未消费的用户发言与 lead 的队友收件（合计至多 20 条、2 万字）合并成一条 user 消息
    入史，阶段 → model，同一次提交；超出的留给下一个边界或终态脚本。极速模式只认领用户发言。

    offset 是调用方为 input_claimed 预留的 offset，记作这条消息的落库水位；认领到用户发言时交回带它的 input_claimed
    （P3：前端据此结束这些发言的「排队中」），只认领到队友收件或什么都没认领时不交回事件，调用方释放预留。
    """
    claimed = SessionService(db).claim_round_inputs(
        session_id, turn_id, team=claim_team, stream_offset=offset
    )
    if claimed.message_id is None or not claimed.input_ids:
        return Outcome(claimed)
    event = RuntimeEvent.input_claimed(
        session_id,
        str(turn_id),
        claimed.message_id,
        claimed.input_ids,
        claimed.client_input_ids,
    )
    event.sequence = offset
    return Outcome(claimed, events=(event,))


def append_turn_message(
    db: Session,
    session_id: int,
    turn_id: UUID,
    role: str,
    content: Any,
    phase: str | None,
    provider: str | None,
    model: str | None,
    offset: int | None,
) -> Outcome[int]:
    """本回合的一步（assistant 消息、Stop hook 要求续跑的 user 消息），同一次写推进阶段，返回消息 ID。"""
    message_id = SessionService(db).append_turn_message(
        session_id,
        turn_id,
        role,
        content,
        phase=phase,
        provider=provider,
        model=model,
        stream_offset=offset,
    )
    return Outcome(message_id)


def save_turn_snapshot(
    db: Session,
    session_id: int,
    base_snapshot_id: int | None,
    messages: list[dict[str, Any]],
    summary: str,
    through_message_id: int,
) -> Outcome[bool]:
    """压缩快照的条件写回（§12）：会话最新快照仍是读上下文时的基线才写，返回是否写入。"""
    saved = SessionService(db).save_compact_snapshot_if_current(
        session_id, base_snapshot_id, messages, summary, through_message_id
    )
    return Outcome(saved)


def suspend_turn(db: Session, request: SuspendRequest) -> Outcome[SuspendedInteraction]:
    """挂起等人（§11.1）：账本记 awaiting_interaction（唯一键已占），暂停点与交互请求，会话与轮次进入
    awaiting_interaction；交互请求事件随提交之后发出。"""
    target = request.call.tool_call
    record_id = ToolService(db).record_awaiting(request.call.ledger, target.arguments)
    continuation = deepcopy(request.continuation)
    for item in continuation["pending"]:
        item["tool_call_id"] = record_id if item["tool_use_id"] == target.id else None
    payload = _request_payload(db, request)
    create = InteractionRequestCreate(
        kind=request.kind,
        request_payload=payload,
        tool_call_id=record_id,
        tool_use_id=target.id,
    )
    interactions = InteractionService(db)
    if request.existing_suspension_id is None:
        suspension, created = interactions.create_suspension_with_request(
            request.session_id,
            request.turn_id,
            continuation,
            {"mode": "sequential"},
            create,
        )
    else:
        suspension, created = interactions.continue_suspension_with_request(
            request.existing_suspension_id,
            continuation,
            create,
        )
    SessionService(db).suspend_turn(request.session_id, request.turn_id)
    interaction = SuspendedInteraction(
        session_id=request.session_id,
        suspension_id=suspension.id,
        request_id=created.id,
        kind=created.kind,
        request_payload=dict(created.request_payload),
        schema_version=created.schema_version,
    )
    return Outcome(interaction, events=(interaction.event(),))


def _request_payload(db: Session, request: SuspendRequest) -> dict[str, Any]:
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
        plan = PlanService(db).get_active_required(request.session_id)
        return {
            "plan_id": str(plan.id),
            "plan": plan.content,
            "plan_version": plan.version,
            "allowedPrompts": target.arguments.get("allowedPrompts", []),
        }
    raise ValueError(f"不支持的人工交互类型: {request.kind}")


def publish_decided_result(
    db: Session,
    session_id: int,
    turn_id: UUID,
    tool_use_id: str,
    source: str | None,
    offset: int | None,
) -> Outcome[None]:
    """接着执行的运行在事件流里补发决定写下的结果（请求路径没有事件流的写入权）：结果行记下这次 tool_result 的
    offset 作为落库水位（§13.2），事件带着它随提交发出。"""
    result = SessionService(db).stamp_turn_result(turn_id, tool_use_id, offset)
    event = StreamEvent.tool_result(
        ORCHESTRATOR_ACTOR,
        session_id,
        ToolInfo(
            id=result.tool_call_id,
            name=result.tool_name,
            output=result.content,
            is_error=result.is_error,
            source=source,
        ),
    )
    event.sequence = offset
    return Outcome(None, events=(event,))


def resume_turn_running(
    db: Session,
    session_id: int,
    turn_id: UUID,
    suspension_id: UUID,
) -> Outcome[None]:
    """决定之后的执行把挂起时那一批工具处理完：暂停点完结，阶段推进到 tools，接着跑主循环。"""
    InteractionService(db).mark_suspension_resolved(suspension_id)
    SessionService(db).finish_interaction_batch(turn_id)
    return Outcome(None)


def complete_turn(
    db: Session,
    session_id: int,
    turn_id: UUID,
    completed_message_id: int,
    memory: MemoryProvider | None,
    memory_turn: TurnRef | None,
) -> Outcome[MemoryWriteTicket | None]:
    """终态：回合完成、会话回到 idle，回合完成的记忆写入在同一事务里登记（§12，「回合完成与记忆入队同事务」）；
    有未消费输入时建后继回合，提示随提交交给调度器（§8.3）。

    memory 为 None 表示本回合不写记忆（极速模式、队友消息触发的自动回合）。
    """
    wake = SessionService(db).complete_turn(session_id, turn_id, completed_message_id)
    ticket = None
    if memory is not None and memory_turn is not None:
        ticket = memory.on_turn_completed(db, memory_turn)
    return Outcome(ticket, wake=wake)


def fail_turn(db: Session, session_id: int, turn_id: UUID) -> Outcome[None]:
    """终态：回合失败，已落库的部分保留，悬空调用补配对结果，会话 failed；有未消费输入时建后继回合。"""
    return Outcome(None, wake=SessionService(db).fail_turn(session_id, turn_id))


def abandon_turn(
    db: Session,
    session_id: int,
    turn_id: UUID,
    uncertain_tool_use_id: str,
) -> Outcome[None]:
    """终态：结果未知且不可重放，转需要人工处理（§6.3、P2）；有未消费输入时建后继回合。"""
    wake = SessionService(db).abandon_turn(session_id, turn_id, uncertain_tool_use_id)
    return Outcome(None, wake=wake)


# ---------- 调度器认领（不属于任何执行的网关） ----------


def claim_turns(
    db: Session,
    owners: tuple[str, ...],
    lease_seconds: float,
    max_attempts: int,
) -> TurnClaims:
    return SessionService(db).claim_turns(owners, lease_seconds, max_attempts)
