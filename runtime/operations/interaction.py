"""人工交互的决定、取消与恢复读取，复用当前请求或运行持有的 AsyncSession。"""

from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.events import MAIN, BusEvent, RuntimeEvent, StreamEvent
from core.wake import WakeHint
from harness.app.tool_set import ToolSet
from harness.domain.messages import ToolCall, ToolResult
from harness.domain.prompts.interaction import (
    format_finish_plan_interview,
    format_question_answers,
    format_question_discussion,
)
from harness.domain.prompts.plan_mode import ENTER_PLAN_MODE_RESULT
from harness.domain.prompts.runs import CANCELLED_TOOL_OUTPUT
from harness.domain.tool import ToolOutput
from interaction.models import InteractionRequestRecord, RuntimeSuspensionRecord
from interaction.service import InteractionService
from permission.service import PermissionService
from plan.service import PlanService
from session.models import TURN_ACTIVE_STATUSES, SessionRecord, SessionTurnRecord
from session.service import SessionService, TurnTermination
from tools.models import ToolCallRecord
from tools.service import ToolService

# continuation 里冻结路由快照的键：{tool_use_id: 路由快照}，只在待执行调用里有作用域工具时出现。
# 目前只有 MCP 工具冻结快照，值是 McpToolRef 的字典形状。
ROUTES_KEY = "mcp_refs"


@dataclass(frozen=True)
class _WaitEnd:
    """等人的回合不再续跑的入口差异：目标调用（及暂停点里其余等待中的调用）配对的结果，与轮次的终态原因。"""

    tool_result: str
    end_reason: str


_QUESTION_CANCELLED = _WaitEnd("用户取消了问题交互。", "interaction_cancelled")
_SUSPENSION_CANCELLED = _WaitEnd("用户取消了运行暂停点。", "interaction_cancelled")
# 停止按钮（P1，2026-11-20 拍板）：配对文案与终态原因和停止执行中的回合一致。
_TURN_STOPPED = _WaitEnd(CANCELLED_TOOL_OUTPUT, "user_cancelled")


@dataclass(frozen=True)
class DecisionInput:
    """一次提交的决定：会话、请求、响应载荷与可信的用户、工作区；tools 是平台工具集（审批时改参数按它的 schema
    校验，作用域工具不允许改参数）。"""

    session_id: UUID
    request_id: UUID
    kind: str
    response_payload: dict[str, Any]
    user_id: UUID
    workspace_id: UUID
    tools: ToolSet


@dataclass(frozen=True)
class Decided:
    """决定的结果：replay 表示同一决定的重放（什么都没改，跟随方按现状订阅）；termination 非空表示提问被取消、
    回合已中断，调用方提交后按序补写它的 closing（会话快照与 turn_end）再补写 run_end；
    wake 是提交后要交给调度器的唤醒提示。"""

    turn_id: UUID
    session_id: UUID
    replay: bool = False
    termination: TurnTermination | None = None
    wake: tuple[WakeHint, ...] = ()


@dataclass(frozen=True)
class SuspensionView:
    """取消之后的暂停点（客户端可见的元数据）。"""

    id: UUID
    session_id: UUID
    turn_id: UUID
    status: str
    version: int
    resolved_at: datetime | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def of(cls, record: RuntimeSuspensionRecord) -> SuspensionView:
        return cls(
            id=record.id,
            session_id=record.session_id,
            turn_id=record.turn_id,
            status=record.status,
            version=record.version,
            resolved_at=record.resolved_at,
            created_at=record.created_at,
            updated_at=record.updated_at,
        )


@dataclass(frozen=True)
class CancelledInteraction:
    """交互取消的结果：暂停点、轮次终态（含 run_end 之前的收尾事件）与被取消的请求类型。"""

    suspension: SuspensionView
    termination: TurnTermination
    kinds: tuple[str, ...]


@dataclass(frozen=True)
class ApprovedCall:
    """已批准、待执行的目标调用（入参已按审批修改）；always_allow_scope 非空表示用户选了「始终允许」
    （session / global），执行体核对路由快照之后才写权限规则。"""

    call: ToolCall
    always_allow_scope: Literal["session", "global"] | None


@dataclass(frozen=True)
class InteractionBatch:
    """已决定的暂停点冻结的续跑状态：挂起时那一批调用（原顺序）、挂起前已完成的调用、已批准的目标调用、
    工具预算与路由快照。"""

    suspension_id: UUID
    assistant_message_id: UUID
    tool_calls: tuple[ToolCall, ...]
    done_ids: tuple[str, ...]
    approved: ApprovedCall | None
    budget_state: dict[str, Any] | None
    expected_routes: dict[str, Any]


# ---------- 读取操作 ----------


async def interaction_turn(db: AsyncSession, session_id: UUID, request_id: UUID) -> UUID:
    """交互请求所属的轮次（请求不属于该会话时按不存在处理）。"""
    request = await InteractionService(db).get_request_required(
        request_id, session_id=session_id
    )
    return request.turn_id


async def load_interaction_batch(db: AsyncSession, turn_id: UUID) -> InteractionBatch | None:
    """轮次已决定、还没执行完的暂停点（resuming）冻结的续跑状态；没有时返回 None。

    目标调用（本批第一项）在账本里仍是 awaiting_interaction 说明用户批准了它（拒绝、回答与 Plan Mode 进出已由
    决定操作写了结果），入参取 continuation 里审批后的值。
    """
    suspension = await InteractionService(db).resuming_suspension(turn_id)
    if suspension is None:
        return None
    continuation = suspension.continuation_payload
    items = continuation.get("pending", [])
    if not items:
        raise AgentException.message("运行暂停点缺少待处理工具", {"suspension_id": str(suspension.id)})
    try:
        assistant_message_id = UUID(continuation["assistant_message_id"])
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise AgentException.message("运行暂停点缺少关联的助手消息") from exc
    tool_calls = tuple(
        ToolCall(
            id=item["tool_use_id"],
            tool_name=item["tool_name"],
            arguments=item.get("input") or {},
        )
        for item in items
    )
    approved: ApprovedCall | None = None
    record = await _record(db, items[0].get("tool_call_id"))
    if record is not None and record.status == "awaiting_interaction":
        request = _decided_request(suspension, record.id)
        payload = request.response_payload or {}
        scope = None
        if payload.get("decision") == "always_allow":
            scope = payload.get("always_scope", "session")
        approved = ApprovedCall(call=tool_calls[0], always_allow_scope=scope)
    return InteractionBatch(
        suspension_id=suspension.id,
        assistant_message_id=assistant_message_id,
        tool_calls=tool_calls,
        done_ids=tuple(continuation.get("done_tool_use_ids", [])),
        approved=approved,
        budget_state=continuation.get("tool_budget"),
        expected_routes=dict(continuation.get(ROUTES_KEY) or {}),
    )


async def _record(db: AsyncSession, record_id: UUID | str | None) -> ToolCallRecord | None:
    if record_id is None:
        return None
    if isinstance(record_id, str):
        try:
            record_id = UUID(record_id)
        except ValueError as exc:
            raise AgentException.message("运行暂停点的工具调用记录ID无效") from exc
    return await ToolService(db).get_call(record_id)


def _decided_request(
    suspension: RuntimeSuspensionRecord, record_id: UUID
) -> InteractionRequestRecord:
    """暂停点里批准了这条调用记录的那项请求（同一暂停点上可能先后挂起过几次，取最后一次）。"""
    for request in sorted(suspension.requests, key=lambda item: item.sequence, reverse=True):
        if request.tool_call_id == record_id and request.status == "resolved":
            if request.kind != "tool_approval":
                break
            return request
    raise AgentException.message(
        "已决定的人工交互缺少批准记录", {"suspension_id": str(suspension.id)}
    )


# ---------- 写入操作（请求路径，不代表任何运行：不带围栏，按上面的加锁顺序自行加锁） ----------


async def decide_interaction(db: AsyncSession, decision: DecisionInput) -> Decided:
    """记录用户的决定（§11.2）：轮次行（FOR NO KEY UPDATE；提问被取消要写终态，FOR UPDATE）→ 暂停点行 →
    请求 CAS（pending → resolved，0 行即已被决定：相同响应按重放返回现状，不同响应 409）→ 目标调用的结果 →
    轮次回到待认领、会话回到执行中，唤醒提示随返回值交回，提交后交给调度器。"""
    interactions = InteractionService(db)
    sessions = SessionService(db)
    request = await interactions.get_request_required(decision.request_id, session_id=decision.session_id)
    if request.kind != decision.kind:
        raise AgentException.message(
            "人工交互响应类型与待处理请求不匹配",
            {"expected_kind": request.kind, "actual_kind": decision.kind},
        )
    cancel = request.kind == "user_question" and (
        decision.response_payload.get("decision") == "cancel"
    )
    turn = await sessions.lock_interaction_turn(
        request.turn_id,
        decision.session_id,
        decision.user_id,
        decision.workspace_id,
        terminal=cancel,
    )
    suspension = await interactions.lock_suspension_required(
        request.suspension_id, session_id=decision.session_id
    )
    normalized = await normalize_decision(db, request, decision)
    if not await interactions.decide(request, suspension, normalized, decision.user_id):
        return Decided(turn.id, decision.session_id, replay=True)
    if cancel:
        cancelled = await _cancel(db, turn, suspension.id, _QUESTION_CANCELLED, decision.user_id)
        decided = Decided(
            turn.id, decision.session_id, termination=cancelled.termination
        )
        return replace(decided, wake=cancelled.termination.wake)
    target, record = await _target(db, request, suspension)
    await _apply(db, turn, suspension, request, target, record, normalized, decision.user_id)
    wake = await sessions.queue_decided_turn(turn)
    return Decided(turn.id, decision.session_id, wake=wake)


async def cancel_interaction(
    db: AsyncSession,
    session_id: UUID,
    suspension_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> CancelledInteraction:
    """取消等人的暂停点（§11.3）：轮次行（FOR UPDATE）→ 暂停点行与请求 → 目标调用配对「用户取消」、账本 rejected，
    本批其余悬空调用补「已取消」→ 轮次 interrupted（interaction_cancelled）、会话 idle，有排队的发言时建后继回合；
    已经决定的交互不能再取消（409，用轮次取消接口停止执行），回合已结束的 409。
    收尾事件与唤醒提示随结果交回，提交后由本进程处理。"""
    found = await InteractionService(db).get_suspension_required(suspension_id, session_id=session_id)
    turn = await SessionService(db).lock_interaction_turn(
        found.turn_id, session_id, user_id, workspace_id, terminal=True, cancel=True
    )
    _require_waiting(turn)
    cancelled = await _cancel(db, turn, suspension_id, _SUSPENSION_CANCELLED, user_id)
    return CancelledInteraction(
        suspension=SuspensionView.of(cancelled.suspension),
        termination=cancelled.termination,
        kinds=tuple(request.kind for request in cancelled.requests),
    )


async def stop_waiting_turn(db: AsyncSession, turn: SessionTurnRecord) -> TurnTermination:
    """停止按钮停掉等人的回合（P1，2026-11-20 拍板）：轮次取消脚本已锁住轮次行（FOR UPDATE）、看到它在等人。
    与暂停点取消同一条收尾（_cancel）：暂停点与待处理的请求取消，等待中的调用配对「已取消」、账本 rejected，
    轮次 interrupted（user_cancelled），有排队的发言时建后继回合，补写会话快照、turn_end 与 run_end。
    回应者记回合的发起人：停止接口只有会话创建者能调，回合的发起人就是会话创建者（建回合时取会话的 user_id）。"""
    suspension = await InteractionService(db).waiting_suspension(turn.id)
    cancelled = await _cancel(db, turn, suspension.id, _TURN_STOPPED, turn.user_id)
    return cancelled.termination


def _require_waiting(turn: SessionTurnRecord) -> None:
    """交互取消只对等人的回合有效：已决定的（待认领或执行中）停止要走轮次取消接口，回合已结束的没有可取消的；
    都是客户端看到的状态已过时，409，什么都不改（与用户操作能撞上的冲突一律 4xx 的原则一致）。"""
    if turn.status == "awaiting_interaction":
        return
    details = {"turn_id": str(turn.id), "turn_status": turn.status}
    if turn.status in TURN_ACTIVE_STATUSES:
        raise AgentException.message(
            "人工交互已经决定，不能再取消；要停止本轮执行，请使用轮次取消接口",
            details,
            status_code=409,
        )
    raise AgentException.message("人工交互所在的轮次已经结束", details, status_code=409)


async def grant_always_allow(
    db: AsyncSession,
    session_id: UUID,
    workspace_id: UUID,
    tool_name: str,
    scope: Literal["session", "global"],
) -> None:
    """用户批准时选了「始终允许」：执行体核对路由快照没变之后、执行这次调用之前写权限规则（会话级或工作区全局）。"""
    await PermissionService(db).add_always_allow(
        session_id, tool_name, scope, workspace_id=workspace_id
    )


# ---------- 决定的规范化与落库 ----------


async def normalize_decision(
    db: AsyncSession, request: InteractionRequestRecord, decision: DecisionInput
) -> dict[str, Any]:
    """响应落库前的校验与规范化，结果用于落库与幂等比对。

    工具审批先按已保存的请求载荷判断（不是看工具名前缀）：载荷声明不能改参数（MCP 工具）却带了 updated_input 时
    422；写入「始终允许」时要求对应作用域的规则权限，其余成员 403；
    内置工具的 updated_input 按平台工具的 schema 规范化。之后按请求类型校验响应结构。
    """
    payload = decision.response_payload
    if request.kind == "tool_approval":
        payload = await _normalize_approval(db, request, decision)
    return InteractionService(db).normalize_response(request, payload)


async def _normalize_approval(
    db: AsyncSession, request: InteractionRequestRecord, decision: DecisionInput
) -> dict[str, Any]:
    payload = decision.response_payload
    has_updated_input = payload.get("updated_input") is not None
    if payload.get("decision") == "always_allow":
        permission = Permission.TOOL_RULE_SESSION
        if payload.get("always_scope") == "global":
            permission = Permission.TOOL_RULE_MANAGE
        await AuthorizationService(db).require(decision.workspace_id, decision.user_id, permission)
    if not has_updated_input:
        return payload
    tool = request.request_payload.get("tool") or {}
    tool_name = tool.get("name")
    if not isinstance(tool_name, str):
        raise AgentException.message("工具审批请求缺少有效工具名")
    if request.request_payload.get("can_update_input") is False:
        raise AgentException.message(
            "该工具不支持在审批时修改参数", {"tool_name": tool_name}, status_code=422
        )
    normalized = dict(payload)
    normalized["updated_input"] = decision.tools.validate_input(tool_name, payload["updated_input"])
    return normalized


async def _target(
    db: AsyncSession,
    request: InteractionRequestRecord,
    suspension: RuntimeSuspensionRecord,
) -> tuple[ToolCall, ToolCallRecord]:
    """本次决定的目标调用（本批第一项）与它在账本里等待中的记录。"""
    items = suspension.continuation_payload.get("pending", [])
    if not items:
        raise AgentException.message("运行暂停点缺少待处理工具")
    item = items[0]
    target = ToolCall(
        id=item["tool_use_id"], tool_name=item["tool_name"], arguments=item.get("input") or {}
    )
    record = await _record(db, item.get("tool_call_id"))
    if record is None or request.tool_call_id != record.id or request.tool_use_id != target.id:
        raise AgentException.message("人工交互与工具调用记录不匹配")
    if record.status != "awaiting_interaction":
        raise AgentException.message(
            "人工交互关联的工具调用已不在等待中", {"status": record.status}
        )
    return target, record


async def _apply(
    db: AsyncSession,
    turn: SessionTurnRecord,
    suspension: RuntimeSuspensionRecord,
    request: InteractionRequestRecord,
    target: ToolCall,
    record: ToolCallRecord,
    response: dict[str, Any],
    user_id: UUID,
) -> None:
    """把决定翻译成目标调用的结果与副作用（计划）；批准只把审批后的入参记进续跑状态，不执行工具。"""
    decision = response["decision"]
    if request.kind == "tool_approval":
        if decision == "deny":
            message = response.get("message") or "用户拒绝执行该工具调用。"
            await _settle(db, turn, target, record, ToolOutput.error(message))
            return
        updated_input = response.get("updated_input")
        if updated_input is not None:
            continuation = dict(suspension.continuation_payload)
            items = [dict(item) for item in continuation["pending"]]
            items[0]["input"] = updated_input
            continuation["pending"] = items
            await InteractionService(db).update_continuation(suspension, continuation)
        return
    if request.kind == "user_question":
        await _settle(db, turn, target, record, await _question_output(db, turn, request, response))
        return
    if request.kind == "enter_plan_mode":
        if decision == "approve":
            await PlanService(db).enter(turn.session_id, turn.id)
            output = ToolOutput.ok(ENTER_PLAN_MODE_RESULT)
        else:
            text = "用户拒绝进入Plan Mode。"
            if response.get("feedback"):
                text = f"{text}\n\n用户反馈：{response['feedback']}"
            output = ToolOutput.error(text)
        await _settle(db, turn, target, record, output)
        return
    if request.kind == "exit_plan_mode":
        await _settle(db, turn, target, record, await _exit_plan_output(db, turn, request, response, user_id))
        return
    raise AgentException.message("不支持的人工交互类型")


async def _question_output(
    db: AsyncSession,
    turn: SessionTurnRecord,
    request: InteractionRequestRecord,
    response: dict[str, Any],
) -> ToolOutput:
    decision = response["decision"]
    answers = response.get("answers") or {}
    if decision == "submit":
        text = format_question_answers(
            request.request_payload, answers, response.get("annotations") or {}
        )
        return ToolOutput.ok(text)
    if decision == "discuss":
        text = format_question_discussion(request.request_payload, answers, response.get("message"))
        return ToolOutput.error(text)
    if await PlanService(db).get_active(turn.session_id) is None:
        return ToolOutput.error("只有Plan Mode中的规划访谈可以使用finish_plan_interview。")
    text = format_finish_plan_interview(request.request_payload, answers, response.get("message"))
    return ToolOutput.error(text)


async def _exit_plan_output(
    db: AsyncSession,
    turn: SessionTurnRecord,
    request: InteractionRequestRecord,
    response: dict[str, Any],
    user_id: UUID,
) -> ToolOutput:
    edited_plan = response.get("edited_plan")
    feedback = response.get("feedback")
    plans = PlanService(db)
    if response["decision"] == "approve":
        allowed_prompts = request.request_payload.get("allowedPrompts") or []
        plan = await plans.approve_exit(
            turn.session_id, turn.id, user_id, allowed_prompts, feedback, edited_plan
        )
        text = f"用户已批准以下计划并退出Plan Mode：\n\n{plan.content}"
        if feedback:
            text = f"{text}\n\n用户反馈：{feedback}"
        if allowed_prompts:
            text = f"{text}\n\nallowedPrompts仅作为计划声明保存，不会绕过现有工具权限规则。"
        return ToolOutput.ok(text)
    plan = await plans.reject_exit(turn.session_id, feedback, edited_plan)
    text = "用户暂未批准计划，Plan Mode保持启用。"
    if feedback:
        text = f"{text}\n\n用户反馈：{feedback}"
    return ToolOutput.error(f"{text}\n\n当前计划：\n{plan.content}")


async def _settle(
    db: AsyncSession,
    turn: SessionTurnRecord,
    tool_call: ToolCall,
    record: ToolCallRecord,
    output: ToolOutput,
) -> None:
    """不经执行的结果：等待中的记录按 CAS 收尾（出错的记 rejected），结果行写进本回合；事件由接着执行的
    执行体发出（请求路径没有事件流的写入权）。"""
    await ToolService(db).settle_awaiting(record.id, output)
    result = ToolResult(
        tool_call_id=tool_call.id,
        tool_name=tool_call.tool_name,
        arguments=tool_call.arguments,
        content=output.text,
        is_error=output.is_error,
    )
    await SessionService(db).add_message(turn.session_id, "tool", result.to_content(), turn_id=turn.id)


@dataclass(frozen=True)
class _Cancelled:
    """等人的回合被中断的结果：轮次终态（含后继回合与 run_end 之前补写的收尾事件）、取消后的暂停点与请求。"""

    termination: TurnTermination
    suspension: RuntimeSuspensionRecord
    requests: list[Any]


def _closing_events(session: SessionRecord, status: str) -> tuple[BusEvent, ...]:
    """等人的回合不再续跑：补发会话快照（status 是派生的运行态）与 turn_end，前端据此离开等待交互状态。
    提问被取消原本就有（P3 事件契约只增不改）；暂停点取消与停止按钮走同一条收尾，一并补发。"""
    return (
        RuntimeEvent.session_ready(session.id, session.title, status),
        StreamEvent.turn_end(MAIN, session.id, "user_cancelled", None),
    )


async def _cancel(
    db: AsyncSession,
    turn: SessionTurnRecord,
    suspension_id: UUID,
    why: _WaitEnd,
    user_id: UUID,
) -> _Cancelled:
    """等人的回合不再续跑的唯一收尾：取消暂停点与待处理的请求（回应者 user_id），等待中的调用配对 why 的结果，
    轮次按 why 的终态原因中断，收尾事件随终态一并交回。调用方已锁住轮次行。"""
    sessions = SessionService(db)
    suspension, requests = await InteractionService(db).cancel_suspension(
        suspension_id, user_id, session_id=turn.session_id
    )
    for request in requests:
        if request.tool_call_id is None:
            continue
        record = await _record(db, request.tool_call_id)
        if record is None or record.session_id != turn.session_id:
            raise AgentException.message("人工交互关联的工具调用不存在")
        if record.status == "awaiting_interaction":
            if request.tool_use_id is None:
                raise AgentException.message("人工交互请求缺少工具调用ID")
            call = ToolCall(
                id=request.tool_use_id,
                tool_name=record.tool_name,
                arguments=dict(record.input_args),
            )
            await _settle(db, turn, call, record, ToolOutput.error(why.tool_result))
        elif record.status not in {"succeeded", "failed", "rejected"}:
            raise AgentException.message(
                "人工交互关联的工具调用状态无效",
                {"tool_call_id": record.id, "status": record.status},
            )
    successor = await sessions.cancel_interaction_turn(turn.id, why.end_reason)
    session = await sessions.get_required(turn.session_id)
    closing = _closing_events(session, await sessions.status_of(session))
    termination = await sessions.release_turn_for_detached_end(
        session, turn, successor_turn_id=successor, closing=closing
    )
    return _Cancelled(termination, suspension, requests)
