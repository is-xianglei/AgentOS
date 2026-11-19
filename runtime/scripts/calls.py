"""工具调用的落库脚本：工具效果账本与结果行（docs/short-transaction-design.md §7.3、§7.4）。

lead、子代理、队友共用：意图（running，带账本键）→ 事务外执行 → 结果（账本终态 + 结果行）各是一次写；
事务型工具的意图、业务写入、账本终态与结果行同一次提交，有结果即已生效。结果行写进哪张消息表由
ResultTarget 决定（lead 写 session_messages，队友写 team_member_messages，子代理的历史只在内存里、不写），
差异只在这里。账本写一律带键：新调用撞键即不执行，已有记录按状态与执行次数 CAS。
结果行与它的 tool_result 事件由同一个脚本给出：offset 是调用方为这个事件预留的 offset，记作结果行的落库水位，
事件带着它随提交发出，水位因此覆盖这条结果（§13.2）；没有结果行（子代理）就没有事件，由执行者自己发出。
"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy.orm import Session

from core.events import ORCHESTRATOR_ACTOR, Actor, BusEvent, StreamEvent, ToolInfo
from harness.app.uow_port import Outcome
from harness.domain.messages import ToolCall, ToolResult
from harness.domain.tool import ToolContext, ToolOutput, TransactionalTool
from session.service import SessionService
from team.service import TeamService
from tools.service import LedgerCall, LedgerEntry, LedgerTicket, ToolService


@dataclass(frozen=True)
class TurnResults:
    """lead 的结果行写进本回合的会话消息，tool_result 以主循环的身份发出。"""

    session_id: int
    turn_id: UUID

    @property
    def actor(self) -> Actor:
        return ORCHESTRATOR_ACTOR


@dataclass(frozen=True)
class MemberResults:
    """队友的结果行写进成员历史（记本次激活），tool_result 以这个队友的身份发出。"""

    member_id: int
    activation_id: UUID
    actor: Actor


type ResultTarget = TurnResults | MemberResults


@dataclass(frozen=True)
class RunCall:
    """一次工具调用的落库身份：账本身份、审核后的调用（结果行用它的 ID、工具名与入参）与结果行去处。

    target 为 None 表示调用方的历史不落库（子代理），只记账本。
    """

    ledger: LedgerCall
    tool_call: ToolCall
    target: ResultTarget | None

    def result_content(self, output: ToolOutput) -> dict[str, Any]:
        return ToolResult(
            tool_call_id=self.tool_call.id,
            tool_name=self.tool_call.tool_name,
            arguments=self.tool_call.arguments,
            content=output.text,
            is_error=output.is_error,
        ).to_content()


def result_events(call: RunCall, output: ToolOutput, offset: int | None) -> tuple[BusEvent, ...]:
    """结果行的 tool_result 事件，带为它预留的 offset；没有结果行（子代理）时没有事件。"""
    target = call.target
    if target is None:
        return ()
    event = StreamEvent.tool_result(
        target.actor,
        call.ledger.session_id,
        ToolInfo(
            id=call.tool_call.id,
            name=call.tool_call.tool_name,
            output=output.text,
            is_error=output.is_error,
            source=call.ledger.source,
        ),
    )
    event.sequence = offset
    return (event,)


def _append_result(
    db: Session, call: RunCall, output: ToolOutput, offset: int | None
) -> tuple[BusEvent, ...]:
    """写结果行，交回它的 tool_result 事件：offset 是为这个事件预留的 offset，同时记作结果行的落库水位。"""
    target = call.target
    if target is None:
        return ()
    content = call.result_content(output)
    if isinstance(target, TurnResults):
        SessionService(db).add_message(
            target.session_id, "tool", content, turn_id=target.turn_id, stream_offset=offset
        )
    else:
        TeamService(db).append_history(
            target.member_id, target.activation_id, (("tool", content),), stream_offset=offset
        )
    return result_events(call, output, offset)


# ---------- 读脚本 ----------


def read_ledger(
    db: Session,
    run_id: UUID,
    caller_key: str,
    tool_use_ids: tuple[str, ...],
) -> dict[str, LedgerEntry]:
    """本发起方在本运行里这些调用的已有记录（续跑、恢复时据此决定）。"""
    return ToolService(db).ledger_entries(run_id, caller_key, tool_use_ids)


# ---------- 写脚本（调用方带上本运行的围栏） ----------


def record_call_result(
    db: Session,
    call: RunCall,
    output: ToolOutput,
    offset: int | None,
) -> Outcome[None]:
    """没有经工具网关的调用（被审核拒绝、预算耗尽、路由已变、交互的合成结果）：只写结果行。"""
    return Outcome(None, events=_append_result(db, call, output, offset))


def reject_call(
    db: Session,
    call: RunCall,
    input_args: dict[str, Any],
    message: str,
    offset: int | None,
) -> Outcome[None]:
    """能力拒绝或 PreToolUse 拦截：一条失败的记录，拦截理由作为结果行（回给模型的是 ok 文本）。"""
    ToolService(db).record_rejected(call.ledger, input_args, message)
    return Outcome(None, events=_append_result(db, call, ToolOutput.ok(message), offset))


def start_call(
    db: Session,
    call: RunCall,
    input_args: dict[str, Any],
    existing: LedgerEntry | None,
) -> Outcome[LedgerTicket]:
    """I/O 型工具的意图：新调用 INSERT（撞键不执行），已有记录（审批后执行、safe 重放）CAS 加一次执行。"""
    service = ToolService(db)
    if existing is None:
        return Outcome(service.record_intent(call.ledger, input_args))
    return Outcome(service.resume_intent(existing, input_args))


def finish_call(
    db: Session,
    call: RunCall,
    ticket: LedgerTicket,
    output: ToolOutput,
    offset: int | None,
) -> Outcome[None]:
    """I/O 型工具执行完毕：账本终态与结果行同一次提交。"""
    ToolService(db).finish_intent(ticket, output)
    return Outcome(None, events=_append_result(db, call, output, offset))


def fail_call(
    db: Session,
    call: RunCall,
    input_args: dict[str, Any],
    message: str,
    ticket: LedgerTicket | None,
    existing: LedgerEntry | None,
    offset: int | None,
) -> Outcome[None]:
    """执行抛错：账本记失败，错误作为结果行。

    ticket 为空表示事务型工具的写入随它的工作单元回滚了：新调用另记一笔失败，审批后执行的把等待中的记录收尾。
    """
    service = ToolService(db)
    if ticket is None and existing is not None:
        ticket = service.resume_intent(existing, input_args)
    if ticket is None:
        service.record_rejected(call.ledger, input_args, message)
    else:
        service.fail_intent(ticket, message)
    return Outcome(None, events=_append_result(db, call, ToolOutput.error(message), offset))


def settle_call(
    db: Session,
    call: RunCall,
    input_args: dict[str, Any],
    output: ToolOutput,
    offset: int | None,
) -> Outcome[None]:
    """不执行就有结果的调用（事务型工具入参不合法、续跑时对账确认已生效）：已完成的记录与结果行。"""
    ToolService(db).record_settled(call.ledger, input_args, output)
    return Outcome(None, events=_append_result(db, call, output, offset))


def settle_awaiting_call(
    db: Session,
    call: RunCall,
    record_id: int,
    output: ToolOutput,
    offset: int | None,
) -> Outcome[None]:
    """已批准、还在等待中的调用不执行就收尾（审批期间作用域工具已变）：账本按 CAS 记 rejected，结果行写进历史。"""
    ToolService(db).settle_awaiting(record_id, output)
    return Outcome(None, events=_append_result(db, call, output, offset))


def settle_recorded_call(
    db: Session,
    call: RunCall,
    entry: LedgerEntry,
    offset: int | None,
) -> Outcome[None]:
    """账本里已有终态、历史里却没有结果行（执行期间失租留下的迟到结果）：按记录补结果行，不再执行。"""
    return Outcome(None, events=_append_result(db, call, entry.to_output(), offset))


def apply_call(
    db: Session,
    call: RunCall,
    input_args: dict[str, Any],
    existing: LedgerEntry | None,
    tool: TransactionalTool,
    args: BaseModel,
    ctx: ToolContext,
    offset: int | None,
) -> Outcome[ToolOutput]:
    """事务型工具：意图、业务写入、账本终态与结果行同一次提交；工具交回的事件与唤醒提示一并交回。

    tool_result 排在工具交回的事件之前：它的 offset 在提交之前预留，工具的事件提交后才分配。
    """
    service = ToolService(db)
    if existing is None:
        ticket = service.record_intent(call.ledger, input_args)
    else:
        ticket = service.resume_intent(existing, input_args)
    applied = tool.apply(db, args, ctx)
    service.finish_intent(ticket, applied.value)
    result = _append_result(db, call, applied.value, offset)
    return Outcome(applied.value, events=(*result, *applied.events), wake=applied.wake)


def record_late_result(db: Session, ticket: LedgerTicket, output: ToolOutput) -> Outcome[bool]:
    """结果写的围栏失败（执行期间失租）：效果已经发生，只按账本 CAS 记一笔迟到结果，不写结果行（§7.3）。

    不带围栏：调用方已失租；配对由接手者或终态脚本负责，迟到结果保留供核对。
    """
    return Outcome(ToolService(db).late_result(ticket, output))
