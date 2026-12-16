"""lead、子代理与队友共用的工具账本和结果消息操作。"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.events import MAIN, BusEvent, StreamEvent, ToolInfo
from harness.domain.messages import ToolCall, ToolResult
from harness.domain.tool import ToolOutput
from session.service import SessionService
from team.service import TeamService
from tools.service import LedgerCall, LedgerEntry, LedgerTicket, ToolService


@dataclass(frozen=True)
class TurnResults:
    """lead 的结果行写进本回合的会话消息，tool_result 在回合流的主线上发出。"""

    session_id: UUID
    turn_id: UUID


@dataclass(frozen=True)
class MemberResults:
    """队友的结果行写进成员历史（记本次激活），tool_result 在这次激活流的主线上发出（激活流只有这个队友）。"""

    member_id: UUID
    activation_id: UUID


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


def result_events(call: RunCall, output: ToolOutput) -> tuple[BusEvent, ...]:
    """结果行的 tool_result 事件；没有结果行（子代理）时没有事件。

    有结果行的发起方（lead、队友）都是自己那条流的主线，事件不带归属。
    """
    if call.target is None:
        return ()
    event = StreamEvent.tool_result(
        MAIN,
        call.ledger.session_id,
        ToolInfo(
            id=call.tool_call.id,
            name=call.tool_call.tool_name,
            output=output.text,
            is_error=output.is_error,
            source=call.ledger.source,
        ),
    )
    return (event,)


async def _append_result(
    db: AsyncSession,
    call: RunCall,
    output: ToolOutput,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """写结果行，交回它的 tool_result 事件。"""
    target = call.target
    if target is None:
        return ()
    content = call.result_content(output)
    if isinstance(target, TurnResults):
        await SessionService(db).add_message(
            target.session_id,
            "tool",
            content,
            turn_id=target.turn_id,
            stream_offset=stream_offset,
        )
    else:
        await TeamService(db).append_history(
            target.member_id,
            target.activation_id,
            (("tool", content),),
            stream_offset=stream_offset,
        )
    return result_events(call, output)


# ---------- 读取操作 ----------


async def read_ledger(
    db: AsyncSession,
    run_id: UUID,
    caller_key: str,
    tool_use_ids: tuple[str, ...],
) -> dict[str, LedgerEntry]:
    """本发起方在本运行里这些调用的已有记录（续跑、恢复时据此决定）。"""
    return await ToolService(db).ledger_entries(run_id, caller_key, tool_use_ids)


# ---------- 写入操作 ----------


async def record_call_result(
    db: AsyncSession,
    call: RunCall,
    output: ToolOutput,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """没有经工具网关的调用（被审核拒绝、预算耗尽、路由已变、交互的合成结果）：只写结果行。"""
    return await _append_result(db, call, output, stream_offset)


async def reject_call(
    db: AsyncSession,
    call: RunCall,
    input_args: dict[str, Any],
    message: str,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """能力拒绝或 PreToolUse 拦截：一条失败的记录，拦截理由作为结果行（回给模型的是 ok 文本）。"""
    await ToolService(db).record_rejected(call.ledger, input_args, message)
    return await _append_result(db, call, ToolOutput.ok(message), stream_offset)


async def start_call(
    db: AsyncSession,
    call: RunCall,
    input_args: dict[str, Any],
    existing: LedgerEntry | None,
) -> LedgerTicket:
    """I/O 型工具的意图：新调用 INSERT（撞键不执行），已有记录（审批后执行、safe 重放）CAS 加一次执行。"""
    service = ToolService(db)
    if existing is None:
        return await service.record_intent(call.ledger, input_args)
    return await service.resume_intent(existing, input_args)


async def finish_call(
    db: AsyncSession,
    call: RunCall,
    ticket: LedgerTicket,
    output: ToolOutput,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """工具执行完毕：账本终态与结果行同一次提交。"""
    await ToolService(db).finish_intent(ticket, output)
    return await _append_result(db, call, output, stream_offset)


async def fail_call(
    db: AsyncSession,
    call: RunCall,
    input_args: dict[str, Any],
    message: str,
    ticket: LedgerTicket | None,
    existing: LedgerEntry | None,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """执行抛错：账本记失败，错误作为结果行。

    ticket 为空表示工具执行时的事务已整体回滚：新调用另记一笔失败，审批后执行的把等待中的记录收尾。
    """
    service = ToolService(db)
    if ticket is None and existing is not None:
        ticket = await service.resume_intent(existing, input_args)
    if ticket is None:
        await service.record_rejected(call.ledger, input_args, message)
    else:
        await service.fail_intent(ticket, message)
    return await _append_result(db, call, ToolOutput.error(message), stream_offset)


async def settle_awaiting_call(
    db: AsyncSession,
    call: RunCall,
    record_id: UUID,
    output: ToolOutput,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """已批准、还在等待中的调用不执行就收尾（审批期间作用域工具已变）：账本按 CAS 记 rejected，结果行写进历史。"""
    await ToolService(db).settle_awaiting(record_id, output)
    return await _append_result(db, call, output, stream_offset)


async def settle_recorded_call(
    db: AsyncSession,
    call: RunCall,
    entry: LedgerEntry,
    *,
    stream_offset: int | None = None,
) -> tuple[BusEvent, ...]:
    """账本里已有终态、历史里却没有结果行（执行期间失租留下的迟到结果）：按记录补结果行，不再执行。"""
    return await _append_result(db, call, entry.to_output(), stream_offset)


async def record_late_result(db: AsyncSession, ticket: LedgerTicket, output: ToolOutput) -> bool:
    """记录工具已在当前运行之外完成的结果，不写会话结果行（§7.3）。

    配对由接手者或终态操作负责，迟到结果保留供核对。
    """
    return await ToolService(db).late_result(ticket, output)
