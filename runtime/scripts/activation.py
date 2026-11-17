"""队友激活的事务脚本（docs/short-transaction-design.md §9、§10.2）。

调度器认领经不属于任何执行的网关；激活执行中的每个时点是一个带激活围栏的工作单元：轮次边界、
assistant 消息、每个工具调用、周期收尾、激活终态。队友的工具调用记录与结果消息在同一个工作单元里写入，
事务型工具的业务写入也在其中（§7.3），有结果即已生效。
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from harness.domain.messages import ToolResult
from harness.domain.tool import ToolContext, ToolOutput, TransactionalTool
from team.service import (
    ActivationClaims,
    ActivationState,
    CycleOutcome,
    RoundStart,
    TeamService,
)
from tools.service import ToolService


@dataclass(frozen=True)
class TeammateCall:
    """队友的一次工具调用：落库身份与回给模型的结果行要用的调用本身（审核后的入参）。"""

    session_id: int
    member_id: int
    activation_id: UUID
    tool_use_id: str
    tool_name: str
    arguments: dict[str, Any]
    source: str | None
    agent_id: int | None

    def result_row(self, output: ToolOutput) -> tuple[str, Any]:
        content = ToolResult(
            tool_call_id=self.tool_use_id,
            tool_name=self.tool_name,
            arguments=self.arguments,
            content=output.text,
            is_error=output.is_error,
        ).to_content()
        return "tool", content


# ---------- 调度器认领（不属于任何执行的网关） ----------


def claim_activations(
    db: Session,
    owners: tuple[str, ...],
    lease_seconds: float,
    max_attempts: int,
) -> ActivationClaims:
    return TeamService(db).claim_activations(owners, lease_seconds, max_attempts)


# ---------- 激活的读脚本 ----------


def load_activation(db: Session, activation_id: UUID, member_id: int) -> ActivationState:
    return TeamService(db).load_activation(activation_id, member_id)


def read_member_status(db: Session, session_id: int, name: str) -> str | None:
    return TeamService(db).member_status(session_id, name)


# ---------- 激活执行中的写脚本（带激活围栏） ----------


def begin_activation_round(
    db: Session,
    member_id: int,
    activation_id: UUID,
    identity: str,
) -> Outcome[RoundStart]:
    start = TeamService(db).begin_round(member_id, activation_id, identity=identity)
    return Outcome(start, events=start.task_events)


def append_activation_step(
    db: Session,
    member_id: int,
    activation_id: UUID,
    rows: Sequence[tuple[str, Any]],
    phase: str | None,
    provider: str | None,
    model: str | None,
) -> Outcome[None]:
    TeamService(db).append_history(
        member_id, activation_id, rows, phase=phase, provider=provider, model=model
    )
    return Outcome(None)


def end_activation_cycle(
    db: Session,
    member_id: int,
    activation_id: UUID,
    report: str,
    last_cycle: bool,
) -> Outcome[CycleOutcome]:
    end = TeamService(db).end_cycle(
        member_id, activation_id, report=report, last_cycle=last_cycle
    )
    return Outcome(end.outcome, wake=end.wake)


def fail_activation(
    db: Session,
    member_id: int,
    activation_id: UUID,
    error: str,
) -> Outcome[None]:
    wake = TeamService(db).fail_activation(member_id, activation_id, error)
    return Outcome(None, wake=(wake,))


def abandon_activation(
    db: Session,
    member_id: int,
    activation_id: UUID,
    uncertain_tool_use_id: str,
    tool_name: str,
) -> Outcome[None]:
    wake = TeamService(db).abandon_activation(
        member_id, activation_id, uncertain_tool_use_id, tool_name
    )
    return Outcome(None, wake=(wake,))


# ---------- 队友的工具调用：调用记录与结果行同一次写 ----------


def _append_result(db: Session, call: TeammateCall, output: ToolOutput) -> None:
    TeamService(db).append_history(
        call.member_id, call.activation_id, (call.result_row(output),)
    )


def _start_record(db: Session, call: TeammateCall, input_args: dict[str, Any]) -> int:
    record = ToolService(db).start_call(
        call.session_id,
        call.tool_name,
        input_args,
        source=call.source,
        agent_id=call.agent_id,
    )
    return record.id


def record_teammate_result(
    db: Session,
    call: TeammateCall,
    output: ToolOutput,
) -> Outcome[None]:
    """没有经工具网关的调用（被审核拒绝、预算耗尽）：只写结果行。"""
    _append_result(db, call, output)
    return Outcome(None)


def reject_teammate_call(
    db: Session,
    call: TeammateCall,
    input_args: dict[str, Any],
    message: str,
) -> Outcome[None]:
    """能力拒绝或 PreToolUse 拦截：失败的调用记录，拦截理由作为结果行（回给模型的是 ok 文本）。"""
    service = ToolService(db)
    service.fail_call_by_id(_start_record(db, call, input_args), message)
    _append_result(db, call, ToolOutput.ok(message))
    return Outcome(None)


def start_teammate_call(
    db: Session,
    call: TeammateCall,
    input_args: dict[str, Any],
) -> Outcome[int]:
    """I/O 型工具开始执行：记 running，返回记录 ID；工具在事务之外执行。"""
    return Outcome(_start_record(db, call, input_args))


def finish_teammate_call(
    db: Session,
    call: TeammateCall,
    record_id: int,
    output: ToolOutput,
) -> Outcome[None]:
    """I/O 型工具执行完毕：调用记录收尾与结果行同一次提交。"""
    ToolService(db).finish_call_by_id(record_id, output)
    _append_result(db, call, output)
    return Outcome(None)


def fail_teammate_call(
    db: Session,
    call: TeammateCall,
    record_id: int | None,
    input_args: dict[str, Any],
    message: str,
) -> Outcome[None]:
    """执行抛错：调用记录记失败（事务型工具的写入已随它的工作单元回滚，这里另建记录），错误作为结果行。"""
    service = ToolService(db)
    if record_id is None:
        record_id = _start_record(db, call, input_args)
    service.fail_call_by_id(record_id, message)
    _append_result(db, call, ToolOutput.error(message))
    return Outcome(None)


def settle_teammate_call(
    db: Session,
    call: TeammateCall,
    input_args: dict[str, Any],
    output: ToolOutput,
) -> Outcome[None]:
    """不执行就有结果的调用（事务型工具入参不合法、续跑时对账确认已生效）：成功的调用记录与结果行。"""
    ToolService(db).finish_call_by_id(_start_record(db, call, input_args), output)
    _append_result(db, call, output)
    return Outcome(None)


def apply_teammate_tool(
    db: Session,
    call: TeammateCall,
    input_args: dict[str, Any],
    tool: TransactionalTool,
    args: BaseModel,
    ctx: ToolContext,
) -> Outcome[ToolOutput]:
    """事务型工具：调用记录、业务写入、记录收尾与结果行同一次提交；工具交回的事件与唤醒提示一并交回。"""
    record_id = _start_record(db, call, input_args)
    applied = tool.apply(db, args, ctx)
    ToolService(db).finish_call_by_id(record_id, applied.value)
    _append_result(db, call, applied.value)
    return Outcome(applied.value, events=applied.events, wake=applied.wake)
