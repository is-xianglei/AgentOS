"""队友激活的事务脚本（docs/short-transaction-design.md §9、§10.2）。

调度器认领经不属于任何执行的网关；激活执行中的每个时点是一个带激活围栏的工作单元：轮次边界、
assistant 消息、每个工具调用、周期收尾、激活终态。工具调用的账本与结果行见 runtime/scripts/calls.py
（与 lead、子代理共用），事务型工具的业务写入也在其中（§7.3），有结果即已生效。
"""

from collections.abc import Sequence
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from harness.app.uow_port import Outcome
from team.service import (
    ActivationClaims,
    ActivationState,
    CycleOutcome,
    RoundStart,
    TeamService,
)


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
    offset: int | None,
) -> Outcome[RoundStart]:
    start = TeamService(db).begin_round(
        member_id, activation_id, identity=identity, stream_offset=offset
    )
    return Outcome(start, events=start.task_events)


def append_activation_step(
    db: Session,
    member_id: int,
    activation_id: UUID,
    rows: Sequence[tuple[str, Any]],
    phase: str | None,
    provider: str | None,
    model: str | None,
    offset: int | None,
) -> Outcome[None]:
    TeamService(db).append_history(
        member_id,
        activation_id,
        rows,
        phase=phase,
        provider=provider,
        model=model,
        stream_offset=offset,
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
