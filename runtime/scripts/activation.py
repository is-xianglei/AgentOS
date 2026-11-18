"""队友激活的事务脚本（docs/short-transaction-design.md §9、§10.2）。

调度器认领经不属于任何执行的网关；激活执行中的每个时点是一个带激活围栏的工作单元：轮次边界、
assistant 消息、每个工具调用、周期收尾、激活终态。工具调用的账本与结果行见 runtime/scripts/calls.py
（与 lead、子代理共用），事务型工具的业务写入也在其中（§7.3），有结果即已生效。
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from agent.service import AgentDefinitionService, AgentRuntimeConfig
from harness.app.uow_port import Outcome
from session.service import SessionService, SessionView, session_view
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
    return Outcome(None, wake=wake)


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
    return Outcome(None, wake=wake)


# ---------- 激活准备的读脚本（§6.2 preparing，作用域工具的解析在读之外） ----------


@dataclass(frozen=True)
class TeammateSource:
    """队友一次激活的运行边界要读的：所属会话（lead 的绑定与模型选项）、会话最新的 lead 回合（继承冻结的记忆）、
    以及 Team 名单成员按自建 Agent 运行时的运行配置（内置类型队友为 None）。"""

    session: SessionView
    latest_turn_id: UUID | None
    agent: AgentRuntimeConfig | None


def read_session_owner(db: Session, session_id: int) -> tuple[int, int]:
    """读脚本：会话所有者的用户与工作区（队友激活与 lead 自动回合以会话所有者的身份运行）。"""
    return TeamService(db).session_owner(session_id)


def read_teammate_source(
    db: Session, session_id: int, workspace_id: int, agent_id: int | None
) -> TeammateSource:
    """读脚本：一个快照里读完队友激活的运行边界来源；自建 Agent 不可运行时抛中文业务异常（按激活失败收尾）。"""
    sessions = SessionService(db)
    agent = None
    if agent_id is not None:
        agent = AgentDefinitionService(db).get_runtime_config(workspace_id, agent_id)
    return TeammateSource(
        session=session_view(sessions.get_required(session_id)),
        latest_turn_id=sessions.latest_turn_id(session_id),
        agent=agent,
    )
