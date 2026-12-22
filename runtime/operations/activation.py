"""队友激活对团队与会话服务的异步操作。"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService, AgentRuntimeConfig
from core.wake import WakeHint
from session.service import SessionService, SessionView
from team.service import (
    ActivationState,
    CycleEnd,
    RoundStart,
    TeamService,
)

# ---------- 激活的读取操作 ----------


async def load_activation(db: AsyncSession, activation_id: UUID, member_id: UUID) -> ActivationState:
    return await TeamService(db).load_activation(activation_id, member_id)


async def read_member_status(db: AsyncSession, session_id: UUID, name: str) -> str | None:
    return await TeamService(db).member_status(session_id, name)


# ---------- 激活执行中的写入操作 ----------


async def begin_activation_round(
    db: AsyncSession,
    member_id: UUID,
    activation_id: UUID,
    identity: str,
) -> RoundStart:
    return await TeamService(db).begin_round(member_id, activation_id, identity=identity)


async def append_activation_step(
    db: AsyncSession,
    member_id: UUID,
    activation_id: UUID,
    rows: Sequence[tuple[str, Any]],
    phase: str | None,
    provider: str | None,
    model: str | None,
    stream_offset: int | None = None,
) -> None:
    await TeamService(db).append_history(
        member_id,
        activation_id,
        rows,
        phase=phase,
        provider=provider,
        model=model,
        stream_offset=stream_offset,
    )


async def end_activation_cycle(
    db: AsyncSession,
    member_id: UUID,
    activation_id: UUID,
    report: str,
    last_cycle: bool,
) -> CycleEnd:
    return await TeamService(db).end_cycle(
        member_id, activation_id, report=report, last_cycle=last_cycle
    )


async def fail_activation(
    db: AsyncSession,
    member_id: UUID,
    activation_id: UUID,
    error: str,
) -> tuple[WakeHint, ...]:
    return await TeamService(db).fail_activation(member_id, activation_id, error)


async def abandon_activation(
    db: AsyncSession,
    member_id: UUID,
    activation_id: UUID,
    uncertain_tool_use_id: str,
    tool_name: str,
) -> tuple[WakeHint, ...]:
    return await TeamService(db).abandon_activation(
        member_id, activation_id, uncertain_tool_use_id, tool_name
    )


# ---------- 激活准备的读取操作（§6.2 preparing，作用域工具的解析在读之外） ----------


@dataclass(frozen=True)
class TeammateSource:
    """队友一次激活的运行边界要读的：所属会话（lead 的绑定与模型选项）、会话最新的 lead 回合（继承冻结的记忆）、
    以及 Team 名单成员按自建 Agent 运行时的运行配置（内置类型队友为 None）。"""

    session: SessionView
    latest_turn_id: UUID | None
    agent: AgentRuntimeConfig | None


async def read_session_owner(db: AsyncSession, session_id: UUID) -> tuple[UUID, UUID]:
    """读取操作：会话所有者的用户与工作区（队友激活与 lead 自动回合以会话所有者的身份运行）。"""
    return await TeamService(db).session_owner(session_id)


async def read_teammate_source(
    db: AsyncSession, session_id: UUID, workspace_id: UUID, agent_id: UUID | None
) -> TeammateSource:
    """读取操作：一个快照里读完队友激活的运行边界来源；自建 Agent 不可运行时抛中文业务异常（按激活失败收尾）。"""
    sessions = SessionService(db)
    agent = None
    if agent_id is not None:
        agent = await AgentDefinitionService(db).get_runtime_config(workspace_id, agent_id)
    return TeammateSource(
        session=await sessions.view(await sessions.get_required(session_id)),
        latest_turn_id=await sessions.latest_turn_id(session_id),
        agent=agent,
    )
