"""回合配置读取：汇总 Agent 绑定、委派目录、Team 名单与上下文信息。"""

from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService, AgentRuntimeConfig, DelegateCatalogEntry
from core.errors import AgentException
from session.contexts import active_context, require_context_kind
from session.service import SessionService, SessionView
from team.service import TeamService


@dataclass(frozen=True)
class TurnConfigSource:
    """按会话绑定读到的回合配置来源（值对象）。

    agent 是会话绑定的自建 Agent 的运行配置（默认 Agent 时为 None，不可运行时读取操作抛中文业务异常）；
    delegate_catalog 是工作区里已启用的 Agent（只有默认 Agent 才读，可委派）；roster 是 Team 会话的名单成员
    （成员名, 角色），非 Team 会话为 None。

    context_* 是会话当前的 active 上下文：运行时据此追加该领域的工具包与系统提示片段；没有上下文时为空，
    上下文专用工具从模型可见工具里剔除。
    """

    agent: AgentRuntimeConfig | None
    delegate_catalog: tuple[DelegateCatalogEntry, ...]
    roster: tuple[tuple[str, str], ...] | None
    context_kind: str | None = None
    context_id: UUID | None = None
    context_state: dict[str, Any] = field(default_factory=dict)


async def read_turn_config(
    db: AsyncSession,
    session_id: UUID,
    workspace_id: UUID | None,
    agent_id: UUID | None,
    team_definition_id: UUID | None,
) -> TurnConfigSource:
    """读取操作：会话绑定的 Agent 运行配置，或（默认 Agent）可委派目录与 Team 名单，以及当前 active 上下文。

    没有可信工作区时默认 Agent 不读目录；绑定了 Agent 却没有可信工作区属装配错误，由调用方先拦下。
    """
    context = await active_context(db, session_id) if session_id else None
    context_fields = {
        "context_kind": context.kind if context is not None else None,
        "context_id": context.id if context is not None else None,
        "context_state": dict(context.state or {}) if context is not None else {},
    }
    if agent_id is not None:
        assert workspace_id is not None
        agent = await AgentDefinitionService(db).get_runtime_config(workspace_id, agent_id)
        return TurnConfigSource(
            agent=agent, delegate_catalog=(), roster=None, **context_fields
        )
    catalog: tuple[DelegateCatalogEntry, ...] = ()
    if workspace_id is not None:
        catalog = await AgentDefinitionService(db).list_delegate_catalog(workspace_id)
    roster = None
    if team_definition_id is not None:
        members = await TeamService(db).list_roster(session_id)
        roster = tuple((member.name, member.role) for member in members)
    return TurnConfigSource(
        agent=None, delegate_catalog=catalog, roster=roster, **context_fields
    )


async def read_context_kind(db: AsyncSession, session_id: UUID) -> str | None:
    """读取会话当前激活的上下文类型，供请求路径校验上下文工具入参。"""
    context = await active_context(db, session_id) if session_id else None
    return context.kind if context is not None else None


async def read_context_material(
    db: AsyncSession,
    session: SessionView,
    kind_key: str | None,
    context_id: UUID | None,
    *,
    turn_id: UUID | None,
) -> str | None:
    """实际请求校验本轮绑定。压缩预览没有进行中的轮次，按会话当前绑定读取。"""
    if kind_key is None:
        return None
    kind = require_context_kind(kind_key)
    if kind.prompt_material is None:
        return None
    service = SessionService(db)
    if turn_id is None:
        context = await service.require_active_context(
            session.id, session.user_id, session.workspace_id,
        )
    else:
        context = await service.require_turn_context(
            session.id, turn_id, session.user_id, session.workspace_id, kind_key, lock=False,
        )
    if context.id != context_id or context.kind != kind_key:
        raise AgentException.message("本轮会话上下文已变化，请重新发起请求", status_code=409)
    return await kind.prompt_material(db, context, session.user_id, session.workspace_id)
