"""队友激活对团队与会话服务的异步操作。"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from agent.service import AgentDefinitionService, AgentRuntimeConfig
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.wake import WakeHint
from harness.domain.collaboration import Assignment
from runtime.operations.turn import read_active_plan
from session.contexts import active_context, require_context_kind
from session.models import APPLICATION_DEVELOPMENT_KIND
from session.service import SessionContextView, SessionService, SessionView
from team.service import (
    ActivationLaunch,
    ActivationState,
    CycleEnd,
    RoundStart,
    TeamService,
)
from team_definition.service import TeamLaunchRoster, TeamRosterMember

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
    """单轮成员继承所属回合的绑定与记忆，普通队友继承最近一轮的记忆。"""

    session: SessionView
    latest_turn_id: UUID | None
    agent: AgentRuntimeConfig | None
    assignment: Assignment | None = None
    team_name: str | None = None
    context_id: UUID | None = None
    read_only: bool = False


async def read_session_owner(db: AsyncSession, session_id: UUID) -> tuple[UUID, UUID]:
    """读取操作：会话所有者的用户与工作区（队友激活与 lead 自动回合以会话所有者的身份运行）。"""
    return await TeamService(db).session_owner(session_id)


async def read_teammate_source(
    db: AsyncSession,
    session_id: UUID,
    workspace_id: UUID,
    agent_id: UUID | None,
    *,
    activation: ActivationLaunch,
) -> TeammateSource:
    """按真实激活读取成员配置。临时团队只继承发出分工的回合，恢复时重新校验授权。"""
    if activation.session_id != session_id or activation.agent_id != agent_id:
        raise AgentException.message("激活与会话或成员身份不一致", status_code=409)
    scope = await TeamService(db).require_activation_scope(activation)
    sessions = SessionService(db)
    session = await sessions.get_required(session_id)
    if session.workspace_id != workspace_id or session.lifecycle == "archived":
        raise AgentException.message("成员所属会话已不可用", status_code=409)
    assignment = None
    team_name = None
    context_id = None
    read_only = activation.read_only
    if scope is None:
        view = await sessions.view(session)
        parent_id = await sessions.latest_turn_id(session_id)
    else:
        parent_id = scope.turn_id
        turn = await sessions.get_turn_required(parent_id)
        if turn.user_id != session.user_id or turn.workspace_id != workspace_id:
            raise AgentException.message("团队分工所属回合的用户或工作区已变化", status_code=409)
        view = await sessions.turn_session_view(session, turn)
        if view.team_definition_id is None or agent_id is None:
            raise AgentException.message("本轮执行对象不是有效团队", status_code=409)
        roster = TeamLaunchRoster.read_snapshot(view.team_definition_id, turn.execution_target or {})
        assignment = scope.assignment(activation.member_name)
        seats = tuple(
            TeamRosterMember(item.name, item.role, item.agent_id) for item in scope.progress.members
        )
        if (
            roster is None or roster.name != scope.progress.team_name
            or roster.members != seats or assignment.agent_id != agent_id
        ):
            raise AgentException.message("本轮成员与负责人选定的名单不匹配", status_code=409)
        team_name = roster.name
        context_id = turn.context_id
        await _verify_mailbox_context(db, view, parent_id, context_id)
        # 不允许恢复或后继激活放宽派发时的限制，计划模式在激活时也需要重新读取。
        read_only = (
            read_only
            or context_id is not None
            or assignment.stage == "review"
            or scope.progress.clarification_id is not None
            or await read_active_plan(db, session_id) is not None
        )
    agent = None
    if agent_id is not None:
        agent = await AgentDefinitionService(db).get_runtime_config(workspace_id, agent_id)
    return TeammateSource(
        session=view,
        latest_turn_id=parent_id,
        agent=agent,
        assignment=assignment,
        team_name=team_name,
        context_id=context_id,
        read_only=read_only,
    )


async def _verify_mailbox_context(
    db: AsyncSession,
    session: SessionView,
    turn_id: UUID,
    context_id: UUID | None,
) -> None:
    """邮件可能排队或在恢复后才被读取，投递时的业务授权不能替代当前授权。"""
    context = await active_context(db, session.id)
    if (context.id if context is not None else None) != context_id:
        raise AgentException.message("成员所属业务上下文已变更", status_code=409)
    if context is None:
        return
    kind = require_context_kind(context.kind)
    if context.kind == APPLICATION_DEVELOPMENT_KIND:
        # 复核应用权限与草稿归属。源码已在负责人邮件中冻结，不重复下载及锁定制品。
        await AuthorizationService(db).require(
            session.workspace_id, session.user_id, Permission.APPLICATION_READ,
        )
        await kind.resolve_target(db, context, session.user_id, session.workspace_id)
        return
    await kind.collaboration_source(
        db, SessionContextView.of(context), turn_id, session.user_id, session.workspace_id,
    )
