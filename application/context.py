"""主 Agent 的应用开发上下文绑定。"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.prompts.application import render_application_development
from session.contexts import ContextKind, register_context_kind
from session.models import SessionContextRecord
from session.schemas import SessionResponse
from session.service import SessionContextView, SessionService

if TYPE_CHECKING:
    from application.service import ApplicationDevelopmentContext
    from harness.domain.tool import ToolContext

APPLICATION_DEVELOPMENT_KIND = "application_development"
APPLICATION_TARGET_KIND = "application"
APPLICATION_DEVELOPMENT_TOOLS = (
    "application_list_files",
    "application_read_file",
    "application_apply_file_changes",
)


class ApplicationDevelopmentState(BaseModel):
    """每个会话独立保存目标应用和乐观并发基线。"""

    model_config = ConfigDict(extra="forbid")

    application_id: UUID
    application_name: str
    base_revision_id: UUID | None
    protected_files: tuple[str, ...] = ()


async def bind_development_context(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
) -> SessionContextView:
    """校验会话与应用开发权限后激活对应的应用上下文。"""
    from application.service import ApplicationService

    target = await ApplicationService(db).get_development_context(
        workspace_id, user_id, application_id
    )
    state = ApplicationDevelopmentState(
        application_id=target.application_id,
        application_name=target.name,
        base_revision_id=target.draft_revision_id,
        protected_files=target.protected_files,
    )
    return await SessionService(db).bind_context(
        session_id,
        user_id,
        workspace_id,
        kind=APPLICATION_DEVELOPMENT_KIND,
        target_kind=APPLICATION_TARGET_KIND,
        target_id=application_id,
        state=state.model_dump(mode="json"),
    )


async def create_development_session(
    db: AsyncSession,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
) -> SessionResponse:
    """创建普通主 Agent 会话并在同一事务中绑定应用开发上下文。"""
    from application.service import ApplicationService

    target = await ApplicationService(db).get_development_context(
        workspace_id,
        user_id,
        application_id,
    )
    service = SessionService(db)
    session = await service.create(
        title=target.name,
        metadata={
            "app_id": str(application_id),
            "application_id": str(application_id),
        },
        user_id=user_id,
        workspace_id=workspace_id,
    )
    await bind_development_context(
        db,
        session.id,
        user_id,
        workspace_id,
        application_id,
    )
    return SessionResponse.of(session, await service.status_of(session))


async def _resolve_target(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> ApplicationDevelopmentContext:
    from application.service import ApplicationService

    state = ApplicationDevelopmentState.model_validate(context.state or {})
    if state.application_id != context.target_id:
        raise AgentException.message(
            "应用开发上下文目标无效", status_code=409, error_code="application_context_invalid"
        )
    return await ApplicationService(db).get_development_context(
        workspace_id, user_id, state.application_id
    )


async def _can_write(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> bool:
    try:
        await SessionService(db).require_write_access(context.session_id, user_id, workspace_id)
        await _resolve_target(db, context, user_id, workspace_id)
        return True
    except AgentException:
        return False


def _prompt(state: Mapping[str, Any]) -> str:
    parsed = ApplicationDevelopmentState.model_validate(state)
    return render_application_development(parsed.application_name, parsed.application_id)


APPLICATION_DEVELOPMENT_CONTEXT_KIND = ContextKind(
    key=APPLICATION_DEVELOPMENT_KIND,
    target_kind=APPLICATION_TARGET_KIND,
    state_model=ApplicationDevelopmentState,
    tool_pack=APPLICATION_DEVELOPMENT_TOOLS,
    prompt_fragment=_prompt,
    resolve_target=_resolve_target,
    can_write=_can_write,
)
register_context_kind(APPLICATION_DEVELOPMENT_CONTEXT_KIND)


async def load_development_context(
    db: AsyncSession, ctx: ToolContext
) -> tuple[SessionContextView, ApplicationDevelopmentState]:
    """只读取本轮开始时绑定并且仍处于活跃状态的应用上下文。"""
    if (
        ctx.profile != "lead" or ctx.turn_id is None
        or ctx.user_id is None or ctx.workspace_id is None
    ):
        raise AgentException.message("应用开发工具仅允许主 Agent 在工作区会话中调用", status_code=403)
    context = await SessionService(db).require_turn_context(
        ctx.session_id, ctx.turn_id, ctx.user_id, ctx.workspace_id, APPLICATION_DEVELOPMENT_KIND
    )
    state = ApplicationDevelopmentState.model_validate(context.state)
    if state.application_id != context.target_id or context.target_kind != APPLICATION_TARGET_KIND:
        raise AgentException.message(
            "应用开发上下文目标无效", status_code=409, error_code="application_context_invalid"
        )
    return context, state
