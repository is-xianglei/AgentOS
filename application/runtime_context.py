"""固定正式版本的主 Agent 会话和发言时的应用页面校验。"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.prompts.application import render_application_runtime
from session.contexts import ContextKind, register_context_kind
from session.models import (
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
)
from session.schemas import SessionResponse
from session.service import SessionService

if TYPE_CHECKING:
    from application.runtime_service import RuntimeAccess


APPLICATION_PREVIEW_TOOLS = (
    "application_runtime_get_page_context",
    "application_runtime_read",
    "application_ui_command",
)
APPLICATION_RUNTIME_TOOLS = (*APPLICATION_PREVIEW_TOOLS, "application_runtime_run_action")


class ApplicationRuntimeState(BaseModel):
    """运行会话由 target_id 固定发布版，页面状态保存在每条发言上。"""

    model_config = ConfigDict(extra="forbid")


async def create_runtime_session(
    db: AsyncSession,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
    version_id: UUID | None = None,
) -> SessionResponse:
    from application.runtime_service import ApplicationRuntimeService

    target_version_id, _ = await ApplicationRuntimeService(db).production_target(
        workspace_id, user_id, application_id, version_id
    )
    service = SessionService(db)
    metadata = {
        "application_id": str(application_id),
        "application_version_id": str(target_version_id),
        "mode": "production",
    }
    session = await service.create(metadata=metadata, user_id=user_id, workspace_id=workspace_id)
    await service.bind_context(
        session.id,
        user_id,
        workspace_id,
        kind=APPLICATION_RUNTIME_KIND,
        target_kind=APPLICATION_TARGET_KIND,
        target_id=target_version_id,
        state={},
    )
    return await service.response(session, user_id, workspace_id)


async def _resolve_target(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> RuntimeAccess:
    from application.runtime_service import ApplicationRuntimeService

    access = await ApplicationRuntimeService(db).resolve(workspace_id, user_id, context.session_id)
    if access.mode != "production" or access.application_version_id != context.target_id:
        raise AgentException.message("应用运行会话目标已变化", status_code=409)
    return access


async def _can_write(
    db: AsyncSession,
    context: SessionContextRecord,
    user_id: UUID,
    workspace_id: UUID,
) -> bool:
    try:
        await _resolve_target(db, context, user_id, workspace_id)
        return True
    except AgentException:
        return False


APPLICATION_RUNTIME_CONTEXT_KIND = ContextKind(
    key=APPLICATION_RUNTIME_KIND,
    target_kind=APPLICATION_TARGET_KIND,
    state_model=ApplicationRuntimeState,
    tool_pack=APPLICATION_RUNTIME_TOOLS,
    prompt_fragment=render_application_runtime,
    resolve_target=_resolve_target,
    can_write=_can_write,
)
register_context_kind(APPLICATION_RUNTIME_CONTEXT_KIND)
