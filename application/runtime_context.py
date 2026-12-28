"""固定正式版本的主 Agent 会话和发言时的应用页面校验。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.domain.prompts.application import RUNTIME_LIMITS, render_application_runtime
from session.contexts import CollaborationSource, ContextKind, register_context_kind
from session.models import (
    APPLICATION_DEVELOPMENT_KIND,
    APPLICATION_RUNTIME_KIND,
    APPLICATION_TARGET_KIND,
    SessionContextRecord,
)
from session.schemas import SessionResponse
from session.service import SessionContextView, SessionService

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
    return await create_bound_runtime_session(
        SessionService(db), user_id, workspace_id, application_id, target_version_id
    )


async def create_bound_runtime_session(
    service: SessionService,
    user_id: UUID,
    workspace_id: UUID,
    application_id: UUID,
    target_version_id: UUID,
) -> SessionResponse:
    """调用方已经通过 production_target 校验正式版本并锁定应用。"""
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
    context: SessionContextRecord | SessionContextView,
    user_id: UUID,
    workspace_id: UUID,
) -> RuntimeAccess:
    from application.runtime_service import ApplicationRuntimeService

    access = await ApplicationRuntimeService(db).resolve(workspace_id, user_id, context.session_id)
    if access.mode != "production" or access.application_version_id != context.target_id:
        raise AgentException.message("应用运行会话目标已变化", status_code=409)
    return access


async def collaboration_pages(
    db: AsyncSession,
    context: SessionContextView,
    turn_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
    *,
    current_build_id: UUID | None = None,
) -> list[dict[str, Any]]:
    """只取本轮已认领发言的页面。草稿重新构建后，不把旧预览当成新版本的证据。"""
    from application.runtime_service import ApplicationRuntimeService

    inputs = await SessionService(db).application_inputs(
        context.session_id, turn_id, user_id, workspace_id
    )
    runtime = ApplicationRuntimeService(db)
    pages = []
    for item in inputs:
        page = item.page
        if page is None:
            continue
        if context.kind == APPLICATION_DEVELOPMENT_KIND and page.build_id != current_build_id:
            continue
        access = await runtime.validate_application_context(
            workspace_id, user_id, context.session_id, page
        )
        if access.application_version_id != context.target_id:
            raise AgentException.message("本轮应用版本已变化", status_code=409)
        snapshot = {
            "source_input_id": item.source_input_id,
            "application_context": page.model_dump(mode="json"),
        }
        pages.append(snapshot)
    return pages


async def _collaboration_source(
    db: AsyncSession,
    context: SessionContextView,
    turn_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> CollaborationSource:
    access = await _resolve_target(db, context, user_id, workspace_id)
    pages = await collaboration_pages(db, context, turn_id, user_id, workspace_id)
    details = {
        "application_id": access.application_id,
        "application_version_id": access.application_version_id,
        "build_id": access.build_id,
        "pages": pages,
        "capabilities": access.capabilities.model_dump(mode="json"),
    }
    return CollaborationSource("正式应用", details, build_id=access.build_id)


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
    # 本体清单以会话发布版为准，业务变更只走本轮发言绑定的动作入口。
    hidden_tools=("OntologyList", "OntologyRunAction", "OntologySemanticWrite", "OntologySentinel"),
    prompt_fragment=render_application_runtime,
    prompt_limits=RUNTIME_LIMITS,
    resolve_target=_resolve_target,
    can_write=_can_write,
    collaboration_source=_collaboration_source,
)
register_context_kind(APPLICATION_RUNTIME_CONTEXT_KIND)
