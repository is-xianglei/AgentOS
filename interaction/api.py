import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_agent_service, get_current_active_user, get_current_workspace_id, get_db
from core.errors import AgentException
from core.responses import ApiResponse, ok
from core.sse import sse_response
from harness.app.agent_service import AgentService
from interaction.schemas import (
    InteractionResolutionRequest,
    PendingInteractionResponse,
    RuntimeSuspensionResponse,
)
from interaction.service import InteractionService
from runtime.turn_follow import follow_execution
from session.service import SessionService
from user.models import UserRecord

logger = logging.getLogger(__name__)

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]
CurrentWorkspaceId = Annotated[int, Depends(get_current_workspace_id)]
AgentServiceDep = Annotated[AgentService, Depends(get_agent_service)]


async def _require_session_access(
    db: AsyncSession,
    session_id: int,
    user_id: int,
    workspace_id: int,
    *,
    write: bool = False,
) -> None:
    """校验当前用户对会话的读或写权限，无权限时返回 403。"""
    session = await db.run_sync(lambda sync_db: SessionService(sync_db).get_required(session_id))
    if write:
        allowed = await db.run_sync(
            lambda sync_db: SessionService(sync_db).check_write_access(
                session,
                user_id,
                workspace_id,
            )
        )
        message = "无权限修改该会话"
    else:
        allowed = await db.run_sync(
            lambda sync_db: SessionService(sync_db).check_access(session, user_id, workspace_id)
        )
        message = "无权限访问该会话"
    if not allowed:
        raise AgentException.message(message, status_code=403)


async def _require_session_write_access(
    db: AsyncSession,
    session_id: int,
    user_id: int,
    workspace_id: int,
) -> None:
    await _require_session_access(
        db,
        session_id,
        user_id,
        workspace_id,
        write=True,
    )


@router.get(
    "/sessions/{session_id}/pending",
    summary="查询会话待处理人工交互",
    response_model=ApiResponse[PendingInteractionResponse | None],
)
async def get_pending_interaction(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await _require_session_access(db, session_id, current_user.id, workspace_id)
    pending = await db.run_sync(
        lambda sync_db: InteractionService(sync_db).get_pending_response(session_id)
    )
    return ok(pending, request)


@router.post(
    "/sessions/{session_id}/requests/{request_id}/resolve",
    summary="响应人工交互并恢复Agent执行",
)
async def resolve_interaction(
    session_id: int,
    request_id: UUID,
    payload: InteractionResolutionRequest,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
):
    # 交互响应入口日志：打在鉴权前，故只陈述"收到"，不断言已恢复执行；
    # 实际恢复与否由运行时的恢复日志体现。用户回答正文不入日志。
    logger.info(
        "收到人工交互响应",
        extra={"session_id": session_id, "kind": payload.kind},
    )
    await _require_session_write_access(db, session_id, current_user.id, workspace_id)
    response_payload = payload.response_payload.model_dump(
        mode="json",
        by_alias=True,
    )
    # 在返回 SSE 前完成校验、响应落库与租约认领，使 409 等业务错误保持普通 HTTP 语义；
    # 响应提交后即使 SSE 未建立，也可用相同响应继续恢复。客户端断开不取消恢复执行。
    handle = await agent_service.resume(
        session_id,
        request_id,
        payload.kind,
        response_payload,
    )
    return sse_response(follow_execution(handle))


@router.post(
    "/sessions/{session_id}/suspensions/{suspension_id}/cancel",
    summary="取消运行暂停点",
    response_model=ApiResponse[RuntimeSuspensionResponse],
)
async def cancel_interaction(
    session_id: int,
    suspension_id: UUID,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
):
    await _require_session_write_access(db, session_id, current_user.id, workspace_id)
    suspension = await agent_service.cancel_interaction(session_id, suspension_id)
    return ok(RuntimeSuspensionResponse.model_validate(suspension), request)
