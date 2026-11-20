import logging
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep, get_agent_service
from core.responses import ApiResponse, ok
from core.sse import sse_response
from harness.app.agent_service import AgentService
from interaction import service as interaction_scripts
from interaction.schemas import (
    InteractionResolutionRequest,
    PendingInteractionResponse,
    RuntimeSuspensionResponse,
    SuspensionCancelResponse,
)
from runtime.turn_follow import follow_execution

logger = logging.getLogger(__name__)

router = APIRouter()
AgentServiceDep = Annotated[AgentService, Depends(get_agent_service)]


@router.get(
    "/sessions/{session_id}/pending",
    summary="查询会话待处理人工交互",
    response_model=ApiResponse[PendingInteractionResponse | None],
)
async def get_pending_interaction(
    session_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    pending = await uow.read(
        interaction_scripts.read_pending_interaction, session_id, current_user.id, workspace_id
    )
    return ok(pending, request)


@router.post(
    "/sessions/{session_id}/requests/{request_id}/resolve",
    summary="提交人工交互的决定并跟随Agent接着执行",
)
async def resolve_interaction(
    session_id: int,
    request_id: UUID,
    payload: InteractionResolutionRequest,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
):
    # 交互响应入口日志：打在鉴权前，故只陈述"收到"，不断言决定已生效；
    # 决定是否生效由运行时的决定日志体现。用户回答正文不入日志。
    logger.info(
        "收到人工交互响应",
        extra={"session_id": session_id, "kind": payload.kind},
    )
    await uow.read(
        interaction_scripts.check_session_access,
        session_id,
        current_user.id,
        workspace_id,
        write=True,
    )
    response_payload = payload.response_payload.model_dump(
        mode="json",
        by_alias=True,
    )
    # 在返回 SSE 前完成校验并提交决定（一个写脚本，不执行工具、不认领租约），使 409 等业务错误保持普通 HTTP 语义；
    # 决定提交后由调度器认领回合接着执行，与本次连接解耦：客户端断开只停止跟随，同一响应重放返回现状。
    handle = await agent_service.resume(
        session_id,
        request_id,
        payload.kind,
        response_payload,
    )
    return sse_response(follow_execution(handle, uow.read))


@router.post(
    "/sessions/{session_id}/suspensions/{suspension_id}/cancel",
    summary="取消运行暂停点",
    response_model=ApiResponse[SuspensionCancelResponse],
)
async def cancel_interaction(
    session_id: int,
    suspension_id: UUID,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    agent_service: AgentServiceDep,
):
    await uow.read(
        interaction_scripts.check_session_access,
        session_id,
        current_user.id,
        workspace_id,
        write=True,
    )
    cancelled = await agent_service.cancel_interaction(session_id, suspension_id)
    suspension = RuntimeSuspensionResponse.model_validate(cancelled.suspension)
    data = SuspensionCancelResponse(
        **suspension.model_dump(),
        session_status=cancelled.termination.session_status,
        successor_turn_id=cancelled.termination.successor_turn_id,
    )
    return ok(data, request)
