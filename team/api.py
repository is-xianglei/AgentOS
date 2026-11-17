from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from core.responses import ApiResponse, ok
from core.sse import sse_response
from runtime.turn_follow import follow_team_notifications, subscribe_activation
from team.schemas import (
    SubAgentRunResponse,
    TeamActivationResponse,
    TeamMemberResponse,
    TeamMessageResponse,
)
from team.service import TeamService
from user.models import UserRecord

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]
CurrentWorkspaceId = Annotated[int, Depends(get_current_workspace_id)]


@router.get(
    "/members", summary="查询团队成员", response_model=ApiResponse[list[TeamMemberResponse]]
)
async def list_members(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    members = await db.run_sync(
        lambda sync_db: TeamService(sync_db).list_members_for_user(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    return ok([TeamMemberResponse.model_validate(item) for item in members], request)


@router.get(
    "/messages",
    summary="查询团队消息",
    response_model=ApiResponse[list[TeamMessageResponse]],
)
async def list_team_messages(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    messages = await db.run_sync(
        lambda sync_db: TeamService(sync_db).list_messages_for_user(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    return ok([TeamMessageResponse.model_validate(item) for item in messages], request)


@router.get(
    "/subagent-runs",
    summary="查询子代理运行记录",
    response_model=ApiResponse[list[SubAgentRunResponse]],
)
async def list_subagent_runs(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    runs = await db.run_sync(
        lambda sync_db: TeamService(sync_db).list_subagent_runs_for_user(
            session_id,
            current_user.id,
            workspace_id,
        )
    )
    return ok([SubAgentRunResponse.model_validate(item) for item in runs], request)


@router.get(
    "/activations",
    summary="查询队友激活记录",
    response_model=ApiResponse[list[TeamActivationResponse]],
)
async def list_activations(
    session_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
):
    """最近的激活在前；前端重连时据此找回执行中的激活并订阅其事件流。"""
    activations = await db.run_sync(
        lambda sync_db: TeamService(sync_db).list_activations_for_user(
            session_id,
            current_user.id,
            workspace_id,
            limit=limit,
        )
    )
    return ok([TeamActivationResponse.model_validate(item) for item in activations], request)


@router.get(
    "/activations/{activation_id}/subscription",
    summary="订阅队友激活的事件流(快照续播)",
)
async def subscribe_activation_events(
    activation_id: UUID,
    session_id: int,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: TeamService(sync_db).require_activation_access(
            session_id,
            activation_id,
            current_user.id,
            workspace_id,
        )
    )
    # 显式提交:鉴权只读事务到此结束,请求作用域的连接不随长时间 SSE 挂着事务。
    await db.commit()
    return sse_response(subscribe_activation(activation_id))


@router.get("/stream", summary="订阅会话团队通知流(新激活、自动回合)")
async def subscribe_team_stream(
    session_id: int,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    after: Annotated[
        str | None,
        Query(pattern=r"^\d+-\d+$", description="上次收到的 cursor,缺省从现存第一条开始"),
    ] = None,
):
    """只推通知不推正文:team_activation 带 activation_id,team_lead_turn 带 turn_id,前端据此订阅对应事件流。"""
    await db.run_sync(
        lambda sync_db: TeamService(sync_db).require_read_access(
            session_id, current_user.id, workspace_id
        )
    )
    # 显式提交:鉴权只读事务到此结束,请求作用域的连接不随长时间 SSE 挂着事务。
    await db.commit()
    return sse_response(follow_team_notifications(session_id, after))
