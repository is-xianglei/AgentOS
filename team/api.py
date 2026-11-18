from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.responses import ApiResponse, ok
from core.sse import sse_response
from runtime.turn_follow import follow_team_notifications, subscribe_activation
from team import service as team_scripts
from team.schemas import (
    SubAgentRunResponse,
    TeamActivationResponse,
    TeamMemberResponse,
    TeamMessageResponse,
)

router = APIRouter()


@router.get(
    "/members", summary="查询团队成员", response_model=ApiResponse[list[TeamMemberResponse]]
)
async def list_members(
    session_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    members = await uow.read(
        team_scripts.list_team_members, session_id, current_user.id, workspace_id
    )
    return ok(members, request)


@router.get(
    "/messages",
    summary="查询团队消息",
    response_model=ApiResponse[list[TeamMessageResponse]],
)
async def list_team_messages(
    session_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    messages = await uow.read(
        team_scripts.list_team_messages, session_id, current_user.id, workspace_id
    )
    return ok(messages, request)


@router.get(
    "/subagent-runs",
    summary="查询子代理运行记录",
    response_model=ApiResponse[list[SubAgentRunResponse]],
)
async def list_subagent_runs(
    session_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    runs = await uow.read(
        team_scripts.list_subagent_runs, session_id, current_user.id, workspace_id
    )
    return ok(runs, request)


@router.get(
    "/activations",
    summary="查询队友激活记录",
    response_model=ApiResponse[list[TeamActivationResponse]],
)
async def list_activations(
    session_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
):
    """最近的激活在前；前端重连时据此找回执行中的激活并订阅其事件流。"""
    activations = await uow.read(
        team_scripts.list_activations, session_id, current_user.id, workspace_id, limit
    )
    return ok(activations, request)


@router.get(
    "/activations/{activation_id}/subscription",
    summary="订阅队友激活的事件流(快照续播)",
)
async def subscribe_activation_events(
    activation_id: UUID,
    session_id: int,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    # 鉴权是一个读脚本，读完事务即结束；SSE 期间请求不持有会话，跟随时的探测各是一次读。
    await uow.read(
        team_scripts.check_activation_access,
        session_id,
        activation_id,
        current_user.id,
        workspace_id,
    )
    return sse_response(subscribe_activation(activation_id, uow.read))


@router.get("/stream", summary="订阅会话团队通知流(新激活、自动回合)")
async def subscribe_team_stream(
    session_id: int,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    after: Annotated[
        str | None,
        Query(pattern=r"^\d+-\d+$", description="上次收到的 cursor,缺省从现存第一条开始"),
    ] = None,
):
    """只推通知不推正文:team_activation 带 activation_id,team_lead_turn 带 turn_id,前端据此订阅对应事件流。"""
    await uow.read(team_scripts.check_read_access, session_id, current_user.id, workspace_id)
    return sse_response(follow_team_notifications(session_id, after))
