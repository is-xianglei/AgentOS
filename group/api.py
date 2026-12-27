from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from api.pagination import PageLimit, PageOffset
from core.errors import AgentException
from core.responses import ApiResponse, PageResponse, ok
from group import service as group_scripts
from group.schemas import (
    GroupCreatedAt,
    GroupCreateRequest,
    GroupJoinResponse,
    GroupMemberBatchInviteRequest,
    GroupMemberBatchInviteResponse,
    GroupMemberInviteRequest,
    GroupMemberResponse,
    GroupMemberRoleUpdateRequest,
    GroupOwnerTransferRequest,
    GroupResponse,
    GroupUpdateRequest,
)

router = APIRouter()


def _require_path_workspace(workspace_id: UUID, current_workspace_id: UUID) -> None:
    if workspace_id != current_workspace_id:
        raise AgentException.message("路径工作区与当前工作区不一致", status_code=403)


@router.post(
    "/workspaces/{workspace_id}/groups",
    summary="创建群组",
    response_model=ApiResponse[GroupResponse],
)
async def create_group(
    workspace_id: UUID,
    payload: GroupCreateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    group = await group_scripts.create_group(
        db, workspace_id, current_user.id, payload.model_dump()
    )
    return ok(group, request)


@router.get(
    "/workspaces/{workspace_id}/groups",
    summary="查询群组列表",
    response_model=ApiResponse[PageResponse[GroupResponse]],
)
async def list_groups(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    group_type: str | None = Query(default=None),
    search: str | None = Query(default=None, max_length=128),
    include_inactive: bool = Query(default=True),
    created_from: Annotated[
        GroupCreatedAt | None, Query(description="创建时间起点（含），须传带时区的 ISO 8601 时间")
    ] = None,
    created_to: Annotated[
        GroupCreatedAt | None, Query(description="创建时间终点（不含），须传带时区的 ISO 8601 时间")
    ] = None,
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *,
    db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    groups = await group_scripts.list_groups(
        db,
        workspace_id,
        current_user.id,
        group_type,
        search,
        include_inactive,
        created_from=created_from,
        created_to=created_to,
        limit=limit,
        offset=offset,
    )
    return ok(groups, request)


@router.get(
    "/workspaces/{workspace_id}/groups/{group_id}",
    summary="查询群组详情",
    response_model=ApiResponse[GroupResponse],
)
async def get_group(
    workspace_id: UUID,
    group_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    group = await group_scripts.read_group(db, workspace_id, group_id, current_user.id)
    return ok(group, request)


@router.patch(
    "/workspaces/{workspace_id}/groups/{group_id}",
    summary="更新群组",
    response_model=ApiResponse[GroupResponse],
)
async def update_group(
    workspace_id: UUID,
    group_id: UUID,
    payload: GroupUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    group = await group_scripts.update_group(
        db,
        workspace_id,
        group_id,
        current_user.id,
        payload.model_dump(exclude_unset=True),
    )
    return ok(group, request)


@router.delete(
    "/workspaces/{workspace_id}/groups/{group_id}",
    summary="删除群组",
    response_model=ApiResponse[dict[str, Any]],
)
async def delete_group(
    workspace_id: UUID,
    group_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await group_scripts.delete_group(db, workspace_id, group_id, current_user.id)
    return ok({"deleted": True}, request)


@router.get(
    "/workspaces/{workspace_id}/groups/{group_id}/members",
    summary="查询群组成员",
    response_model=ApiResponse[list[GroupMemberResponse]],
)
async def list_group_members(
    workspace_id: UUID,
    group_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    include_pending: bool = Query(default=False),
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    members = await group_scripts.list_group_members(
        db,
        workspace_id,
        group_id,
        current_user.id,
        include_pending,
    )
    return ok(members, request)


@router.post(
    "/workspaces/{workspace_id}/groups/{group_id}/members/invite",
    summary="邀请群组成员",
    response_model=ApiResponse[GroupJoinResponse | GroupMemberBatchInviteResponse],
)
async def invite_group_member(
    workspace_id: UUID,
    group_id: UUID,
    payload: GroupMemberInviteRequest | GroupMemberBatchInviteRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    if isinstance(payload, GroupMemberBatchInviteRequest):
        result = await group_scripts.invite_members(
            db,
            workspace_id,
            group_id,
            current_user.id,
            payload.user_ids,
            payload.role,
        )
        return ok(result, request)
    member = await group_scripts.invite_member(
        db,
        workspace_id,
        group_id,
        current_user.id,
        payload.user_id,
        payload.role,
    )
    return ok(member, request)


@router.post(
    "/workspaces/{workspace_id}/groups/{group_id}/members/join",
    summary="加入或申请加入群组",
    response_model=ApiResponse[GroupJoinResponse],
)
async def join_group(
    workspace_id: UUID,
    group_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await group_scripts.join_group(db, workspace_id, group_id, current_user.id)
    return ok(member, request)


@router.post(
    "/workspaces/{workspace_id}/groups/{group_id}/members/leave",
    summary="退出群组",
    response_model=ApiResponse[dict[str, Any]],
)
async def leave_group(
    workspace_id: UUID,
    group_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await group_scripts.remove_member(
        db, workspace_id, group_id, current_user.id, current_user.id
    )
    return ok({"left": True}, request)


@router.post(
    "/workspaces/{workspace_id}/groups/{group_id}/members/{user_id}/approve",
    summary="批准群组加入申请",
    response_model=ApiResponse[GroupJoinResponse],
)
async def approve_group_member(
    workspace_id: UUID,
    group_id: UUID,
    user_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await group_scripts.approve_member(
        db, workspace_id, group_id, user_id, current_user.id
    )
    return ok(member, request)


@router.delete(
    "/workspaces/{workspace_id}/groups/{group_id}/members/{user_id}/request",
    summary="拒绝群组加入申请",
    response_model=ApiResponse[dict[str, Any]],
)
async def reject_group_member(
    workspace_id: UUID,
    group_id: UUID,
    user_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await group_scripts.reject_member(
        db, workspace_id, group_id, user_id, current_user.id
    )
    return ok({"rejected": True}, request)


@router.patch(
    "/workspaces/{workspace_id}/groups/{group_id}/members/{user_id}/role",
    summary="更新群组成员角色",
    response_model=ApiResponse[GroupJoinResponse],
)
async def update_group_member_role(
    workspace_id: UUID,
    group_id: UUID,
    user_id: UUID,
    payload: GroupMemberRoleUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await group_scripts.update_member_role(
        db,
        workspace_id,
        group_id,
        user_id,
        payload.role,
        current_user.id,
    )
    return ok(member, request)


@router.delete(
    "/workspaces/{workspace_id}/groups/{group_id}/members/{user_id}",
    summary="移除群组成员",
    response_model=ApiResponse[dict[str, Any]],
)
async def remove_group_member(
    workspace_id: UUID,
    group_id: UUID,
    user_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await group_scripts.remove_member(
        db, workspace_id, group_id, user_id, current_user.id
    )
    return ok({"removed": True}, request)


@router.post(
    "/workspaces/{workspace_id}/groups/{group_id}/owner",
    summary="转让群组负责人",
    response_model=ApiResponse[GroupResponse],
)
async def transfer_group_owner(
    workspace_id: UUID,
    group_id: UUID,
    payload: GroupOwnerTransferRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    group = await group_scripts.transfer_owner(
        db, workspace_id, group_id, payload.user_id, current_user.id
    )
    return ok(group, request)


@router.get(
    "/users/me/groups",
    summary="查询我在当前工作区加入的群组",
    response_model=ApiResponse[list[GroupResponse]],
)
async def list_my_groups(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    groups = await group_scripts.list_my_groups(db, workspace_id, current_user.id)
    return ok(groups, request)
