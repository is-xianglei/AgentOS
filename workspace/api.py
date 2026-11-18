from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.errors import AgentException
from core.responses import ApiResponse, ok
from workspace import service as workspace_scripts
from workspace.schemas import (
    WorkspaceCreateRequest,
    WorkspaceMemberDetailResponse,
    WorkspaceMemberInviteRequest,
    WorkspaceMemberResponse,
    WorkspaceMemberRoleUpdateRequest,
    WorkspaceResponse,
    WorkspaceUpdateRequest,
)

router = APIRouter()


def _require_path_workspace(workspace_id: int, current_workspace_id: int) -> None:
    """路径中的租户必须与 Token 的可信工作区一致。"""
    if workspace_id != current_workspace_id:
        raise AgentException.message("路径工作区与当前工作区不一致", status_code=403)


@router.post("", summary="创建工作区", response_model=ApiResponse[WorkspaceResponse])
async def create_workspace(
    payload: WorkspaceCreateRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
):
    workspace = await uow.write(workspace_scripts.create_workspace, current_user.id, payload)
    return ok(workspace, request)


@router.get("", summary="查询我的工作区", response_model=ApiResponse[list[WorkspaceResponse]])
async def list_workspaces(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    workspaces = await uow.read(workspace_scripts.list_my_workspaces, current_user.id)
    # 不可用的工作区已在 Service 中过滤，这里直接在内存中分页。
    return ok(workspaces[offset : offset + limit], request)


@router.get(
    "/{workspace_id}",
    summary="查询工作区详情",
    response_model=ApiResponse[WorkspaceResponse],
)
async def get_workspace(
    workspace_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    workspace = await uow.read(workspace_scripts.read_workspace, workspace_id, current_user.id)
    return ok(workspace, request)


@router.patch(
    "/{workspace_id}",
    summary="更新工作区信息",
    response_model=ApiResponse[WorkspaceResponse],
)
async def update_workspace(
    workspace_id: int,
    payload: WorkspaceUpdateRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    workspace = await uow.write(
        workspace_scripts.update_workspace,
        workspace_id,
        current_user.id,
        payload.model_dump(exclude_unset=True),
    )
    return ok(workspace, request)


@router.delete("/{workspace_id}", summary="删除工作区", response_model=ApiResponse[dict])
async def delete_workspace(
    workspace_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await uow.write(workspace_scripts.delete_workspace, workspace_id, current_user.id)
    return ok({"deleted": True}, request)


@router.get(
    "/{workspace_id}/members",
    summary="查询工作区成员列表",
    response_model=ApiResponse[list[WorkspaceMemberDetailResponse]],
)
async def list_members(
    workspace_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    members = await uow.read(
        workspace_scripts.list_workspace_members, workspace_id, current_user.id
    )
    return ok(members, request)


@router.post(
    "/{workspace_id}/members/invite",
    summary="邀请成员加入工作区",
    response_model=ApiResponse[WorkspaceMemberResponse],
)
async def invite_member(
    workspace_id: int,
    payload: WorkspaceMemberInviteRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await uow.write(
        workspace_scripts.invite_member,
        workspace_id,
        current_user.id,
        str(payload.email),
        payload.role,
    )
    return ok(member, request)


@router.post(
    "/{workspace_id}/members/accept",
    summary="接受工作区邀请",
    response_model=ApiResponse[WorkspaceMemberResponse],
)
async def accept_invite(
    workspace_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
):
    member = await uow.write(workspace_scripts.accept_invite, workspace_id, current_user.id)
    return ok(member, request)


@router.patch(
    "/{workspace_id}/members/{user_id}/role",
    summary="更新工作区成员角色",
    response_model=ApiResponse[WorkspaceMemberResponse],
)
async def update_member_role(
    workspace_id: int,
    user_id: int,
    payload: WorkspaceMemberRoleUpdateRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await uow.write(
        workspace_scripts.update_member_role,
        workspace_id,
        user_id,
        payload.role,
        current_user.id,
    )
    return ok(member, request)


@router.delete(
    "/{workspace_id}/members/{user_id}",
    summary="移除工作区成员",
    response_model=ApiResponse[dict],
)
async def remove_member(
    workspace_id: int,
    user_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await uow.write(workspace_scripts.remove_member, workspace_id, user_id, current_user.id)
    return ok({"removed": True}, request)
