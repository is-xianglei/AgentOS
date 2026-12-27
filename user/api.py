from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentAdmin, CurrentUser, CurrentWorkspaceId, DatabaseSession, PlatformAdmin
from core.responses import ApiResponse, ok
from user import service as user_scripts
from user.schemas import (
    UserChangePasswordRequest,
    UserCreateRequest,
    UserListRequest,
    UserResponse,
    UserUpdateRequest,
)
from workspace import service as workspace_scripts
from workspace.schemas import WorkspaceJoinRequestSelfResponse, WorkspaceResponse

router = APIRouter()


@router.get("/me", summary="获取当前用户信息", response_model=ApiResponse[UserResponse])
async def get_current_user_info(
    request: Request,
    current_user: CurrentUser,
):
    """获取当前登录用户的信息"""
    return ok(current_user.profile, request)


@router.get(
    "/me/workspaces",
    summary="获取当前用户的工作区列表",
    response_model=ApiResponse[list[WorkspaceResponse]],
)
async def get_current_user_workspaces(
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    """获取当前用户加入的所有工作区列表，额外带上当前用户在该工作区中的角色。"""
    workspaces = await workspace_scripts.list_my_workspaces(db, current_user.id)
    return ok(workspaces, request)


@router.get(
    "/me/workspace-join-requests",
    summary="查询当前用户的工作区加入申请",
    response_model=ApiResponse[list[WorkspaceJoinRequestSelfResponse]],
)
async def get_current_user_workspace_join_requests(
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    requests = await workspace_scripts.list_my_join_requests(db, current_user.id)
    return ok(requests, request)


@router.patch("/me", summary="更新当前用户信息", response_model=ApiResponse[UserResponse])
async def update_current_user(
    payload: UserUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    """更新当前登录用户的信息"""
    changes = payload.model_dump(mode="json", exclude_unset=True)
    user = await user_scripts.update_user(db, current_user.id, changes)
    return ok(user, request)


@router.post(
    "/me/change-password", summary="修改当前用户密码", response_model=ApiResponse[UserResponse]
)
async def change_current_user_password(
    payload: UserChangePasswordRequest,
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    """修改当前登录用户的密码"""
    user = await user_scripts.change_password(db, current_user.id, payload)
    return ok(user, request)


@router.delete("/me", summary="删除当前用户", response_model=ApiResponse[dict[str, Any]])
async def delete_current_user(
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    """删除当前登录用户（软删除）"""
    await user_scripts.delete_user(db, current_user.id)
    return ok({"deleted": True}, request)


@router.post("", summary="创建用户", response_model=ApiResponse[UserResponse])
async def create_user(
    payload: UserCreateRequest,
    request: Request,
    current_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    """由平台管理员创建用户；普通注册走认证域的公开注册接口。"""
    user = await user_scripts.create_user(db, payload)
    return ok(user, request)


@router.get("", summary="查询用户列表", response_model=ApiResponse[list[UserResponse]])
async def list_users(
    request: Request,
    current_user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
    query: Annotated[UserListRequest, Query()],
    *,
    db: DatabaseSession,
) -> dict[str, Any]:
    """工作区管理员查看本工作区成员，平台管理员可查全局用户目录。"""
    users = await user_scripts.list_users(
        db,
        query,
        workspace_id=workspace_id,
        actor_user_id=current_user.id,
        include_platform_directory=current_user.is_platform_admin,
    )
    return ok(users, request)


@router.get("/{user_id}", summary="查询用户详情", response_model=ApiResponse[UserResponse])
async def get_user(
    user_id: UUID,
    request: Request,
    current_user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    """查询指定用户，仅工作区管理员可用。"""
    scope = None if current_user.is_platform_admin else workspace_id
    user = await user_scripts.read_user(db, user_id, workspace_id=scope)
    return ok(user, request)


@router.patch("/{user_id}", summary="更新用户信息", response_model=ApiResponse[UserResponse])
async def update_user(
    user_id: UUID,
    payload: UserUpdateRequest,
    request: Request,
    current_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    """更新指定用户，仅平台管理员可用。"""
    changes = payload.model_dump(mode="json", exclude_unset=True)
    user = await user_scripts.update_user(db, user_id, changes)
    return ok(user, request)


@router.post(
    "/{user_id}/change-password",
    summary="修改密码",
    response_model=ApiResponse[UserResponse],
)
async def change_password(
    user_id: UUID,
    payload: UserChangePasswordRequest,
    request: Request,
    current_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    """修改指定用户密码，仅平台管理员可用。"""
    user = await user_scripts.change_password(db, user_id, payload)
    return ok(user, request)


@router.delete("/{user_id}", summary="删除用户", response_model=ApiResponse[dict[str, Any]])
async def delete_user(
    user_id: UUID,
    request: Request,
    current_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    """删除指定用户，仅平台管理员可用。"""
    await user_scripts.delete_user(db, user_id)
    return ok({"deleted": True}, request)
