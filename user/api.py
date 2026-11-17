from typing import Annotated

from fastapi import APIRouter, Depends, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_admin_user, get_db
from core.responses import ApiResponse, ok
from user.models import UserRecord
from user.schemas import (
    UserChangePasswordRequest,
    UserCreateRequest,
    UserResponse,
    UserUpdateRequest,
)
from user.service import UserService
from workspace.schemas import WorkspaceResponse
from workspace.service import WorkspaceService

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]
# 管理员接口的权限校验完全由该依赖完成，路由函数本身不再使用 current_user。
CurrentAdmin = Annotated[UserRecord, Depends(get_current_admin_user)]


@router.get("/me", summary="获取当前用户信息", response_model=ApiResponse[UserResponse])
async def get_current_user_info(
    request: Request,
    current_user: CurrentUser,
):
    """获取当前登录用户的信息"""
    return ok(UserResponse.model_validate(current_user), request)


@router.get(
    "/me/workspaces",
    summary="获取当前用户的工作区列表",
    response_model=ApiResponse[list[WorkspaceResponse]],
)
async def get_current_user_workspaces(
    request: Request,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """获取当前用户加入的所有工作区列表"""
    memberships = await db.run_sync(
        lambda sync_db: WorkspaceService(sync_db).list_user_workspace_memberships(current_user.id)
    )
    # 返回的是工作区信息，额外带上当前用户在该工作区中的角色。
    workspaces: list[WorkspaceResponse] = []
    for member in memberships:
        response = WorkspaceResponse.model_validate(member.workspace)
        workspaces.append(response.model_copy(update={"membership_role": member.role}))
    return ok(workspaces, request)


@router.patch("/me", summary="更新当前用户信息", response_model=ApiResponse[UserResponse])
async def update_current_user(
    payload: UserUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """更新当前登录用户的信息"""
    user = await db.run_sync(
        lambda sync_db: UserService(sync_db).update_user(
            user_id=current_user.id,
            **payload.model_dump(exclude_unset=True),
        )
    )
    return ok(UserResponse.model_validate(user), request)


@router.post(
    "/me/change-password", summary="修改当前用户密码", response_model=ApiResponse[UserResponse]
)
async def change_current_user_password(
    payload: UserChangePasswordRequest,
    request: Request,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """修改当前登录用户的密码"""
    user = await db.run_sync(
        lambda sync_db: UserService(sync_db).change_password(
            user_id=current_user.id,
            old_password=payload.old_password,
            new_password=payload.new_password,
        )
    )
    return ok(UserResponse.model_validate(user), request)


@router.delete("/me", summary="删除当前用户", response_model=ApiResponse[dict])
async def delete_current_user(
    request: Request,
    current_user: CurrentUser,
    db: DatabaseSession,
):
    """删除当前登录用户（软删除）"""
    await db.run_sync(lambda sync_db: UserService(sync_db).delete_user(current_user.id))
    return ok({"deleted": True}, request)


@router.post("", summary="创建用户", response_model=ApiResponse[UserResponse])
async def create_user(
    payload: UserCreateRequest,
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
):
    """由当前工作区管理员创建用户；普通注册走认证域的公开注册接口。"""
    user = await db.run_sync(
        lambda sync_db: UserService(sync_db).create_user(
            username=payload.username,
            email=payload.email,
            password=payload.password,
            full_name=payload.full_name,
        )
    )
    return ok(UserResponse.model_validate(user), request)


@router.get("", summary="查询用户列表", response_model=ApiResponse[list[UserResponse]])
async def list_users(
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    """查询用户列表，仅当前工作区 owner/admin 可用。"""
    users = await db.run_sync(
        lambda sync_db: UserService(sync_db).list_users(limit=limit, offset=offset)
    )
    return ok([UserResponse.model_validate(user) for user in users], request)


@router.get("/{user_id}", summary="查询用户详情", response_model=ApiResponse[UserResponse])
async def get_user(
    user_id: int,
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
):
    """查询指定用户，仅当前工作区 owner/admin 可用。"""
    user = await db.run_sync(lambda sync_db: UserService(sync_db).get_user(user_id))
    return ok(UserResponse.model_validate(user), request)


@router.patch("/{user_id}", summary="更新用户信息", response_model=ApiResponse[UserResponse])
async def update_user(
    user_id: int,
    payload: UserUpdateRequest,
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
):
    """更新指定用户，仅当前工作区 owner/admin 可用。"""
    user = await db.run_sync(
        lambda sync_db: UserService(sync_db).update_user(
            user_id=user_id,
            **payload.model_dump(exclude_unset=True),
        )
    )
    return ok(UserResponse.model_validate(user), request)


@router.post(
    "/{user_id}/change-password",
    summary="修改密码",
    response_model=ApiResponse[UserResponse],
)
async def change_password(
    user_id: int,
    payload: UserChangePasswordRequest,
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
):
    """修改指定用户密码，仅当前工作区 owner/admin 可用。"""
    user = await db.run_sync(
        lambda sync_db: UserService(sync_db).change_password(
            user_id=user_id,
            old_password=payload.old_password,
            new_password=payload.new_password,
        )
    )
    return ok(UserResponse.model_validate(user), request)


@router.delete("/{user_id}", summary="删除用户", response_model=ApiResponse[dict])
async def delete_user(
    user_id: int,
    request: Request,
    current_user: CurrentAdmin,
    db: DatabaseSession,
):
    """删除指定用户，仅当前工作区 owner/admin 可用。"""
    await db.run_sync(lambda sync_db: UserService(sync_db).delete_user(user_id))
    return ok({"deleted": True}, request)
