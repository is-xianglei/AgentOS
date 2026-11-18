from fastapi import APIRouter, Query, Request

from api.deps import CurrentAdmin, CurrentUser, UnitOfWorkDep
from core.responses import ApiResponse, ok
from user import service as user_scripts
from user.schemas import (
    UserChangePasswordRequest,
    UserCreateRequest,
    UserResponse,
    UserUpdateRequest,
)
from workspace import service as workspace_scripts
from workspace.schemas import WorkspaceResponse

router = APIRouter()
# 管理员接口的权限校验完全由 CurrentAdmin 依赖完成，路由函数本身不再使用 current_user。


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
    uow: UnitOfWorkDep,
):
    """获取当前用户加入的所有工作区列表，额外带上当前用户在该工作区中的角色。"""
    workspaces = await uow.read(workspace_scripts.list_my_workspaces, current_user.id)
    return ok(workspaces, request)


@router.patch("/me", summary="更新当前用户信息", response_model=ApiResponse[UserResponse])
async def update_current_user(
    payload: UserUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    uow: UnitOfWorkDep,
):
    """更新当前登录用户的信息"""
    user = await uow.write(
        user_scripts.update_user, current_user.id, payload.model_dump(exclude_unset=True)
    )
    return ok(user, request)


@router.post(
    "/me/change-password", summary="修改当前用户密码", response_model=ApiResponse[UserResponse]
)
async def change_current_user_password(
    payload: UserChangePasswordRequest,
    request: Request,
    current_user: CurrentUser,
    uow: UnitOfWorkDep,
):
    """修改当前登录用户的密码"""
    user = await uow.write(user_scripts.change_password, current_user.id, payload)
    return ok(user, request)


@router.delete("/me", summary="删除当前用户", response_model=ApiResponse[dict])
async def delete_current_user(
    request: Request,
    current_user: CurrentUser,
    uow: UnitOfWorkDep,
):
    """删除当前登录用户（软删除）"""
    await uow.write(user_scripts.delete_user, current_user.id)
    return ok({"deleted": True}, request)


@router.post("", summary="创建用户", response_model=ApiResponse[UserResponse])
async def create_user(
    payload: UserCreateRequest,
    request: Request,
    current_user: CurrentAdmin,
    uow: UnitOfWorkDep,
):
    """由当前工作区管理员创建用户；普通注册走认证域的公开注册接口。"""
    user = await uow.write(user_scripts.create_user, payload)
    return ok(user, request)


@router.get("", summary="查询用户列表", response_model=ApiResponse[list[UserResponse]])
async def list_users(
    request: Request,
    current_user: CurrentAdmin,
    uow: UnitOfWorkDep,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    """查询用户列表，仅当前工作区 owner/admin 可用。"""
    users = await uow.read(user_scripts.list_users, limit, offset)
    return ok(users, request)


@router.get("/{user_id}", summary="查询用户详情", response_model=ApiResponse[UserResponse])
async def get_user(
    user_id: int,
    request: Request,
    current_user: CurrentAdmin,
    uow: UnitOfWorkDep,
):
    """查询指定用户，仅当前工作区 owner/admin 可用。"""
    user = await uow.read(user_scripts.read_user, user_id)
    return ok(user, request)


@router.patch("/{user_id}", summary="更新用户信息", response_model=ApiResponse[UserResponse])
async def update_user(
    user_id: int,
    payload: UserUpdateRequest,
    request: Request,
    current_user: CurrentAdmin,
    uow: UnitOfWorkDep,
):
    """更新指定用户，仅当前工作区 owner/admin 可用。"""
    user = await uow.write(
        user_scripts.update_user, user_id, payload.model_dump(exclude_unset=True)
    )
    return ok(user, request)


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
    uow: UnitOfWorkDep,
):
    """修改指定用户密码，仅当前工作区 owner/admin 可用。"""
    user = await uow.write(user_scripts.change_password, user_id, payload)
    return ok(user, request)


@router.delete("/{user_id}", summary="删除用户", response_model=ApiResponse[dict])
async def delete_user(
    user_id: int,
    request: Request,
    current_user: CurrentAdmin,
    uow: UnitOfWorkDep,
):
    """删除指定用户，仅当前工作区 owner/admin 可用。"""
    await uow.write(user_scripts.delete_user, user_id)
    return ok({"deleted": True}, request)
