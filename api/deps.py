"""HTTP 请求的公共依赖：工作单元网关、鉴权读脚本与按请求装配的应用层入口。

请求不持有数据库会话（docs/short-transaction-design.md §5.6）：数据库只经 get_uow 给出的网关执行事务脚本，
鉴权依赖各是一个读脚本。get_db 只剩 get_agent_service 在用（发言准入与轮次取消仍借请求会话，§18 第 10 步后半收口）。
"""

from typing import Annotated

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from auth import service as auth_scripts
from auth.actions import access_token_workspace_id, read_access_token
from auth.service import AuthenticatedUser
from core.config import settings
from core.errors import AgentException
from database.engine import get_db
from harness.app.agent_service import AgentService
from harness.app.mcp_admin import McpAdminService
from harness.app.uow_port import DetachedUnitOfWork, RequestUnitOfWork
from harness.bootstrap import default_harness
from workspace import service as workspace_scripts

security = HTTPBearer(auto_error=False)
SecurityCredentials = Annotated[HTTPAuthorizationCredentials | None, Depends(security)]
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]


async def get_uow() -> DetachedUnitOfWork:
    """请求的数据库入口：不属于任何执行的工作单元网关，经组装根构造。

    HTTP 接口不代表任何运行，写脚本产生不了事件与唤醒提示；要唤醒运行的写（人工交互的决定与取消）
    经运行时持有的请求网关执行。
    """
    return default_harness().detached_uow()


UnitOfWorkDep = Annotated[DetachedUnitOfWork, Depends(get_uow)]


async def get_request_uow() -> RequestUnitOfWork:
    """请求里要唤醒运行的写入口（建会话、发言准入、人工交互的决定与取消、轮次取消），经组装根构造。

    不属于任何执行：没有围栏与事件出口，写脚本交回的唤醒提示提交后交给本进程调度器。
    """
    return default_harness().request_uow()


RequestUnitOfWorkDep = Annotated[RequestUnitOfWork, Depends(get_request_uow)]


async def get_current_user(
    credentials: SecurityCredentials,
    uow: UnitOfWorkDep,
) -> AuthenticatedUser:
    """校验 Bearer Access Token 并经读脚本取用户；认证失败统一改写为 401，文案沿用原错误。"""
    if credentials is None:
        raise AgentException.message("缺少认证凭据", status_code=401)
    try:
        user_id = read_access_token(credentials.credentials)
        return await uow.read(auth_scripts.authenticate, user_id)
    except AgentException as exc:
        raise AgentException.message(
            exc.message,
            exc.details,
            status_code=401,
        ) from exc


async def get_current_active_user(
    current_user: Annotated[AuthenticatedUser, Depends(get_current_user)],
) -> AuthenticatedUser:
    """要求用户未删除、未停用。

    get_current_user 已拒绝这两种用户（报 401）；这里作为纵深防御保留，报 403。
    """
    if current_user.is_deleted:
        raise AgentException.message("用户账号已被删除", status_code=403)
    if current_user.suspended:
        raise AgentException.message("用户账号已被禁用", status_code=403)
    return current_user


CurrentUser = Annotated[AuthenticatedUser, Depends(get_current_active_user)]


async def get_current_workspace_id(
    credentials: SecurityCredentials,
    current_user: CurrentUser,
    uow: UnitOfWorkDep,
) -> int:
    """解析当前工作区，并经读脚本实时校验用户仍是有效成员。"""
    if credentials is None:
        raise AgentException.message("缺少认证凭据", status_code=401)
    # 签名与用户状态已由 get_current_user 校验，这里再解码一次取工作区。
    workspace_id = access_token_workspace_id(credentials.credentials)

    # 已认证但不再是该工作区的有效成员，按无权访问返回 403。
    try:
        await uow.read(workspace_scripts.check_active_member, workspace_id, current_user.id)
    except AgentException as exc:
        raise AgentException.message(
            exc.message,
            exc.details,
            status_code=403,
        ) from exc
    return workspace_id


CurrentWorkspaceId = Annotated[int, Depends(get_current_workspace_id)]


async def get_current_admin_user(
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    uow: UnitOfWorkDep,
) -> AuthenticatedUser:
    """经读脚本校验当前用户是当前工作区的 owner 或 admin。"""
    await uow.read(
        workspace_scripts.check_workspace_role,
        workspace_id,
        current_user.id,
        frozenset({"owner", "admin"}),
    )
    return current_user


CurrentAdmin = Annotated[AuthenticatedUser, Depends(get_current_admin_user)]


async def get_current_platform_admin(current_user: CurrentUser) -> AuthenticatedUser:
    """校验当前用户是平台管理员；这是平台级权限，不看当前工作区。"""
    if not current_user.is_platform_admin:
        raise AgentException.message("需要平台管理员权限", status_code=403)
    return current_user


PlatformAdmin = Annotated[AuthenticatedUser, Depends(get_current_platform_admin)]


async def get_agent_service(
    db: DatabaseSession,
    requests: RequestUnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> AgentService:
    """按请求经组装根装配 AgentService：运行时绑定本次请求的可信用户、工作区与请求网关（轮次取消经它）。

    具体的运行时类只在组装根 harness/bootstrap.py 出现，路由只认 AgentService。
    """
    return default_harness().agent_service(
        db,
        requests=requests,
        user_id=current_user.id,
        workspace_id=workspace_id,
    )


async def get_mcp_admin_service(
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> McpAdminService:
    """按请求经组装根装配 MCP 管理入口：server 配置读写经请求的网关；MCP 总开关关闭时管理接口一律不可用。"""
    if not settings.mcp_enabled:
        raise AgentException.message("MCP 功能未启用（AGENTOS_MCP_ENABLED=false）", status_code=403)
    return default_harness().mcp_admin_service(
        uow,
        user_id=current_user.id,
        workspace_id=workspace_id,
    )


__all__ = [
    "CurrentAdmin",
    "CurrentUser",
    "CurrentWorkspaceId",
    "PlatformAdmin",
    "RequestUnitOfWorkDep",
    "UnitOfWorkDep",
    "get_agent_service",
    "get_current_active_user",
    "get_current_admin_user",
    "get_current_platform_admin",
    "get_current_user",
    "get_current_workspace_id",
    "get_db",
    "get_mcp_admin_service",
    "get_request_uow",
    "get_uow",
]
