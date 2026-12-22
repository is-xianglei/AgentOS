"""HTTP 请求的公共依赖：数据库会话、鉴权与按请求装配的应用层入口。"""

from typing import Annotated
from uuid import UUID

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from auth import service as auth_scripts
from auth.actions import access_token_workspace_id, read_access_token
from auth.service import AuthenticatedUser
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.engine import get_db
from harness.app.agent_service import AgentService
from harness.app.mcp_admin import McpAdminService
from harness.app.ports import ModelResolver
from harness.bootstrap import default_harness
from runtime.lead_context import ContextWindowEstimator
from workspace import service as workspace_scripts

security = HTTPBearer(auto_error=False)
SecurityCredentials = Annotated[HTTPAuthorizationCredentials | None, Depends(security)]
DatabaseSession = Annotated[AsyncSession, Depends(get_db, scope="function")]


async def get_current_user(
    credentials: SecurityCredentials,
    db: DatabaseSession,
) -> AuthenticatedUser:
    """校验 Bearer Access Token 并读取用户；认证失败统一改写为 401。"""
    if credentials is None:
        raise AgentException.message("缺少认证凭据", status_code=401)
    try:
        user_id = read_access_token(credentials.credentials)
        return await auth_scripts.authenticate(db, user_id)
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
    request: Request,
    credentials: SecurityCredentials,
    current_user: CurrentUser,
    db: DatabaseSession,
) -> UUID:
    """解析当前工作区，并实时校验用户仍是有效成员。"""
    if credentials is None:
        raise AgentException.message("缺少认证凭据", status_code=401)
    # 签名与用户状态已由 get_current_user 校验，这里再解码一次取工作区。
    workspace_id = access_token_workspace_id(credentials.credentials)

    # 已认证但不再是该工作区的有效成员，按无权访问返回 403。
    try:
        endpoint = request.scope["endpoint"]
        permission = required_permission(endpoint.__module__, endpoint.__name__)
        if permission is None:
            await workspace_scripts.check_active_member(db, workspace_id, current_user.id)
        else:
            await AuthorizationService(db).require(workspace_id, current_user.id, permission)
    except AgentException as exc:
        raise AgentException.message(
            exc.message,
            exc.details,
            status_code=403,
        ) from exc
    return workspace_id


CurrentWorkspaceId = Annotated[UUID, Depends(get_current_workspace_id)]


async def get_current_admin_user(
    current_user: CurrentUser, workspace_id: CurrentWorkspaceId, db: DatabaseSession
) -> AuthenticatedUser:
    await AuthorizationService(db).require(workspace_id, current_user.id, Permission.ROLE_MANAGE)
    return current_user


CurrentAdmin = Annotated[AuthenticatedUser, Depends(get_current_admin_user)]


async def get_current_platform_admin(current_user: CurrentUser) -> AuthenticatedUser:
    """校验当前用户是平台管理员；这是平台级权限，不看当前工作区。"""
    if not current_user.is_platform_admin:
        raise AgentException.message("需要平台管理员权限", status_code=403)
    return current_user


PlatformAdmin = Annotated[AuthenticatedUser, Depends(get_current_platform_admin)]


async def get_agent_service(
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> AgentService:
    """按请求经组装根装配 AgentService：运行时绑定可信用户与工作区，不持有数据库会话。

    具体的运行时类只在组装根 harness/bootstrap.py 出现，路由只认 AgentService。
    """
    return default_harness().agent_service(
        user_id=current_user.id,
        workspace_id=workspace_id,
    )


async def get_model_resolver() -> ModelResolver:
    """从组装根取得场景模型解析器。"""
    return default_harness().model_resolver()


async def get_context_window_estimator(
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> ContextWindowEstimator:
    """装配使用当前请求身份的主 Agent 输入估算入口。"""
    runtime = default_harness().agent_runtime(user_id=current_user.id, workspace_id=workspace_id)
    return runtime.estimate_compacted_context


async def get_mcp_admin_service(
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> McpAdminService:
    """按请求经组装根装配 MCP 管理入口；MCP 总开关关闭时管理接口一律不可用。"""
    if not settings.mcp_enabled:
        raise AgentException.message("MCP 功能未启用（AGENTOS_MCP_ENABLED=false）", status_code=403)
    return default_harness().mcp_admin_service(
        db=db,
        user_id=current_user.id,
        workspace_id=workspace_id,
    )


__all__ = [
    "CurrentAdmin",
    "CurrentUser",
    "CurrentWorkspaceId",
    "DatabaseSession",
    "PlatformAdmin",
    "get_agent_service",
    "get_context_window_estimator",
    "get_current_active_user",
    "get_current_admin_user",
    "get_current_platform_admin",
    "get_current_user",
    "get_current_workspace_id",
    "get_mcp_admin_service",
    "get_model_resolver",
    "get_db",
]
