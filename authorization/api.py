"""角色与权限目录。路径工作区必须与当前登录工作区一致。"""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.routing import APIRoute

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from api.pagination import Pagination
from authorization.endpoints import ENDPOINTS, SCOPED_ENDPOINTS
from authorization.schemas import (
    MemberRolesUpdateRequest,
    PermissionDetailResponse,
    PermissionEndpointResponse,
    RoleCreateRequest,
    RoleMemberResponse,
    RoleMembersUpdateRequest,
    RoleResponse,
    RoleSummary,
    RoleUpdateRequest,
)
from authorization.service import AuthorizationService
from core.errors import AgentException
from core.responses import ApiResponse, PageResponse, ok
from workspace.service import WorkspaceService

router = APIRouter(prefix="/workspaces/{workspace_id}")


async def scoped_workspace(workspace_id: UUID, current: CurrentWorkspaceId) -> UUID:
    if workspace_id != current:
        raise AgentException.message("工作区与当前登录身份不一致", status_code=403)
    return current


Workspace = Annotated[UUID, Depends(scoped_workspace)]


def _permission_endpoints(request: Request) -> dict[str, list[PermissionEndpointResponse]]:
    """只展示实际挂载且已登记的接口，使用包含路由前缀的路径模板。"""
    result: dict[str, list[PermissionEndpointResponse]] = {}
    for route in request.app.routes:
        if not isinstance(route, APIRoute) or not route.include_in_schema:
            continue
        module = route.endpoint.__module__
        name = route.endpoint.__name__
        codes = SCOPED_ENDPOINTS.get(module, {}).get(name)
        if codes is None:
            rules = ENDPOINTS.get(module, {})
            codes = tuple(code for code, names in rules.items() if name in names)
        for code in codes:
            for method in sorted(route.methods):
                endpoint = PermissionEndpointResponse(method=method, path=route.path_format)
                result.setdefault(code.value, []).append(endpoint)
    return result


@router.get("/permissions", response_model=ApiResponse[list[PermissionDetailResponse]])
async def list_permissions(
    request: Request, scope: Workspace, user: CurrentUser, db: DatabaseSession
) -> dict[str, Any]:
    permissions = await AuthorizationService(db).list_permissions(scope, user.id)
    endpoints = _permission_endpoints(request)
    details = [
        PermissionDetailResponse(**item.model_dump(), endpoints=endpoints.get(item.code, []))
        for item in permissions
    ]
    return ok(details, request)


@router.get("/roles", response_model=ApiResponse[PageResponse[RoleResponse]])
async def list_roles(
    request: Request,
    scope: Workspace,
    user: CurrentUser,
    db: DatabaseSession,
    pagination: Pagination,
) -> dict[str, Any]:
    page = await AuthorizationService(db).list_roles(
        scope, user.id, limit=pagination.limit, offset=pagination.offset
    )
    return ok(page, request)


@router.post("/roles", response_model=ApiResponse[RoleResponse])
async def create_role(
    payload: RoleCreateRequest, request: Request, scope: Workspace, user: CurrentUser,
    db: DatabaseSession,
) -> dict[str, Any]:
    return ok(await AuthorizationService(db).create_role(scope, user.id, payload), request)


@router.put("/roles/{role_id}", response_model=ApiResponse[RoleResponse])
async def update_role(
    role_id: UUID, payload: RoleUpdateRequest, request: Request, scope: Workspace,
    user: CurrentUser, db: DatabaseSession,
) -> dict[str, Any]:
    role = await AuthorizationService(db).update_role(scope, user.id, role_id, payload)
    return ok(role, request)


@router.delete("/roles/{role_id}", response_model=ApiResponse[dict[str, bool]])
async def delete_role(
    role_id: UUID, request: Request, scope: Workspace, user: CurrentUser, db: DatabaseSession,
) -> dict[str, Any]:
    await AuthorizationService(db).delete_role(scope, user.id, role_id)
    return ok({"deleted": True}, request)


@router.put("/members/{user_id}/roles", response_model=ApiResponse[list[RoleSummary]])
async def set_member_roles(
    user_id: UUID, payload: MemberRolesUpdateRequest, request: Request, scope: Workspace,
    user: CurrentUser, db: DatabaseSession,
) -> dict[str, Any]:
    roles = await WorkspaceService(db).set_member_roles(scope, user_id, user.id, payload.role_ids)
    return ok(roles, request)


@router.get("/roles/{role_id}/members", response_model=ApiResponse[list[RoleMemberResponse]])
async def list_role_members(
    role_id: UUID,
    request: Request,
    scope: Workspace,
    user: CurrentUser,
    db: DatabaseSession,
) -> dict[str, Any]:
    members = await AuthorizationService(db).list_role_members(scope, user.id, role_id)
    return ok(members, request)


@router.put("/roles/{role_id}/members", response_model=ApiResponse[list[RoleMemberResponse]])
async def replace_role_members(
    role_id: UUID,
    payload: RoleMembersUpdateRequest,
    request: Request,
    scope: Workspace,
    user: CurrentUser,
    db: DatabaseSession,
) -> dict[str, Any]:
    members = await AuthorizationService(db).replace_role_members(
        scope,
        user.id,
        role_id,
        payload.user_ids,
    )
    return ok(members, request)
