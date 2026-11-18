from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.responses import ApiResponse, ok
from permission import service as permission_scripts
from permission.schemas import (
    PermissionRuleCreateRequest,
    PermissionRuleDeleteResult,
    PermissionRuleResponse,
)

router = APIRouter()


@router.get(
    "",
    summary="查询权限规则",
    response_model=ApiResponse[list[PermissionRuleResponse]],
)
async def list_rules(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    scope: str | None = Query(default=None, description="按作用域过滤: global / session"),
    session_id: int | None = Query(default=None, description="按会话ID过滤"),
):
    rules = await uow.read(
        permission_scripts.list_rules, scope, session_id, current_user.id, workspace_id
    )
    return ok(rules, request)


@router.post(
    "",
    summary="新增或更新权限规则",
    response_model=ApiResponse[PermissionRuleResponse],
)
async def upsert_rule(
    payload: PermissionRuleCreateRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    rule = await uow.write(
        permission_scripts.upsert_rule, payload, current_user.id, workspace_id
    )
    return ok(rule, request)


@router.delete(
    "/{rule_id}",
    summary="删除权限规则",
    response_model=ApiResponse[PermissionRuleDeleteResult],
)
async def delete_rule(
    rule_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    deleted = await uow.write(
        permission_scripts.delete_rule, rule_id, current_user.id, workspace_id
    )
    return ok(PermissionRuleDeleteResult(deleted=deleted), request)
