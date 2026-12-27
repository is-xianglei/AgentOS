from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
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
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    scope: str | None = Query(default=None, description="按作用域过滤: global / session"),
    session_id: Annotated[UUID | None, Query(description="按会话ID过滤")] = None,
    *, db: DatabaseSession,
):
    rules = await permission_scripts.list_rules(
        db, scope, session_id, current_user.id, workspace_id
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
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    rule = await permission_scripts.upsert_rule(
        db, payload, current_user.id, workspace_id
    )
    return ok(rule, request)


@router.delete(
    "/{rule_id}",
    summary="删除权限规则",
    response_model=ApiResponse[PermissionRuleDeleteResult],
)
async def delete_rule(
    rule_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    deleted = await permission_scripts.delete_rule(
        db, rule_id, current_user.id, workspace_id
    )
    return ok(PermissionRuleDeleteResult(deleted=deleted), request)
