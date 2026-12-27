from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from api.pagination import Pagination
from core.errors import AgentException
from core.responses import ApiResponse, PageResponse, ok
from department import service as department_scripts
from department.schemas import (
    DepartmentAssignmentResponse,
    DepartmentBatchStatusRequest,
    DepartmentBatchStatusResponse,
    DepartmentCreateRequest,
    DepartmentDeleteResult,
    DepartmentMemberResponse,
    DepartmentResponse,
    DepartmentSetMemberRequest,
    DepartmentTreeResponse,
    DepartmentUpdateRequest,
)
from department.service import DepartmentUpdateFields

router = APIRouter()


def _require_current_workspace(workspace_id: UUID, current_workspace_id: UUID) -> None:
    """路径中的工作区必须与 Token 中的可信工作区一致，防止越权访问其他工作区。"""
    if workspace_id != current_workspace_id:
        raise AgentException.message("路径工作区与当前工作区不一致", status_code=403)


@router.post(
    "/{workspace_id}/departments",
    summary="创建部门",
    response_model=ApiResponse[DepartmentResponse],
)
async def create_department(
    workspace_id: UUID,
    payload: DepartmentCreateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    department = await department_scripts.create_department(
        db, workspace_id, current_user.id, payload
    )
    return ok(department, request)


@router.get(
    "/{workspace_id}/departments",
    summary="查询部门列表",
    response_model=ApiResponse[PageResponse[DepartmentResponse]],
)
async def list_departments(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    pagination: Pagination,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    page = await department_scripts.list_departments(
        db,
        workspace_id,
        current_user.id,
        limit=pagination.limit,
        offset=pagination.offset,
    )
    return ok(page, request)


@router.get(
    "/{workspace_id}/departments/tree",
    summary="查询部门树",
    response_model=ApiResponse[list[DepartmentTreeResponse]],
)
async def get_department_tree(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    tree = await department_scripts.read_department_tree(db, workspace_id, current_user.id)
    return ok(tree, request)


@router.post(
    "/{workspace_id}/departments/batch-status",
    summary="批量启停部门",
    description="仅更新选中的部门，不级联修改子部门。部门不存在时整批不更新。",
    response_model=ApiResponse[DepartmentBatchStatusResponse],
)
async def batch_update_department_status(
    workspace_id: UUID,
    payload: DepartmentBatchStatusRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    updated_count = await department_scripts.batch_update_status(
        db,
        workspace_id,
        current_user.id,
        payload.ids,
        payload.is_active,
    )
    return ok(DepartmentBatchStatusResponse(updated_count=updated_count), request)


@router.get(
    "/{workspace_id}/departments/{department_id}",
    summary="查询部门详情",
    response_model=ApiResponse[DepartmentResponse],
)
async def get_department(
    workspace_id: UUID,
    department_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    department = await department_scripts.read_department(
        db, workspace_id, department_id, current_user.id
    )
    return ok(department, request)


@router.patch(
    "/{workspace_id}/departments/{department_id}",
    summary="更新部门",
    response_model=ApiResponse[DepartmentResponse],
)
async def update_department(
    workspace_id: UUID,
    department_id: UUID,
    payload: DepartmentUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    # 只传客户端显式提交的字段，显式提交 null 的可空字段会被清空。
    updates: DepartmentUpdateFields = {}
    if "parent_id" in payload.model_fields_set:
        updates["parent_id"] = payload.parent_id
    if payload.name is not None:
        updates["name"] = payload.name
    if "code" in payload.model_fields_set:
        updates["code"] = payload.code
    if "description" in payload.model_fields_set:
        updates["description"] = payload.description
    if "manager_id" in payload.model_fields_set:
        updates["manager_id"] = payload.manager_id
    if payload.sort_order is not None:
        updates["sort_order"] = payload.sort_order
    if payload.is_active is not None:
        updates["is_active"] = payload.is_active
    department = await department_scripts.update_department(
        db,
        workspace_id,
        department_id,
        current_user.id,
        updates,
    )
    return ok(department, request)


@router.delete(
    "/{workspace_id}/departments/{department_id}",
    summary="删除部门",
    response_model=ApiResponse[DepartmentDeleteResult],
)
async def delete_department(
    workspace_id: UUID,
    department_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    await department_scripts.delete_department(
        db, workspace_id, department_id, current_user.id
    )
    return ok(DepartmentDeleteResult(deleted=True), request)


@router.get(
    "/{workspace_id}/departments/{department_id}/ancestors",
    summary="查询祖先部门",
    response_model=ApiResponse[list[DepartmentResponse]],
)
async def list_department_ancestors(
    workspace_id: UUID,
    department_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    departments = await department_scripts.list_ancestors(
        db, workspace_id, department_id, current_user.id
    )
    return ok(departments, request)


@router.get(
    "/{workspace_id}/departments/{department_id}/descendants",
    summary="查询子孙部门",
    response_model=ApiResponse[list[DepartmentResponse]],
)
async def list_department_descendants(
    workspace_id: UUID,
    department_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    departments = await department_scripts.list_descendants(
        db, workspace_id, department_id, current_user.id
    )
    return ok(departments, request)


@router.get(
    "/{workspace_id}/departments/{department_id}/members",
    summary="查询部门成员",
    response_model=ApiResponse[list[DepartmentMemberResponse]],
)
async def list_department_members(
    workspace_id: UUID,
    department_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    include_descendants: bool = Query(default=False, description="是否包含子孙部门成员"),
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    members = await department_scripts.list_department_members(
        db,
        workspace_id,
        department_id,
        current_user.id,
        include_descendants,
    )
    return ok(members, request)


@router.post(
    "/{workspace_id}/members/{user_id}/department",
    summary="设置成员部门",
    response_model=ApiResponse[DepartmentAssignmentResponse],
)
async def set_member_department(
    workspace_id: UUID,
    user_id: UUID,
    payload: DepartmentSetMemberRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_current_workspace(workspace_id, current_workspace_id)
    member = await department_scripts.set_member_department(
        db,
        workspace_id,
        user_id,
        current_user.id,
        payload.department_id,
        payload.job_title,
    )
    return ok(member, request)
