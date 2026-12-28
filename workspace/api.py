from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Query, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession, PlatformAdmin
from api.pagination import PageLimit, PageOffset
from core.errors import AgentException
from core.responses import ApiResponse, ok
from workspace import actions as workspace_actions
from workspace import service as workspace_scripts
from workspace.schemas import (
    WorkspaceCreateRequest,
    WorkspaceInvitationCreatedResponse,
    WorkspaceInvitationCreateRequest,
    WorkspaceInvitationEmailRequest,
    WorkspaceInvitationEmailResponse,
    WorkspaceInvitationLinkPageResponse,
    WorkspaceInvitationPreviewResponse,
    WorkspaceInvitationTokenRequest,
    WorkspaceJoinRequestPageResponse,
    WorkspaceJoinRequestResponse,
    WorkspaceJoinRequestReviewRequest,
    WorkspaceMemberInviteRequest,
    WorkspaceMemberPageResponse,
    WorkspaceMemberResponse,
    WorkspaceMemorySettings,
    WorkspaceResponse,
    WorkspaceUpdateRequest,
)

router = APIRouter()
public_router = APIRouter()


def _require_path_workspace(workspace_id: UUID, current_workspace_id: UUID) -> None:
    """路径中的租户必须与 Token 的可信工作区一致。"""
    if workspace_id != current_workspace_id:
        raise AgentException.message("路径工作区与当前工作区不一致", status_code=403)


@router.post("", summary="创建工作区", response_model=ApiResponse[WorkspaceResponse])
async def create_workspace(
    payload: WorkspaceCreateRequest,
    request: Request,
    current_user: PlatformAdmin,
    *, db: DatabaseSession,
):
    workspace = await workspace_scripts.create_workspace(db, current_user.id, payload)
    return ok(workspace, request)


@router.get(
    "/{workspace_id}/memory-settings",
    summary="读取工作区长期记忆设置",
    response_model=ApiResponse[WorkspaceMemorySettings],
)
async def get_memory_settings(
    workspace_id: UUID,
    request: Request,
    current_workspace_id: CurrentWorkspaceId,
    db: DatabaseSession,
) -> dict[str, Any]:
    _require_path_workspace(workspace_id, current_workspace_id)
    policy = await workspace_scripts.WorkspaceService(db).get_memory_settings(workspace_id)
    return ok(policy, request)


@router.put(
    "/{workspace_id}/memory-settings",
    summary="保存工作区长期记忆设置",
    response_model=ApiResponse[WorkspaceMemorySettings],
)
async def save_memory_settings(
    workspace_id: UUID,
    payload: WorkspaceMemorySettings,
    request: Request,
    current_workspace_id: CurrentWorkspaceId,
    db: DatabaseSession,
) -> dict[str, Any]:
    _require_path_workspace(workspace_id, current_workspace_id)
    service = workspace_scripts.WorkspaceService(db)
    policy = await service.save_memory_settings(workspace_id, payload)
    return ok(policy, request)


@router.get("", summary="查询我的工作区", response_model=ApiResponse[list[WorkspaceResponse]])
async def list_workspaces(
    request: Request,
    current_user: CurrentUser,
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    *, db: DatabaseSession,
):
    workspaces = await workspace_scripts.list_my_workspaces(db, current_user.id)
    # 不可用的工作区已在 Service 中过滤，这里直接在内存中分页。
    return ok(workspaces[offset : offset + limit], request)


@router.get(
    "/{workspace_id}",
    summary="查询工作区详情",
    response_model=ApiResponse[WorkspaceResponse],
)
async def get_workspace(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    workspace = await workspace_scripts.read_workspace(db, workspace_id, current_user.id)
    return ok(workspace, request)


@router.patch(
    "/{workspace_id}",
    summary="更新工作区信息",
    response_model=ApiResponse[WorkspaceResponse],
)
async def update_workspace(
    workspace_id: UUID,
    payload: WorkspaceUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    workspace = await workspace_scripts.update_workspace(
        db,
        workspace_id,
        current_user.id,
        payload.model_dump(exclude_unset=True),
    )
    return ok(workspace, request)


@router.delete("/{workspace_id}", summary="删除工作区", response_model=ApiResponse[dict[str, Any]])
async def delete_workspace(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await workspace_scripts.delete_workspace(db, workspace_id, current_user.id)
    return ok({"deleted": True}, request)


@router.get(
    "/{workspace_id}/members",
    summary="查询工作区成员列表",
    response_model=ApiResponse[WorkspaceMemberPageResponse],
)
async def list_members(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    department_id: UUID | None = None,
    include_descendants: bool = Query(default=False),
    group_id: UUID | None = None,
    keyword: str | None = Query(default=None, max_length=128),
    status: Literal["joined", "pending"] | None = Query(default=None),
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    members = await workspace_scripts.list_workspace_members(
        db,
        workspace_id,
        current_user.id,
        department_id=department_id,
        include_descendants=include_descendants,
        group_id=group_id,
        keyword=keyword,
        status=status,
        limit=limit,
        offset=offset,
    )
    return ok(members, request)


@router.post(
    "/{workspace_id}/members/invite",
    summary="邀请成员加入工作区",
    response_model=ApiResponse[WorkspaceMemberResponse],
)
async def invite_member(
    workspace_id: UUID,
    payload: WorkspaceMemberInviteRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    member = await workspace_scripts.invite_member(
        db,
        workspace_id,
        current_user.id,
        str(payload.email),
    )
    return ok(member, request)


@router.post(
    "/{workspace_id}/members/accept",
    summary="接受工作区邀请",
    response_model=ApiResponse[WorkspaceMemberResponse],
)
async def accept_invite(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    member = await workspace_scripts.accept_invite(db, workspace_id, current_user.id)
    return ok(member, request)


@router.delete(
    "/{workspace_id}/members/{user_id}",
    summary="移除工作区成员",
    response_model=ApiResponse[dict[str, Any]],
)
async def remove_member(
    workspace_id: UUID,
    user_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await workspace_scripts.remove_member(db, workspace_id, user_id, current_user.id)
    return ok({"removed": True}, request)


@router.post(
    "/{workspace_id}/invitation-links",
    summary="创建工作区邀请注册链接",
    response_model=ApiResponse[WorkspaceInvitationCreatedResponse],
    status_code=201,
)
async def create_invitation_link(
    workspace_id: UUID,
    payload: WorkspaceInvitationCreateRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    link = await workspace_scripts.create_invitation_link(
        db,
        workspace_id,
        current_user.id,
        payload.expires_at,
    )
    return ok(link, request)


@router.post(
    "/{workspace_id}/invitation-links/email",
    summary="发送 Hyperreal 注册邀请邮件",
    response_model=ApiResponse[WorkspaceInvitationEmailResponse],
    status_code=201,
)
async def send_registration_invitation(
    workspace_id: UUID,
    payload: WorkspaceInvitationEmailRequest,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
) -> dict[str, object]:
    _require_path_workspace(workspace_id, current_workspace_id)
    result = await workspace_actions.send_registration_invitation(
        db,
        workspace_id,
        current_user.id,
        str(payload.email),
        payload.expires_at,
        recipient_name=payload.recipient_name,
        request_id=getattr(request.state, "request_id", None),
    )
    return ok(result, request)


@router.get(
    "/{workspace_id}/invitation-links",
    summary="查询工作区邀请注册链接",
    response_model=ApiResponse[WorkspaceInvitationLinkPageResponse],
)
async def list_invitation_links(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    links = await workspace_scripts.list_invitation_links(
        db,
        workspace_id,
        current_user.id,
        limit=limit,
        offset=offset,
    )
    return ok(links, request)


@router.delete(
    "/{workspace_id}/invitation-links/{link_id}",
    summary="删除工作区邀请注册链接",
    response_model=ApiResponse[dict[str, bool]],
)
async def delete_invitation_link(
    workspace_id: UUID,
    link_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    await workspace_scripts.delete_invitation_link(
        db,
        workspace_id,
        link_id,
        current_user.id,
    )
    return ok({"deleted": True}, request)


@router.get(
    "/{workspace_id}/join-requests",
    summary="查询工作区加入申请",
    response_model=ApiResponse[WorkspaceJoinRequestPageResponse],
)
async def list_join_requests(
    workspace_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    status: Literal["pending", "approved", "rejected"] | None = Query(default=None),
    limit: PageLimit = 50,
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    requests = await workspace_scripts.list_join_requests(
        db,
        workspace_id,
        current_user.id,
        status=status,
        limit=limit,
        offset=offset,
    )
    return ok(requests, request)


@router.post(
    "/{workspace_id}/join-requests/{request_id}/approve",
    summary="批准工作区加入申请",
    response_model=ApiResponse[WorkspaceJoinRequestResponse],
)
async def approve_join_request(
    workspace_id: UUID,
    request_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    payload: WorkspaceJoinRequestReviewRequest | None = None,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    join_request = await workspace_scripts.review_join_request(
        db,
        workspace_id,
        request_id,
        current_user.id,
        approved=True,
        review_note=payload.review_note if payload else None,
    )
    return ok(join_request, request)


@router.post(
    "/{workspace_id}/join-requests/{request_id}/reject",
    summary="拒绝工作区加入申请",
    response_model=ApiResponse[WorkspaceJoinRequestResponse],
)
async def reject_join_request(
    workspace_id: UUID,
    request_id: UUID,
    request: Request,
    current_user: CurrentUser,
    current_workspace_id: CurrentWorkspaceId,
    payload: WorkspaceJoinRequestReviewRequest | None = None,
    *, db: DatabaseSession,
):
    _require_path_workspace(workspace_id, current_workspace_id)
    join_request = await workspace_scripts.review_join_request(
        db,
        workspace_id,
        request_id,
        current_user.id,
        approved=False,
        review_note=payload.review_note if payload else None,
    )
    return ok(join_request, request)


@public_router.post(
    "/workspace-invitations/preview",
    summary="预览工作区邀请注册链接",
    response_model=ApiResponse[WorkspaceInvitationPreviewResponse],
)
async def preview_invitation(
    payload: WorkspaceInvitationTokenRequest,
    request: Request,
    *, db: DatabaseSession,
):
    preview = await workspace_scripts.preview_invitation(db, payload.token)
    return ok(preview, request)


@public_router.post(
    "/workspace-invitations/apply",
    summary="申请加入工作区",
    response_model=ApiResponse[WorkspaceJoinRequestResponse],
    status_code=201,
)
async def apply_for_workspace(
    payload: WorkspaceInvitationTokenRequest,
    request: Request,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    join_request = await workspace_scripts.apply_for_workspace(
        db,
        payload.token,
        current_user.id,
    )
    return ok(join_request, request)
