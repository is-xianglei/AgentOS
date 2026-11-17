from typing import Annotated, cast

from fastapi import APIRouter, Depends, Query, Request
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from core.responses import ApiResponse, ok
from team_definition.models import TeamDefinitionRecord
from team_definition.schemas import (
    TeamDefinitionCreateRequest,
    TeamDefinitionDeleteResult,
    TeamDefinitionListResponse,
    TeamDefinitionMemberItem,
    TeamDefinitionMemberResponse,
    TeamDefinitionResponse,
    TeamDefinitionUpdateRequest,
)
from team_definition.service import (
    TeamDefinitionMemberInput,
    TeamDefinitionService,
    TeamDefinitionUpdateFields,
)
from user.models import UserRecord

router = APIRouter()
DatabaseSession = Annotated[AsyncSession, Depends(get_db)]
CurrentUser = Annotated[UserRecord, Depends(get_current_active_user)]
CurrentWorkspaceId = Annotated[int, Depends(get_current_workspace_id)]


def _member_inputs(items: list[TeamDefinitionMemberItem]) -> list[TeamDefinitionMemberInput]:
    """把请求 Schema 中的成员转换为 Service 的输入值对象。"""
    return [
        TeamDefinitionMemberInput(
            agent_id=item.agent_id,
            name=item.name,
            role=item.role,
            sort_order=item.sort_order,
        )
        for item in items
    ]


def _definition_response(record: TeamDefinitionRecord) -> TeamDefinitionResponse:
    """组装响应，成员按 (sort_order, id) 升序并带上 Agent 名称。"""
    response = TeamDefinitionResponse.model_validate(record)
    ordered = sorted(record.members, key=lambda item: (item.sort_order, item.id))
    members: list[TeamDefinitionMemberResponse] = []
    for item in ordered:
        # 成员 Agent 没有加载出来时（如已被软删除）名称留空。
        agent_name = None
        if item.agent is not None:
            agent_name = item.agent.name
        members.append(
            TeamDefinitionMemberResponse(
                agent_id=item.agent_id,
                agent_name=agent_name,
                name=item.name,
                role=item.role,
                sort_order=item.sort_order,
            )
        )
    return response.model_copy(update={"members": members})


@router.post(
    "",
    summary="创建Team",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def create_team_definition(
    payload: TeamDefinitionCreateRequest,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    record = await db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).create_definition(
            workspace_id=workspace_id,
            actor_user_id=current_user.id,
            name=payload.name,
            description=payload.description,
            is_enabled=payload.is_enabled,
            members=_member_inputs(payload.members),
        )
    )
    return ok(_definition_response(record), request)


@router.get(
    "",
    summary="查询Team列表",
    response_model=ApiResponse[TeamDefinitionListResponse],
)
async def list_team_definitions(
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    page = await db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).list_definitions(
            workspace_id,
            current_user.id,
            keyword=keyword,
            is_enabled=is_enabled,
            limit=limit,
            offset=offset,
        )
    )
    return ok(
        TeamDefinitionListResponse(
            items=[_definition_response(record) for record in page.items],
            total=page.total,
            limit=page.limit,
            offset=page.offset,
        ),
        request,
    )


@router.get(
    "/{definition_id}",
    summary="查询Team详情",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def get_team_definition(
    definition_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    record = await db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).get_definition(
            workspace_id,
            definition_id,
            current_user.id,
        )
    )
    return ok(_definition_response(record), request)


@router.patch(
    "/{definition_id}",
    summary="更新Team",
    response_model=ApiResponse[TeamDefinitionResponse],
)
async def update_team_definition(
    definition_id: int,
    payload: TeamDefinitionUpdateRequest,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    # 普通字段只传客户端显式提交的；名单单独传，未提交 members 时不调整名单。
    updates = cast(
        TeamDefinitionUpdateFields,
        payload.model_dump(exclude_unset=True, exclude={"members"}),
    )
    members = None
    if payload.members is not None:
        members = _member_inputs(payload.members)
    record = await db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).update_definition(
            workspace_id,
            definition_id,
            current_user.id,
            updates,
            members=members,
        )
    )
    return ok(_definition_response(record), request)


@router.delete(
    "/{definition_id}",
    summary="删除Team",
    response_model=ApiResponse[TeamDefinitionDeleteResult],
)
async def delete_team_definition(
    definition_id: int,
    request: Request,
    db: DatabaseSession,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await db.run_sync(
        lambda sync_db: TeamDefinitionService(sync_db).delete_definition(
            workspace_id,
            definition_id,
            current_user.id,
        )
    )
    return ok(TeamDefinitionDeleteResult(deleted=True), request)
