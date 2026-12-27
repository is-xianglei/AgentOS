from uuid import UUID

from fastapi import APIRouter, Query, Request

from agent import service as agent_scripts
from agent.schemas import (
    AgentCreateRequest,
    AgentDeleteResult,
    AgentListResponse,
    AgentMcpBindingsRequest,
    AgentResponse,
    AgentSkillBindingsRequest,
    AgentToolBindingsRequest,
    AgentUpdateRequest,
)
from agent.service import AgentMcpBindingInput, AgentUpdateFields
from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from api.pagination import PageOffset
from core.responses import ApiResponse, ok

router = APIRouter()


@router.post(
    "",
    summary="创建Agent",
    response_model=ApiResponse[AgentResponse],
)
async def create_agent(
    payload: AgentCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    fields = payload.model_dump()
    fields["mcp_servers"] = [
        AgentMcpBindingInput(
            server_id=item.server_id,
            tool_names=None if item.tool_names is None else tuple(item.tool_names),
        )
        for item in payload.mcp_servers
    ]
    agent = await agent_scripts.create_agent(db, workspace_id, current_user.id, fields)
    return ok(agent, request)


@router.get(
    "",
    summary="查询Agent列表",
    response_model=ApiResponse[AgentListResponse],
)
async def list_agents(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    model_name: str | None = Query(default=None, max_length=128),
    limit: int = Query(default=20, ge=1, le=100),
    offset: PageOffset = 0,
    *, db: DatabaseSession,
):
    page = await agent_scripts.list_agents(
        db,
        workspace_id,
        current_user.id,
        keyword,
        is_enabled,
        limit,
        offset,
        model_name,
    )
    return ok(page, request)


@router.get(
    "/{agent_id}",
    summary="查询Agent详情",
    response_model=ApiResponse[AgentResponse],
)
async def get_agent(
    agent_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    agent = await agent_scripts.read_agent(db, workspace_id, agent_id, current_user.id)
    return ok(agent, request)


@router.patch(
    "/{agent_id}",
    summary="更新Agent",
    response_model=ApiResponse[AgentResponse],
)
async def update_agent(
    agent_id: UUID,
    payload: AgentUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    updates: AgentUpdateFields = {}
    if payload.name is not None:
        updates["name"] = payload.name
    if "description" in payload.model_fields_set:
        updates["description"] = payload.description
    if payload.system_prompt is not None:
        updates["system_prompt"] = payload.system_prompt
    if "model_provider_id" in payload.model_fields_set:
        updates["model_provider_id"] = payload.model_provider_id
    if "model_name" in payload.model_fields_set:
        updates["model_name"] = payload.model_name
    if payload.is_enabled is not None:
        updates["is_enabled"] = payload.is_enabled
    if payload.skill_ids is not None:
        updates["skill_ids"] = payload.skill_ids
    if payload.mcp_servers is not None:
        updates["mcp_servers"] = [
            AgentMcpBindingInput(
                server_id=item.server_id,
                tool_names=None if item.tool_names is None else tuple(item.tool_names),
            )
            for item in payload.mcp_servers
        ]
    agent = await agent_scripts.update_agent(
        db, workspace_id, agent_id, current_user.id, updates
    )
    return ok(agent, request)


@router.delete(
    "/{agent_id}",
    summary="删除Agent",
    response_model=ApiResponse[AgentDeleteResult],
)
async def delete_agent(
    agent_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await agent_scripts.delete_agent(db, workspace_id, agent_id, current_user.id)
    return ok(AgentDeleteResult(deleted=True), request)


@router.put(
    "/{agent_id}/tools",
    summary="全量替换Agent工具",
    response_model=ApiResponse[AgentResponse],
)
async def replace_agent_tools(
    agent_id: UUID,
    payload: AgentToolBindingsRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    agent = await agent_scripts.replace_tool_bindings(
        db,
        workspace_id,
        agent_id,
        current_user.id,
        payload.tool_ids,
    )
    return ok(agent, request)


@router.put(
    "/{agent_id}/skills",
    summary="全量替换Agent Skill",
    response_model=ApiResponse[AgentResponse],
)
async def replace_agent_skills(
    agent_id: UUID,
    payload: AgentSkillBindingsRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    agent = await agent_scripts.replace_skill_bindings(
        db,
        workspace_id,
        agent_id,
        current_user.id,
        payload.skill_ids,
    )
    return ok(agent, request)


@router.put(
    "/{agent_id}/mcp-servers",
    summary="全量替换Agent MCP server绑定",
    response_model=ApiResponse[AgentResponse],
)
async def replace_agent_mcp_servers(
    agent_id: UUID,
    payload: AgentMcpBindingsRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    bindings = [
        AgentMcpBindingInput(
            server_id=item.server_id,
            tool_names=None if item.tool_names is None else tuple(item.tool_names),
        )
        for item in payload.servers
    ]
    agent = await agent_scripts.replace_mcp_bindings(
        db, workspace_id, agent_id, current_user.id, bindings
    )
    return ok(agent, request)
