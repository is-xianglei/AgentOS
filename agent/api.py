from typing import cast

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
from api.deps import CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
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
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    agent = await uow.write(
        agent_scripts.create_agent, workspace_id, current_user.id, payload.model_dump()
    )
    return ok(agent, request)


@router.get(
    "",
    summary="查询Agent列表",
    response_model=ApiResponse[AgentListResponse],
)
async def list_agents(
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    keyword: str | None = Query(default=None, max_length=128),
    is_enabled: bool | None = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    page = await uow.read(
        agent_scripts.list_agents,
        workspace_id,
        current_user.id,
        keyword,
        is_enabled,
        limit,
        offset,
    )
    return ok(page, request)


@router.get(
    "/{agent_id}",
    summary="查询Agent详情",
    response_model=ApiResponse[AgentResponse],
)
async def get_agent(
    agent_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    agent = await uow.read(agent_scripts.read_agent, workspace_id, agent_id, current_user.id)
    return ok(agent, request)


@router.patch(
    "/{agent_id}",
    summary="更新Agent",
    response_model=ApiResponse[AgentResponse],
)
async def update_agent(
    agent_id: int,
    payload: AgentUpdateRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    updates = cast(AgentUpdateFields, payload.model_dump(exclude_unset=True))
    agent = await uow.write(
        agent_scripts.update_agent, workspace_id, agent_id, current_user.id, updates
    )
    return ok(agent, request)


@router.delete(
    "/{agent_id}",
    summary="删除Agent",
    response_model=ApiResponse[AgentDeleteResult],
)
async def delete_agent(
    agent_id: int,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    await uow.write(agent_scripts.delete_agent, workspace_id, agent_id, current_user.id)
    return ok(AgentDeleteResult(deleted=True), request)


@router.put(
    "/{agent_id}/tools",
    summary="全量替换Agent工具",
    response_model=ApiResponse[AgentResponse],
)
async def replace_agent_tools(
    agent_id: int,
    payload: AgentToolBindingsRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    agent = await uow.write(
        agent_scripts.replace_tool_bindings,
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
    agent_id: int,
    payload: AgentSkillBindingsRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    agent = await uow.write(
        agent_scripts.replace_skill_bindings,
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
    agent_id: int,
    payload: AgentMcpBindingsRequest,
    request: Request,
    uow: UnitOfWorkDep,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    bindings = [
        AgentMcpBindingInput(
            server_id=item.server_id,
            tool_names=None if item.tool_names is None else tuple(item.tool_names),
        )
        for item in payload.servers
    ]
    agent = await uow.write(
        agent_scripts.replace_mcp_bindings, workspace_id, agent_id, current_user.id, bindings
    )
    return ok(agent, request)
