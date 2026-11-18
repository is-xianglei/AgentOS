"""模型服务接口，写操作仅限工作区管理员。"""

from typing import Any

from fastapi import APIRouter, Request

from api.deps import CurrentAdmin, CurrentUser, CurrentWorkspaceId, UnitOfWorkDep
from core.responses import ApiResponse, ok
from model_service import actions
from model_service import service as model_scripts
from model_service.schemas import (
    ModelPreferencesRequest,
    ModelProbeRequest,
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
    ModelRoleRequest,
    ModelRoleResponse,
    ModelTestResponse,
)
from model_service.service import provider_schemas

router = APIRouter()


@router.get("/provider-schemas", response_model=ApiResponse[list[dict[str, Any]]])
async def schemas(request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId):
    return ok(provider_schemas(), request)


@router.get("/providers", response_model=ApiResponse[list[ModelProviderResponse]])
async def providers(
    request: Request, uow: UnitOfWorkDep, user: CurrentAdmin, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(model_scripts.list_providers, workspace_id), request)


@router.post("/providers", response_model=ApiResponse[ModelProviderResponse])
async def create_provider(
    payload: ModelProviderInput,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.save_provider(uow, workspace_id, payload), request)


@router.put("/providers/{provider_id}", response_model=ApiResponse[ModelProviderResponse])
async def update_provider(
    provider_id: str,
    payload: ModelProviderUpdate,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.save_provider(uow, workspace_id, payload, provider_id), request)


@router.delete("/providers/{provider_id}", response_model=ApiResponse[dict[str, bool]])
async def delete_provider(
    provider_id: str,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    await uow.write(model_scripts.delete_provider, workspace_id, provider_id)
    return ok({"deleted": True}, request)


@router.post("/providers/{provider_id}/test", response_model=ApiResponse[ModelTestResponse])
async def test_provider(
    provider_id: str,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.test_provider(uow, workspace_id, provider_id), request)


@router.post("/providers/detect-context", response_model=ApiResponse[dict[str, Any]])
async def detect_context(
    payload: ModelProbeRequest,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.detect_context(uow, workspace_id, payload), request)


@router.post("/providers/detect-reasoning", response_model=ApiResponse[dict[str, Any]])
async def detect_reasoning(
    payload: ModelProbeRequest,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.detect_reasoning(uow, workspace_id, payload), request)


@router.get("/roles", response_model=ApiResponse[list[ModelRoleResponse]])
async def roles(
    request: Request, uow: UnitOfWorkDep, user: CurrentAdmin, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(model_scripts.list_roles, workspace_id), request)


@router.put("/roles/{role_key}", response_model=ApiResponse[dict[str, bool]])
async def assign_role(
    role_key: str,
    payload: ModelRoleRequest,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    await uow.write(model_scripts.assign_role, workspace_id, role_key, payload.provider_id)
    return ok({"assigned": True}, request)


@router.delete("/roles/{role_key}", response_model=ApiResponse[dict[str, bool]])
async def unassign_role(
    role_key: str,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentAdmin,
    workspace_id: CurrentWorkspaceId,
):
    await uow.write(model_scripts.assign_role, workspace_id, role_key, None)
    return ok({"assigned": False}, request)


@router.get("/preferences", response_model=ApiResponse[ModelPreferencesRequest])
async def preferences(
    request: Request, uow: UnitOfWorkDep, user: CurrentUser, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(model_scripts.read_preferences, workspace_id, user.id), request)


@router.put("/preferences", response_model=ApiResponse[ModelPreferencesRequest])
async def update_preferences(
    payload: ModelPreferencesRequest,
    request: Request,
    uow: UnitOfWorkDep,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    preferences = await uow.write(
        model_scripts.update_preferences,
        workspace_id,
        user.id,
        payload.default_model_provider_id,
    )
    return ok(preferences, request)


@router.get("/capabilities", response_model=ApiResponse[dict[str, Any]])
async def capabilities(
    request: Request, uow: UnitOfWorkDep, user: CurrentUser, workspace_id: CurrentWorkspaceId
):
    return ok(await uow.read(model_scripts.read_capabilities, workspace_id, user.id), request)
