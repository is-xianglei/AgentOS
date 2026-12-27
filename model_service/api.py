"""模型服务接口，供应商与场景配置要求模型管理权限。"""

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.responses import ApiResponse, ok
from model_service import actions
from model_service import service as model_scripts
from model_service.schemas import (
    DiscoveredModel,
    ModelBatchRequest,
    ModelConnectionRequest,
    ModelPreferencesRequest,
    ModelProbeRequest,
    ModelProviderInput,
    ModelProviderResponse,
    ModelProviderUpdate,
    ModelRoleRequest,
    ModelRoleResponse,
    ModelTestResponse,
    ReasoningProbeRequest,
    WorkspaceModelPolicyRequest,
    WorkspaceModelPolicyResponse,
    WorkspaceModelSetupStatusResponse,
)
from model_service.service import provider_schemas

router = APIRouter()


@router.get("/setup-status", response_model=ApiResponse[WorkspaceModelSetupStatusResponse])
async def setup_status(
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
):
    status = await model_scripts.read_setup_status(db, workspace_id)
    can_manage = await AuthorizationService(db).allowed(
        workspace_id,
        user.id,
        Permission.MODEL_MANAGE,
    )
    response = WorkspaceModelSetupStatusResponse(
        **status.model_dump(),
        can_manage=can_manage,
    )
    return ok(response, request)


@router.get("/policy", response_model=ApiResponse[WorkspaceModelPolicyResponse])
async def policy(
    request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.read_policy(db, workspace_id), request)


@router.put("/policy", response_model=ApiResponse[WorkspaceModelPolicyResponse])
async def update_policy(
    payload: WorkspaceModelPolicyRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.update_policy(db, workspace_id, payload), request)


@router.get("/provider-schemas", response_model=ApiResponse[list[dict[str, Any]]])
async def schemas(request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId):
    return ok(provider_schemas(), request)


@router.get("/providers", response_model=ApiResponse[list[ModelProviderResponse]])
async def providers(
    request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.list_providers(db, workspace_id), request)


@router.post("/providers", response_model=ApiResponse[ModelProviderResponse])
async def create_provider(
    db: DatabaseSession,
    payload: ModelProviderInput,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.save_provider(db, workspace_id, payload), request)


@router.post("/providers/detect-models", response_model=ApiResponse[list[DiscoveredModel]])
async def detect_models(
    db: DatabaseSession,
    payload: ModelConnectionRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> ApiResponse[list[DiscoveredModel]]:
    return ok(await actions.detect_models(db, workspace_id, payload), request)


@router.post("/providers/batch", response_model=ApiResponse[list[ModelProviderResponse]])
async def batch_create_providers(
    db: DatabaseSession,
    payload: ModelBatchRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
) -> ApiResponse[list[ModelProviderResponse]]:
    return ok(await actions.batch_create_providers(db, workspace_id, payload), request)


@router.put("/providers/{provider_id}", response_model=ApiResponse[ModelProviderResponse])
async def update_provider(
    db: DatabaseSession,
    provider_id: UUID,
    payload: ModelProviderUpdate,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.save_provider(db, workspace_id, payload, provider_id), request)


@router.delete("/providers/{provider_id}", response_model=ApiResponse[dict[str, bool]])
async def delete_provider(
    provider_id: UUID,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await model_scripts.delete_provider(db, workspace_id, provider_id)
    return ok({"deleted": True}, request)


@router.post("/providers/{provider_id}/test", response_model=ApiResponse[ModelTestResponse])
async def test_provider(
    db: DatabaseSession,
    provider_id: UUID,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.test_provider(db, workspace_id, provider_id), request)


@router.post("/providers/detect-context", response_model=ApiResponse[dict[str, Any]])
async def detect_context(
    db: DatabaseSession,
    payload: ModelProbeRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.detect_context(db, workspace_id, payload), request)


@router.post("/providers/detect-reasoning", response_model=ApiResponse[dict[str, Any]])
async def detect_reasoning(
    db: DatabaseSession,
    payload: ReasoningProbeRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await actions.detect_reasoning(db, workspace_id, payload), request)


@router.get("/roles", response_model=ApiResponse[list[ModelRoleResponse]])
async def roles(
    request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.list_roles(db, workspace_id), request)


@router.put("/roles/{role_key}", response_model=ApiResponse[dict[str, bool]])
async def assign_role(
    role_key: str,
    payload: ModelRoleRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await model_scripts.assign_role(db, workspace_id, role_key, payload.provider_id)
    return ok({"assigned": True}, request)


@router.delete("/roles/{role_key}", response_model=ApiResponse[dict[str, bool]])
async def unassign_role(
    role_key: str,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await model_scripts.assign_role(db, workspace_id, role_key, None)
    return ok({"assigned": False}, request)


@router.get("/preferences", response_model=ApiResponse[ModelPreferencesRequest])
async def preferences(
    request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.read_preferences(db, workspace_id, user.id), request)


@router.put("/preferences", response_model=ApiResponse[ModelPreferencesRequest])
async def update_preferences(
    payload: ModelPreferencesRequest,
    request: Request,
    user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    preferences = await model_scripts.update_preferences(
        db,
        workspace_id,
        user.id,
        payload.default_model_provider_id,
    )
    return ok(preferences, request)


@router.get("/capabilities", response_model=ApiResponse[dict[str, Any]])
async def capabilities(
    request: Request, user: CurrentUser, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(await model_scripts.read_capabilities(db, workspace_id, user.id), request)
