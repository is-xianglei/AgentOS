"""对象字段映射建议接口。"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession, get_model_resolver
from core.responses import ApiResponse, ok
from harness.app.ports import ModelResolver
from ontology.mapping_suggestions.schemas import (
    MappingSuggestionRequest,
    MappingSuggestionsResponse,
)
from ontology.mapping_suggestions.service import generate_mapping_suggestions

router = APIRouter()


@router.post(
    "/{ontology_id}/versions/{version_id}/mapping-suggestions",
    summary="生成对象字段映射建议",
    response_model=ApiResponse[MappingSuggestionsResponse],
)
async def mapping_suggestions(
    models: Annotated[ModelResolver, Depends(get_model_resolver)],
    ontology_id: UUID,
    version_id: UUID,
    payload: MappingSuggestionRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
):
    data = await generate_mapping_suggestions(
        models,
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        version_id,
        payload.dataset_ids,
    )
    return ok(data, request)
