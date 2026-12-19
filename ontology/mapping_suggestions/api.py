"""对象字段映射建议接口。"""

from uuid import UUID

from fastapi import APIRouter, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.responses import ApiResponse, ok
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
        db,
        workspace_id,
        current_user.id,
        ontology_id,
        version_id,
        payload.dataset_ids,
    )
    return ok(data, request)
