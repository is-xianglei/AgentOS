"""本体建模接口：/api/ontologies（结构、版本、语义、导入导出）与 /api/ontology-domains。"""

from typing import Annotated, Any
from urllib.parse import quote
from uuid import UUID

from fastapi import APIRouter, Body, Query, Request, Response
from pydantic import BaseModel, Field

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from core.config import settings
from core.responses import ApiResponse, ok
from ontology import actions as ontology_actions
from ontology import service as ontology_scripts
from ontology import trial as trial_scripts
from ontology import workspace as workspace_scripts
from ontology.mapping_suggestions import api as mapping_suggestions_api
from ontology.release import PromoteRequestValues
from ontology.schemas import (
    BusinessModelSnapshot,
    CanvasLayoutSaveRequest,
    CanvasLayoutSaveResult,
    DomainDeleteResult,
    DraftCreateRequest,
    MappingSaveRequest,
    MappingWorkspace,
    OntologyCreateRequest,
    OntologyDeleteResult,
    OntologyDomainCreateRequest,
    OntologyDomainItem,
    OntologyDomainUpdateRequest,
    OntologyExportPackage,
    OntologyImportPreview,
    OntologyImportResult,
    OntologyListItem,
    OntologyPage,
    OntologyUpdateRequest,
    OntologyWorkspace,
    TrialRunItem,
    VersionDeleteResult,
    VersionNodeItem,
    VersionSemantic,
    VersionTree,
    WorkspaceSaveRequest,
)
from ontology_runtime import governance as governance_scripts
from ontology_runtime import service as runtime_scripts

router = APIRouter()
domain_router = APIRouter()
router.include_router(mapping_suggestions_api.router)


class PromoteRequest(BaseModel):
    trial_run_id: UUID
    impact_hash: str = Field(min_length=1, max_length=100)
    version_label: str | None = Field(default=None, max_length=100)


class DynamicSentinelRequest(BaseModel):
    """助手动态哨兵的完整定义，字段形状与版本快照中的哨兵一致。"""

    definition: dict[str, Any] = Field(default_factory=dict)
    session_id: UUID | None = None


class DynamicSentinelStateRequest(BaseModel):
    enabled: bool
    muted: bool = True


# ------------------------------------------------------------------ 本体与领域


@router.get("", summary="本体列表", response_model=ApiResponse[OntologyPage])
async def list_ontologies(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    name: str | None = Query(default=None, max_length=128),
    description: str | None = Query(default=None, max_length=4000, description="按描述模糊筛选"),
    keyword: str | None = Query(default=None, max_length=4000, description="匹配本体名称或描述"),
    domain: str | None = Query(default=None, max_length=64, description="按领域名称筛选"),
    domain_id: Annotated[UUID | None, Query(description="按领域 ID 筛选")] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=11, ge=1, le=100),
    *, db: DatabaseSession,
):
    data = await ontology_actions.cached(
        "list",
        (workspace_id, name, description, keyword, domain, domain_id, page, page_size),
        settings.ontology_cache_ttl_seconds,
        lambda: ontology_scripts.list_ontologies(
            db,
            workspace_id,
            name,
            description,
            keyword,
            domain,
            domain_id,
            page,
            page_size,
        ),
        OntologyPage,
    )
    return ok(data, request)


@router.post("", summary="新建本体", response_model=ApiResponse[OntologyListItem])
async def create_ontology(
    payload: OntologyCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.create_ontology(db, workspace_id, current_user.id, payload)
    await ontology_actions.invalidate()
    return ok(data, request)


@router.post(
    "/import/preview", summary="校验并预览本体文件", response_model=ApiResponse[OntologyImportPreview]
)
async def preview_import(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    package: Annotated[dict[str, Any], Body()],
    *,
    db: DatabaseSession,
):
    preview = await ontology_scripts.preview_import(db, workspace_id, package)
    return ok(preview, request)


@router.post("/import", summary="从文件导入新本体", response_model=ApiResponse[OntologyImportResult])
async def import_ontology(
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    package: Annotated[dict[str, Any], Body()],
    *, db: DatabaseSession,
):
    data = await ontology_actions.import_ontology(db, workspace_id, current_user.id, package)
    return ok(data, request)


@router.get("/{ontology_id}", summary="本体详情", response_model=ApiResponse[OntologyListItem])
async def get_ontology(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_actions.cached(
        "detail",
        (workspace_id, ontology_id),
        settings.ontology_cache_ttl_seconds,
        lambda: ontology_scripts.read_ontology(db, workspace_id, ontology_id),
        OntologyListItem,
    )
    return ok(data, request)


@router.put("/{ontology_id}", summary="更新基本信息", response_model=ApiResponse[OntologyListItem])
async def update_ontology(
    ontology_id: UUID,
    payload: OntologyUpdateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.update_ontology(
        db, workspace_id, ontology_id, current_user.id, payload
    )
    await ontology_actions.invalidate()
    return ok(data, request)


@router.delete(
    "/{ontology_id}", summary="删除本体", response_model=ApiResponse[OntologyDeleteResult]
)
async def delete_ontology(
    db: DatabaseSession,
    ontology_id: UUID, request: Request, workspace_id: CurrentWorkspaceId
):
    await ontology_actions.remove_ontology(db, workspace_id, ontology_id)
    return ok(OntologyDeleteResult(deleted=True), request)


@router.get(
    "/{ontology_id}/export", summary="导出本体文件", response_model=ApiResponse[OntologyExportPackage]
)
async def export_ontology(
    ontology_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    version_id: Annotated[UUID | None, Query(description="指定结构快照版本")] = None,
    download: Annotated[bool, Query(description="直接下载 JSON 文件，保留实例中大整数的精度")] = False,
    *, db: DatabaseSession,
):
    result = await ontology_scripts.export_ontology(
        db, workspace_id, ontology_id, version_id=version_id
    )
    if download:
        name = quote(f"{result.ontology.name}_{result.ontology.source_version}.json", safe="")
        headers = {
            "Content-Disposition": f"attachment; filename=ontology.json; filename*=UTF-8''{name}",
            "Cache-Control": "no-store",
            "X-Content-Type-Options": "nosniff",
        }
        return Response(result.model_dump_json(), media_type="application/json", headers=headers)
    return ok(result, request)


@domain_router.get("", summary="领域列表", response_model=ApiResponse[list[OntologyDomainItem]])
async def list_domains(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    search: str | None = Query(default=None, max_length=64),
    *, db: DatabaseSession,
):
    return ok(await ontology_scripts.list_domains(db, workspace_id, search), request)


@domain_router.post("", summary="新建领域", response_model=ApiResponse[OntologyDomainItem])
async def create_domain(
    payload: OntologyDomainCreateRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.create_domain(db, workspace_id, current_user.id, payload)
    return ok(data, request)


@domain_router.put(
    "/{domain_id}", summary="修改领域", response_model=ApiResponse[OntologyDomainItem]
)
async def update_domain(
    domain_id: UUID,
    payload: OntologyDomainUpdateRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.update_domain(db, workspace_id, domain_id, payload)
    # 本体列表、详情、本体网络的缓存里带着领域名称
    await ontology_actions.invalidate()
    return ok(data, request)


@domain_router.delete(
    "/{domain_id}", summary="删除领域", response_model=ApiResponse[DomainDeleteResult]
)
async def delete_domain(
    domain_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.delete_domain(db, workspace_id, domain_id)
    return ok(data, request)


# ------------------------------------------------------------------ 版本治理


@router.get(
    "/{ontology_id}/version-tree", summary="版本树", response_model=ApiResponse[VersionTree]
)
async def version_tree(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_actions.cached(
        "version_tree",
        (workspace_id, ontology_id),
        settings.ontology_cache_short_ttl_seconds,
        lambda: ontology_scripts.read_version_tree(db, workspace_id, ontology_id),
        VersionTree,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/versions/{version_id}/drafts",
    summary="从任意版本分出草稿",
    response_model=ApiResponse[VersionNodeItem],
)
async def create_draft(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    payload: DraftCreateRequest | None = None,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.create_draft(
        db,
        workspace_id,
        ontology_id,
        version_id,
        current_user.id,
        payload or DraftCreateRequest(),
    )
    await ontology_actions.invalidate()
    return ok(data, request)


@router.delete(
    "/{ontology_id}/versions/{version_id}",
    summary="删除草稿",
    response_model=ApiResponse[VersionDeleteResult],
)
async def delete_draft(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await ontology_scripts.delete_draft(db, workspace_id, ontology_id, version_id)
    await ontology_actions.invalidate()
    return ok(data, request)


@router.post(
    "/{ontology_id}/versions/{version_id}/trial-preflight",
    summary="试跑预检",
    response_model=ApiResponse[dict[str, Any]],
)
async def trial_preflight(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await trial_scripts.read_preflight(db, workspace_id, ontology_id, version_id), request
    )


@router.post(
    "/{ontology_id}/versions/{version_id}/trial-runs",
    summary="发起试跑",
    response_model=ApiResponse[TrialRunItem],
)
async def run_trial(
    db: DatabaseSession,
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await ontology_actions.run_trial(
        db, workspace_id, ontology_id, version_id, current_user.id
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/versions/{version_id}/trial-runs/{run_id}",
    summary="查询试跑",
    response_model=ApiResponse[TrialRunItem],
)
async def get_trial(
    ontology_id: UUID,
    version_id: UUID,
    run_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await trial_scripts.read_trial(db, workspace_id, ontology_id, version_id, run_id),
        request,
    )


@router.get(
    "/{ontology_id}/versions/{version_id}/impact",
    summary="发布前影响分析",
    response_model=ApiResponse[dict[str, Any]],
)
async def impact(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await trial_scripts.read_impact(db, workspace_id, ontology_id, version_id), request
    )


@router.post(
    "/{ontology_id}/versions/{version_id}/promote",
    summary="发布（工作区管理员）",
    response_model=ApiResponse[VersionNodeItem],
)
async def promote(
    db: DatabaseSession,
    ontology_id: UUID,
    version_id: UUID,
    payload: PromoteRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    values = PromoteRequestValues(payload.trial_run_id, payload.impact_hash, payload.version_label)
    data = await ontology_actions.promote(
        db, workspace_id, ontology_id, version_id, current_user.id, values
    )
    return ok(data, request)


# ------------------------------------------------------------------ 工作区与结构


@router.get(
    "/{ontology_id}/current-release/workspace",
    summary="当前发布的工作区",
    response_model=ApiResponse[OntologyWorkspace],
)
async def current_workspace(
    ontology_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await workspace_scripts.read_current_workspace(db, workspace_id, ontology_id), request
    )


@router.get(
    "/{ontology_id}/versions/{version_id}/workspace",
    summary="指定版本的工作区",
    response_model=ApiResponse[OntologyWorkspace],
)
async def version_workspace(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await workspace_scripts.read_version_workspace(
            db, workspace_id, ontology_id, version_id
        ),
        request,
    )


@router.put(
    "/{ontology_id}/versions/{version_id}/workspace",
    summary="保存草稿结构",
    response_model=ApiResponse[OntologyWorkspace],
)
async def save_workspace(
    ontology_id: UUID,
    version_id: UUID,
    payload: WorkspaceSaveRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await workspace_scripts.save_version_workspace(
        db, workspace_id, ontology_id, version_id, payload
    )
    await ontology_actions.invalidate()
    return ok(data, request)


@router.put(
    "/{ontology_id}/versions/{version_id}/workspace/mappings",
    summary="保存映射",
    response_model=ApiResponse[MappingWorkspace],
)
async def save_mappings(
    ontology_id: UUID,
    version_id: UUID,
    payload: MappingSaveRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await workspace_scripts.save_mappings(
        db, workspace_id, ontology_id, version_id, payload
    )
    await ontology_actions.invalidate()
    return ok(data, request)


@router.put(
    "/{ontology_id}/layout",
    summary="保存画布布局",
    response_model=ApiResponse[CanvasLayoutSaveResult],
)
async def save_layout(
    ontology_id: UUID,
    payload: CanvasLayoutSaveRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await workspace_scripts.save_layout(db, workspace_id, ontology_id, payload), request
    )


@router.get(
    "/{ontology_id}/versions/{version_id}/semantic",
    summary="版本业务语义层",
    response_model=ApiResponse[VersionSemantic],
)
async def version_semantic(
    ontology_id: UUID,
    version_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await workspace_scripts.read_version_semantic(
            db, workspace_id, ontology_id, version_id
        ),
        request,
    )


@router.get(
    "/{ontology_id}/business-model",
    summary="业务模型画布",
    response_model=ApiResponse[BusinessModelSnapshot | None],
)
async def business_model(
    ontology_id: UUID, request: Request, workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await workspace_scripts.read_business_model(db, workspace_id, ontology_id), request
    )


@router.get(
    "/{ontology_id}/dynamic-sentinels",
    summary="助手动态哨兵",
    response_model=ApiResponse[list[dict[str, Any]]],
)
async def dynamic_sentinels(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    *, db: DatabaseSession,
):
    return ok(
        await runtime_scripts.read_dynamic_sentinels(
            db, workspace_id, ontology_id, release_id
        ),
        request,
    )


@router.post(
    "/{ontology_id}/dynamic-sentinels",
    summary="创建或更新助手动态哨兵",
    response_model=ApiResponse[dict[str, Any]],
)
async def upsert_dynamic_sentinel(
    ontology_id: UUID,
    payload: DynamicSentinelRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    definition = dict(payload.definition)
    data = await governance_scripts.upsert_dynamic_sentinel(
        db,
        workspace_id,
        ontology_id,
        definition,
        current_user.id,
        payload.session_id,
    )
    return ok(data, request)


@router.put(
    "/{ontology_id}/dynamic-sentinels/{sentinel_id}",
    summary="更新助手动态哨兵",
    response_model=ApiResponse[dict[str, Any]],
)
async def update_dynamic_sentinel(
    ontology_id: UUID,
    sentinel_id: str,
    payload: DynamicSentinelRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    current_user: CurrentUser,
    *, db: DatabaseSession,
):
    definition = {**payload.definition, "id": sentinel_id}
    data = await governance_scripts.upsert_dynamic_sentinel(
        db,
        workspace_id,
        ontology_id,
        definition,
        current_user.id,
        payload.session_id,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/dynamic-sentinels/{sentinel_id}/trial",
    summary="试跑助手动态哨兵",
    response_model=ApiResponse[dict[str, Any]],
)
async def trial_dynamic_sentinel(
    ontology_id: UUID,
    sentinel_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await governance_scripts.trial_dynamic_sentinel(
        db, workspace_id, ontology_id, sentinel_id
    )
    return ok(data, request)


@router.patch(
    "/{ontology_id}/dynamic-sentinels/{sentinel_id}/operational-state",
    summary="设置助手动态哨兵启停与静默",
    response_model=ApiResponse[dict[str, Any]],
)
async def set_dynamic_sentinel_state(
    ontology_id: UUID,
    sentinel_id: str,
    payload: DynamicSentinelStateRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await governance_scripts.set_dynamic_sentinel_state(
        db,
        workspace_id,
        ontology_id,
        sentinel_id,
        payload.enabled,
        payload.muted,
    )
    return ok(data, request)


@router.delete(
    "/{ontology_id}/dynamic-sentinels/{sentinel_id}",
    summary="退役助手动态哨兵",
    response_model=ApiResponse[None],
)
async def delete_dynamic_sentinel(
    ontology_id: UUID,
    sentinel_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    await governance_scripts.retire_dynamic_sentinel(db, workspace_id, ontology_id, sentinel_id)
    return ok(None, request)


@router.get("/{ontology_id}/sentinels/{sentinel_id}/skill", summary="导出哨兵 Skill（zip）")
async def export_sentinel_skill(
    db: DatabaseSession,
    ontology_id: UUID, sentinel_id: str, workspace_id: CurrentWorkspaceId
) -> Response:
    filename, content = await ontology_actions.export_sentinel_skill(
        db, workspace_id, ontology_id, sentinel_id
    )
    return Response(
        content=content,
        media_type="application/zip",
        # 哨兵名可能是中文：按 RFC 5987 给 UTF-8 文件名，另给一个 ASCII 兜底名。
        headers={
            "Content-Disposition": (
                f"attachment; filename=\"sentinel-skill.zip\"; filename*=UTF-8''{quote(filename)}"
            )
        },
    )
