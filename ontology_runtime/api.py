"""本体运行态接口：/api/ontologies/{id} 下的总览、实例、灌入、治理、运行、图投影；/api/ontology-network。"""

import json
from datetime import UTC, date, datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, Field

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession, get_model_resolver
from core.config import settings
from core.responses import ApiResponse, PageResponse, ok
from harness.app.ports import ModelResolver
from ontology.actions import cached, invalidate
from ontology.errors import ontology_error
from ontology_runtime import actions as runtime_actions
from ontology_runtime import governance as governance_scripts
from ontology_runtime import network as network_scripts
from ontology_runtime import service as runtime_scripts
from ontology_runtime.cdc import CdcService
from ontology_runtime.graph import actions as graph_actions
from ontology_runtime.schemas import CdcReplayResponse, CdcStatusResponse, SentinelReleaseRequest

router = APIRouter()
network_router = APIRouter()

Json = dict[str, Any]
Direction = Literal["both", "outgoing", "incoming"]
ActionLogStatus = Literal[
    "pending", "executing", "validated", "success", "failed", "approved", "rejected"
]


class AdoptLegacyRequest(BaseModel):
    expected_release_id: UUID
    expected_object_instances: int = Field(ge=0)
    expected_link_instances: int = Field(ge=0)


class ApplyMappingRequest(BaseModel):
    expected_release_id: UUID | None = Field(default=None, description="操作页面所查看的当前发布 ID")


class DecideRequest(BaseModel):
    decision: Literal["approved", "rejected"]
    reason: str | None = Field(default=None, max_length=2000)
    release_id: UUID | None = None


class RunActionRequest(BaseModel):
    target_instance_id: str | None = Field(default=None, max_length=64)
    parameters: dict[str, Any] = Field(default_factory=dict)
    dry_run: bool = False


class TestFunctionRequest(BaseModel):
    params: dict[str, Any] = Field(default_factory=dict)
    object_instance_id: str | None = Field(default=None, max_length=64)
    object_props: dict[str, Any] | None = None


class AutonomyRequest(BaseModel):
    level: Literal["L1", "L2"]


class SentinelStateRequest(BaseModel):
    enabled: bool | None = None
    muted: bool | None = None
    expected_release_id: UUID
    expected_generation: int = Field(ge=0)


class PathRequest(BaseModel):
    source_instance_id: str = Field(max_length=64)
    target_instance_id: str = Field(max_length=64)
    direction: Direction = "both"
    max_depth: int = Field(default=5, ge=1, le=6)
    max_paths: int = Field(default=3, ge=1, le=5)
    release_id: UUID | None = None


class ImpactRequest(BaseModel):
    instance_id: str = Field(max_length=64)
    property: str = Field(max_length=128)
    proposed_value: Any = None
    direction: Direction = "both"
    max_depth: int = Field(default=3, ge=1, le=6)
    release_id: UUID | None = None


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    schema_: dict[str, Any] | None = Field(default=None, alias="schema")


class CypherRequest(BaseModel):
    query: str = Field(min_length=1, max_length=8000)
    params: dict[str, Any] = Field(default_factory=dict)


def _filters(raw: str | None) -> dict[str, list[Any]]:
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except ValueError as exc:
        raise ontology_error("validation_failed", "filters 必须是 JSON 对象") from exc
    if not isinstance(value, dict):
        raise ontology_error("validation_failed", "filters 必须是「属性名 → 允许值列表」")
    return {str(key): items if isinstance(items, list) else [items] for key, items in value.items()}


# ------------------------------------------------------------------ 总览


@router.get("/{ontology_id}/overview", summary="当前发布总览", response_model=ApiResponse[Json])
async def overview(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await cached(
        "overview",
        (workspace_id, ontology_id),
        settings.ontology_cache_overview_ttl_seconds,
        lambda: governance_scripts.read_overview(db, workspace_id, ontology_id),
    )
    return ok(data, request)


@router.get("/{ontology_id}/runtime-summary", summary="运行汇总", response_model=ApiResponse[Json])
async def runtime_summary(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    start: date,
    end: date,
    *, db: DatabaseSession,
):
    data = await cached(
        "runtime_summary",
        (workspace_id, ontology_id, start.isoformat(), end.isoformat()),
        settings.ontology_cache_overview_ttl_seconds,
        lambda: governance_scripts.read_runtime_summary(db, workspace_id, ontology_id, start, end),
    )
    return ok(data, request)


# ------------------------------------------------------------------ 实例浏览


@router.get(
    "/{ontology_id}/instances/catalog", summary="实例目录", response_model=ApiResponse[Json]
)
async def catalog(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await cached(
        "catalog",
        (workspace_id, ontology_id),
        settings.ontology_cache_ttl_seconds,
        lambda: runtime_scripts.read_catalog(db, workspace_id, ontology_id),
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/objects", summary="对象实例分页", response_model=ApiResponse[Json]
)
async def list_objects(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    object_type_id: str = Query(max_length=64),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    keyword: str | None = Query(default=None, max_length=200),
    instance_id: str | None = Query(
        default=None, min_length=1, max_length=64, description="精确匹配实例 ID"
    ),
    external_id: str | None = Query(
        default=None, min_length=1, max_length=255, description="精确匹配外部系统 ID"
    ),
    filters: str | None = Query(default=None, max_length=8000),
    source: str | None = Query(default=None, max_length=16),
    *, db: DatabaseSession,
):
    data = await runtime_scripts.read_object_page(
        db,
        workspace_id,
        ontology_id,
        object_type_id,
        page,
        page_size,
        (keyword or "").strip() or None,
        _filters(filters),
        source,
        instance_id=instance_id,
        external_id=external_id,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/links", summary="关系实例分页", response_model=ApiResponse[Json]
)
async def list_links(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    link_type_id: str = Query(max_length=64),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    keyword: str | None = Query(default=None, max_length=200),
    filters: str | None = Query(default=None, max_length=8000),
    *, db: DatabaseSession,
):
    data = await runtime_scripts.read_link_page(
        db,
        workspace_id,
        ontology_id,
        link_type_id,
        page,
        page_size,
        (keyword or "").strip() or None,
        _filters(filters),
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/stats", summary="类型数据画像", response_model=ApiResponse[Json]
)
async def instance_stats(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    object_type_id: str | None = Query(default=None, max_length=64),
    link_type_id: str | None = Query(default=None, max_length=64),
    *, db: DatabaseSession,
):
    data = await runtime_scripts.read_type_stats(
        db, workspace_id, ontology_id, object_type_id, link_type_id
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/{instance_id}",
    summary="对象实例详情",
    response_model=ApiResponse[Json],
)
async def instance_detail(
    ontology_id: UUID,
    instance_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
):
    data = await runtime_scripts.read_instance_detail(db, workspace_id, ontology_id, instance_id)
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/{instance_id}/facts",
    summary="实例属性事实",
    response_model=ApiResponse[list[Json]],
)
async def instance_facts(
    ontology_id: UUID,
    instance_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=20, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    property_name: str | None = Query(default=None, max_length=128),
    *, db: DatabaseSession,
):
    data = await runtime_scripts.read_instance_facts(
        db,
        workspace_id,
        ontology_id,
        instance_id,
        property_name,
        offset,
        limit,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/instances/{instance_id}/as-of",
    summary="时态回放",
    response_model=ApiResponse[Json],
)
async def instance_as_of(
    ontology_id: UUID,
    instance_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    t: Annotated[datetime, Query(description="回放时刻，ISO 8601；不带时区按 UTC")],
    *, db: DatabaseSession,
):
    cutoff = t if t.tzinfo is not None else t.replace(tzinfo=UTC)
    data = await runtime_scripts.read_instance_as_of(
        db, workspace_id, ontology_id, instance_id, cutoff
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/instances/adopt-legacy",
    summary="认领历史实例（工作区管理员）",
    response_model=ApiResponse[Json],
)
async def adopt_legacy(
    ontology_id: UUID,
    payload: AdoptLegacyRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await runtime_scripts.adopt_legacy(
        db,
        workspace_id,
        ontology_id,
        current_user.id,
        payload.expected_release_id,
        payload.expected_object_instances,
        payload.expected_link_instances,
    )
    await invalidate()
    return ok(data, request)


# ------------------------------------------------------------------ 数据映射


@router.post(
    "/{ontology_id}/mappings/{mapping_id}/apply",
    summary="从数据集重新灌入",
    response_model=ApiResponse[Json],
)
async def apply_mapping(
    db: DatabaseSession,
    ontology_id: UUID,
    mapping_id: str,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    payload: ApplyMappingRequest | None = None,
):
    data = await runtime_actions.apply_mapping(
        db,
        workspace_id,
        ontology_id,
        mapping_id,
        current_user.id,
        expected_release_id=payload.expected_release_id if payload else None,
    )
    return ok(data, request)


# ------------------------------------------------------------------ 治理推演


@router.get(
    "/{ontology_id}/pending-actions", summary="待审批动作", response_model=ApiResponse[list[Json]]
)
async def pending_actions(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    *, db: DatabaseSession,
):
    data = await cached(
        "pending",
        (workspace_id, ontology_id, release_id),
        settings.ontology_cache_short_ttl_seconds,
        lambda: governance_scripts.read_pending_actions(db, workspace_id, ontology_id, release_id),
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/autonomy", summary="自治等级与建议", response_model=ApiResponse[list[Json]]
)
async def autonomy(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_autonomy(db, workspace_id, ontology_id, release_id),
        request,
    )


@router.get(
    "/{ontology_id}/sentinels", summary="当前发布的哨兵", response_model=ApiResponse[list[Json]]
)
async def sentinels(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_sentinels(db, workspace_id, ontology_id, release_id),
        request,
    )


@router.get(
    "/{ontology_id}/object-types/{object_type_id}/aggregates",
    summary="集合指标（对象集函数聚合）",
    response_model=ApiResponse[list[Json]],
)
async def object_set_aggregates(
    ontology_id: UUID,
    object_type_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_object_set_aggregates(
            db, workspace_id, ontology_id, object_type_id
        ),
        request,
    )


@router.get(
    "/{ontology_id}/sentinels/notifications",
    summary="站内通知",
    response_model=ApiResponse[list[Json]],
)
async def sentinel_notifications(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    include_history: bool = Query(default=False),
    limit: int = Query(default=50, ge=1, le=500),
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_notifications(
            db,
            workspace_id,
            ontology_id,
            release_id,
            include_history,
            limit,
        ),
        request,
    )


@router.get(
    "/{ontology_id}/sentinels/cdc-status",
    summary="当前发布的哨兵变化执行链状态",
    response_model=ApiResponse[CdcStatusResponse],
)
async def sentinel_cdc_status(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: Annotated[
        UUID | None, Query(description="当前页面的发布ID，已变更时返回409")
    ] = None,
) -> dict[str, Any]:
    data = await runtime_actions.cdc_status(db, workspace_id, ontology_id, release_id)
    return ok(data, request)


@router.post(
    "/{ontology_id}/sentinels/cdc-dead-letters/{event_id}/replay",
    summary="重新投递当前发布下的一条哨兵死信",
    response_model=ApiResponse[CdcReplayResponse],
)
async def replay_sentinel_event(
    db: DatabaseSession,
    ontology_id: UUID,
    event_id: UUID,
    payload: SentinelReleaseRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
) -> dict[str, Any]:
    data = await CdcService(db).replay(
        workspace_id, ontology_id, event_id, payload.expected_release_id
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/sentinels/run", summary="手动触发哨兵", response_model=ApiResponse[Json]
)
async def run_sentinels(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    payload: SentinelReleaseRequest | None = None,
):
    expected = payload.expected_release_id if payload else None
    return ok(await runtime_actions.run_sentinels(db, workspace_id, ontology_id, expected), request)


@router.patch(
    "/{ontology_id}/sentinels/{sentinel_id}/operational-state",
    summary="哨兵启停与静默",
    response_model=ApiResponse[Json],
)
async def set_sentinel_state(
    db: DatabaseSession,
    ontology_id: UUID,
    sentinel_id: str,
    payload: SentinelStateRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
):
    data = await runtime_actions.set_sentinel_state(
        db, workspace_id,
        ontology_id,
        sentinel_id,
        payload.enabled,
        payload.muted,
        payload.expected_release_id,
        payload.expected_generation,
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/sentinel-firings",
    summary="哨兵触发记录",
    response_model=ApiResponse[list[Json]],
)
async def sentinel_firings(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: UUID | None = None,
    limit: int = Query(default=100, ge=1, le=500),
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_firings(
            db, workspace_id, ontology_id, release_id, limit
        ),
        request,
    )


@router.get(
    "/{ontology_id}/facts/recent", summary="本体事实流", response_model=ApiResponse[list[Json]]
)
async def recent_facts(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=30, ge=1, le=200),
    kind: str | None = Query(default=None, max_length=16),
    release_id: UUID | None = None,
    *, db: DatabaseSession,
):
    data = await governance_scripts.read_recent_facts(
        db, workspace_id, ontology_id, release_id, kind, limit
    )
    return ok(data, request)


@router.get(
    "/{ontology_id}/action-logs",
    summary="动作执行日志",
    description="传入发布、动作、状态或偏移时返回分页。仅传条数或省略查询参数时返回日志数组。",
    response_model=ApiResponse[list[Json] | PageResponse[Json]],
)
async def action_logs(
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=200, ge=1, le=500),
    offset: int | None = Query(default=None, ge=0, le=2**63 - 1),
    release_id: UUID | None = None,
    action_id: UUID | None = None,
    status: ActionLogStatus | None = None,
    *, db: DatabaseSession,
):
    return ok(
        await governance_scripts.read_action_logs(
            db,
            workspace_id,
            ontology_id,
            limit,
            release_id=release_id,
            action_id=str(action_id) if action_id is not None else None,
            status=status,
            offset=offset,
        ),
        request,
    )


@router.post(
    "/{ontology_id}/action-logs/{log_id}/decision",
    summary="审批裁决（工作区管理员）",
    response_model=ApiResponse[Json],
)
async def decide(
    db: DatabaseSession,
    ontology_id: UUID,
    log_id: UUID,
    payload: DecideRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await runtime_actions.decide(
        db, workspace_id,
        ontology_id,
        log_id,
        payload.decision,
        payload.reason,
        payload.release_id,
        current_user.id,
    )
    return ok(data, request)


# ------------------------------------------------------------------ 图谱运行


@router.post(
    "/{ontology_id}/actions/{action_id}/run", summary="执行动作", response_model=ApiResponse[Json]
)
async def run_action(
    db: DatabaseSession,
    ontology_id: UUID,
    action_id: str,
    payload: RunActionRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await runtime_actions.run_action(
        db, workspace_id,
        ontology_id,
        action_id,
        payload.target_instance_id,
        payload.parameters,
        payload.dry_run,
        current_user.id,
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/functions/{function_id}/test",
    summary="测试函数",
    response_model=ApiResponse[Json],
)
async def test_function(
    ontology_id: UUID,
    function_id: str,
    payload: TestFunctionRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await governance_scripts.run_function_test(
        db,
        workspace_id,
        ontology_id,
        function_id,
        payload.params,
        payload.object_instance_id,
        payload.object_props,
    )
    return ok(data, request)


@router.put(
    "/{ontology_id}/actions/{action_id}/autonomy",
    summary="切换自治等级",
    response_model=ApiResponse[Json],
)
async def set_autonomy(
    ontology_id: UUID,
    action_id: str,
    payload: AutonomyRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await governance_scripts.set_autonomy_level(
        db,
        workspace_id,
        ontology_id,
        action_id,
        payload.level,
        current_user.id,
    )
    await invalidate()
    return ok(data, request)


# ------------------------------------------------------------------ 图投影（Neo4j）


@router.get("/{ontology_id}/graph", summary="本体图", response_model=ApiResponse[Json])
async def graph(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=200, ge=1, le=2000),
    label_filter: str | None = Query(default=None, max_length=200),
):
    return ok(
        await graph_actions.graph(db, workspace_id, ontology_id, limit, label_filter), request
    )


@router.get(
    "/{ontology_id}/graph/neighbors/{node_id}", summary="节点邻居", response_model=ApiResponse[Json]
)
async def graph_neighbors(
    db: DatabaseSession,
    ontology_id: UUID,
    node_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    depth: int = Query(default=1, ge=1, le=5),
):
    return ok(
        await graph_actions.neighbors(db, workspace_id, ontology_id, node_id, depth), request
    )


@router.get("/{ontology_id}/graph/path", summary="两节点最短路径", response_model=ApiResponse[Json])
async def graph_path(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    src: str = Query(max_length=200),
    tgt: str = Query(max_length=200),
):
    return ok(await graph_actions.shortest_path(db, workspace_id, ontology_id, src, tgt), request)


@router.get(
    "/{ontology_id}/graph/degree/{node_id}", summary="节点度数", response_model=ApiResponse[Json]
)
async def graph_degree(
    db: DatabaseSession,
    ontology_id: UUID,
    node_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
):
    return ok(await graph_actions.degree(db, workspace_id, ontology_id, node_id), request)


@router.get(
    "/{ontology_id}/graph/top-nodes", summary="连接最多的节点", response_model=ApiResponse[Json]
)
async def graph_top_nodes(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    limit: int = Query(default=10, ge=1, le=100),
):
    return ok(await graph_actions.top_nodes(db, workspace_id, ontology_id, limit), request)


@router.post("/{ontology_id}/graph/ask", summary="自然语言查询", response_model=ApiResponse[Json])
async def graph_ask(
    models: Annotated[ModelResolver, Depends(get_model_resolver)],
    db: DatabaseSession,
    ontology_id: UUID,
    payload: AskRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await graph_actions.ask(
        db, workspace_id, ontology_id, current_user.id, payload.question, payload.schema_, models
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/graph/cypher",
    summary="只读 Cypher（工作区管理员）",
    response_model=ApiResponse[Json],
)
async def graph_cypher(
    db: DatabaseSession,
    ontology_id: UUID,
    payload: CypherRequest,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await graph_actions.cypher(
        db, workspace_id, ontology_id, current_user.id, payload.query, payload.params
    )
    return ok(data, request)


@router.post(
    "/{ontology_id}/graph/sync",
    summary="从 PostgreSQL 重建投影（工作区管理员）",
    response_model=ApiResponse[Json],
)
async def graph_sync(
    db: DatabaseSession,
    ontology_id: UUID,
    request: Request,
    current_user: CurrentUser,
    workspace_id: CurrentWorkspaceId,
):
    data = await graph_actions.resync(db, workspace_id, ontology_id, current_user.id)
    await invalidate()
    return ok(data, request)


# ------------------------------------------------------------------ 本体网络


@network_router.get("/overview", summary="网络总览", response_model=ApiResponse[list[Json]])
async def network_overview(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    fresh: bool = Query(default=False, description="跳过缓存直接查库，手动刷新时用"),
    *, db: DatabaseSession,
):
    async def load():
        return await network_scripts.read_network_overview(db, workspace_id)

    if fresh:
        return ok(await load(), request)
    data = await cached(
        "network_overview", (workspace_id,), settings.ontology_cache_ttl_seconds, load
    )
    return ok(data, request)


@network_router.get("/graph", summary="网络图", response_model=ApiResponse[Json])
async def network_graph(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    ontology_ids: str = Query(max_length=2000, description="逗号分隔，最多 12 个，超过 422"),
    level: int = Query(default=1, ge=1, le=2),
    query: str | None = Query(default=None, max_length=200),
    limit_per_type: int = Query(default=20, ge=1, le=200),
    bridge_same_name: bool = Query(default=True),
    fresh: bool = Query(
        default=False, description="与总览同口径的刷新标记；建图本身不缓存，实例计数总是直查"
    ),
    *, db: DatabaseSession,
):
    try:
        ids = [UUID(item.strip()) for item in ontology_ids.split(",") if item.strip()]
    except ValueError as exc:
        raise ontology_error("validation_failed", "ontology_ids 必须是逗号分隔的 UUID") from exc
    data = await network_scripts.read_network_graph(
        db,
        workspace_id,
        ids,
        level,
        query,
        limit_per_type,
        bridge_same_name,
    )
    return ok(data, request)


@network_router.get(
    "/{ontology_id}/instances/{instance_id}", summary="实例详情", response_model=ApiResponse[Json]
)
async def network_instance(
    ontology_id: UUID,
    instance_id: str,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    release_id: Annotated[
        UUID | None, Query(description="建图时所用发布；不是当前发布时 409")
    ] = None,
    *,
    db: DatabaseSession,
):
    return ok(
        await network_scripts.read_instance_detail(
            db,
            workspace_id,
            ontology_id,
            instance_id,
            release_id,
        ),
        request,
    )


@network_router.post("/{ontology_id}/paths", summary="路径查找", response_model=ApiResponse[Json])
async def network_paths(
    ontology_id: UUID,
    payload: PathRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await network_scripts.find_paths(
        db,
        workspace_id,
        ontology_id,
        payload.source_instance_id,
        payload.target_instance_id,
        payload.direction,
        payload.max_depth,
        payload.max_paths,
        payload.release_id,
    )
    return ok(data, request)


@network_router.post(
    "/{ontology_id}/impact", summary="变更影响分析", response_model=ApiResponse[Json]
)
async def network_impact(
    ontology_id: UUID,
    payload: ImpactRequest,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *, db: DatabaseSession,
):
    data = await network_scripts.analyze_impact(
        db,
        workspace_id,
        ontology_id,
        payload.instance_id,
        payload.property,
        payload.proposed_value,
        payload.direction,
        payload.max_depth,
        payload.release_id,
    )
    return ok(data, request)
