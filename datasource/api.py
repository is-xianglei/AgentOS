"""数据源管理 API。"""

import logging
from typing import cast
from uuid import UUID

from fastapi import APIRouter, Request

from api.deps import CurrentUser, CurrentWorkspaceId, DatabaseSession
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.responses import ApiResponse, ok
from datasource import service
from datasource.actions import SourceConnection, adapter_for, read_metadata
from datasource.repository import DataSourceRepository
from datasource.schemas import (
    DataSourceCreate,
    DataSourceGrantReplace,
    DataSourceGrantResponse,
    DataSourceResponse,
    DataSourceTestResponse,
    DataSourceUpdate,
    MetadataColumn,
    MetadataResponse,
    MetadataTable,
    SourceType,
)

router = APIRouter()
logger = logging.getLogger(__name__)


@router.get("", response_model=ApiResponse[list[DataSourceResponse]])
async def list_data_sources(
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    return ok(await service.list_sources(db, workspace_id, user.id), request)


@router.post("", response_model=ApiResponse[DataSourceResponse])
async def create_data_source(
    payload: DataSourceCreate,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    return ok(await service.create_source(db, workspace_id, user.id, payload), request)


@router.patch("/{source_id}", response_model=ApiResponse[DataSourceResponse])
async def update_data_source(
    source_id: UUID,
    payload: DataSourceUpdate,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    del user
    return ok(await service.update_source(db, workspace_id, source_id, payload), request)


@router.delete("/{source_id}", response_model=ApiResponse[dict[str, bool]])
async def delete_data_source(
    source_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    del user
    await service.delete_source(db, workspace_id, source_id)
    return ok({"deleted": True}, request)


@router.post("/{source_id}/test", response_model=ApiResponse[DataSourceTestResponse])
async def test_data_source(
    source_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    record = await DataSourceRepository(db).get(workspace_id, source_id)
    if record is None:
        from core.errors import AgentException

        raise AgentException.message("数据源不存在", status_code=404)
    await AuthorizationService(db).require(workspace_id, user.id, Permission.DATASOURCE_MANAGE)
    source_type = cast(SourceType, record.source_type)
    try:
        latency_ms = await adapter_for(SourceConnection.from_record(record)).test()
    except Exception as exc:
        record.status = "error"
        record.last_error = f"连接测试失败（{type(exc).__name__}）"
        logger.exception(
            "数据源连接测试失败",
            extra={"workspace_id": str(workspace_id), "data_source_id": str(source_id)},
        )
        await db.flush()
        return ok(
            DataSourceTestResponse(
                success=False,
                source_type=source_type,
                latency_ms=0,
                error="连接测试失败，请检查地址、凭据和网络配置",
            ),
            request,
        )
    record.status = "active"
    record.last_error = None
    await db.flush()
    return ok(
        DataSourceTestResponse(success=True, source_type=source_type, latency_ms=latency_ms),
        request,
    )


@router.put(
    "/{source_id}/grants",
    response_model=ApiResponse[list[DataSourceGrantResponse]],
)
async def replace_data_source_grants(
    source_id: UUID,
    payload: DataSourceGrantReplace,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    grants = await service.replace_grants(
        db,
        workspace_id,
        source_id,
        user.id,
        [(item.member_id, item.can_query) for item in payload.grants],
    )
    return ok(grants, request)


@router.get(
    "/{source_id}/grants",
    response_model=ApiResponse[list[DataSourceGrantResponse]],
)
async def list_data_source_grants(
    source_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    *,
    db: DatabaseSession,
):
    return ok(await service.list_grants(db, workspace_id, source_id), request)


@router.post(
    "/{source_id}/metadata",
    response_model=ApiResponse[MetadataResponse],
)
async def data_source_metadata(
    source_id: UUID,
    request: Request,
    workspace_id: CurrentWorkspaceId,
    user: CurrentUser,
    *,
    db: DatabaseSession,
):
    record = await service.require_use(db, workspace_id, user.id, source_id)
    rows = await read_metadata(record)
    tables: dict[tuple[str | None, str], MetadataTable] = {}
    for row in rows:
        key = (row.get("schema_name"), row["name"])
        if key not in tables:
            tables[key] = MetadataTable(
                schema_name=row.get("schema_name"),
                name=row["name"],
                kind=row.get("kind") or "TABLE",
                comment=row.get("table_comment"),
                columns=[],
            )
        column = MetadataColumn(
            name=row["column_name"],
            source_type=row.get("source_type"),
            nullable=row.get("nullable"),
            comment=row.get("column_comment"),
        )
        tables[key].columns.append(column)
    return ok(MetadataResponse(items=list(tables.values())), request)
