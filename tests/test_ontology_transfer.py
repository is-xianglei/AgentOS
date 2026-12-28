"""完整本体迁移的文件契约与 PostgreSQL 回归。仅在专用测试库的临时 schema 执行并回滚。"""

import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid7

import httpx
import pytest
import sqlalchemy as sa
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.config import settings
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from database.engine import build_engine
from dataset.models import DatasetRecord, DatasetVersionRecord
from ontology import actions, service, snapshot
from ontology.exploration.canvas import canvas_from_snapshot
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from ontology.schemas import DraftCreateRequest
from ontology.transfer import parse_package, restore_semantic
from ontology_runtime.governance import GovernanceService
from ontology_runtime.models import (
    OntologyDynamicSentinelRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelRuntimeRecord,
)
from user.models import UserRecord
from workspace.models import WorkspaceRecord


@pytest.fixture
def package() -> dict[str, Any]:
    dataset = str(uuid7())
    obj, link, action, function = (str(uuid7()) for _ in range(4))
    rule = {"id": "r1", "config": {"type": "create_link", "link_type_id": link}}
    order = {
        "id": obj,
        "name": "Order",
        "primary_key": "code",
        "properties": [
            {"id": "p1", "name": "code", "required": True},
            {"id": "p2", "name": "total", "source": "computed", "function_id": function},
        ],
    }
    sentinel = {
        "id": str(uuid7()),
        "name": "复核",
        "enabled": True,
        "bindings": [{"alias": "a", "object_type_id": obj}],
        "action_ids": [action],
    }
    structure = {
        "object_types": [order],
        "link_types": [
            {
                "id": link,
                "name": "parent",
                "source_object_type_id": obj,
                "target_object_type_id": obj,
            }
        ],
        "actions": [{"id": action, "name": "assign", "object_type_id": obj, "rules": [rule]}],
        "functions": [{"id": function, "name": "sum", "target_object_type_id": obj, "body": "1"}],
        "sentinels": [sentinel],
        "mappings": [
            {
                "id": str(uuid7()),
                "target_object_type_id": obj,
                "curated_dataset_id": dataset,
                "field_mapping": {"code": "code"},
            }
        ],
        "link_mappings": [
            {
                "id": str(uuid7()),
                "link_type_id": link,
                "edge_dataset_id": dataset,
                "src_key": "code",
                "tgt_key": "parent",
            }
        ],
    }
    objects = [
        {
            "instance_key": key,
            "object_type_id": obj,
            "primary_key_value": key,
            "source": "pipeline",
            "external_id": f"{dataset}:{key}",
            "properties": {"code": key},
            "computed": {"total": 9007199254740993},
        }
        for key in ("A", "B")
    ]
    edge = {
        "link_key": "AB",
        "source_instance_key": "A",
        "target_instance_key": "B",
        "link_type_id": link,
        "properties": {"备注": "有效"},
    }
    return {
        "format": "ontology-structure",
        "format_version": 2,
        "exported_at": datetime.now(UTC).isoformat(),
        "ontology": {
            "id": str(uuid7()),
            "name": "订单",
            "domain": "零售",
            "description": "上下游",
            "icon": "box",
            "source_version": "v1",
            "source_status": "published",
        },
        "structure": structure,
        "canvas_layout": {
            f"l1:{obj}": {"x": 1, "y": 2},
            f"l2:property:{obj}:p1": {"x": 4, "y": 5},
            f"dataset:{dataset}": {"x": 3, "y": 8},
            "l1:unknown": {"x": True, "y": 5},
        },
        "semantic": {
            "document_title": "供应链",
            "document_md": "# 业务\n订单",
            "canvas": {"revision": 2, "objects": [{"id": 7, "name": "Order"}]},
            "semantic_revision": 3,
            "updated_at": None,
            "stale_structure_hash": None,
        },
        "datasets": [{"id": dataset, "name": "订单源"}],
        "dynamic_sentinels": [{**sentinel, "id": str(uuid7()), "name": "动态复核"}],
        "instances": {"objects": objects, "links": [edge]},
    }


@pytest.mark.parametrize("version", [True, "2", 3, None])
def test_unsupported_package_version(package: dict[str, Any], version: Any) -> None:
    package["format_version"] = version
    with pytest.raises(AgentException) as error:
        parse_package(package)
    assert error.value.status_code == 422
    assert error.value.details["errors"][0]["code"] == "version_invalid"


def test_package_versions_and_invalid_values(package: dict[str, Any]) -> None:
    legacy = {k: package[k] for k in ("format", "exported_at", "ontology", "canvas_layout")}
    legacy["format_version"] = 1
    legacy["structure"] = {k: package["structure"][k] for k in snapshot.COLLECTIONS[:4]}
    converted, bindings = parse_package(legacy)
    assert converted.instances is None and not bindings
    with pytest.raises(AgentException):
        parse_package({**legacy, "instances": package["instances"]})
    with pytest.raises(AgentException):
        parse_package({**package, "structure": {"object_types": [None]}})
    with pytest.raises(AgentException):
        parse_package({**package, "instances": {"objects": []}})
    empty, _ = parse_package({**package, "structure": snapshot.empty_snapshot()})
    assert not empty.structure["object_types"]
    package["semantic"]["stale_structure_hash"] = "a" * 64
    full, _ = parse_package(package)
    restored = restore_semantic(full.semantic, "new")
    assert restored and restored["structure_hash"] == "a" * 64
    package["instances"]["objects"][0]["properties"]["code"] = "\0"
    with pytest.raises(AgentException):
        parse_package(package)


def test_imported_numbers_on_exploration_canvas(package: dict[str, Any]) -> None:
    """没有业务画布的导入包从结构初始化，数值属性和动作参数沿用同一转换规则。"""
    package["semantic"] = None
    structure = package["structure"]
    structure["object_types"][0]["properties"][1]["type"] = "number"
    structure["actions"][0]["parameters"] = [
        {"id": "amount", "name": "amount", "type": "number", "required": True},
        {"id": "count", "name": "count", "type": "integer"},
    ]
    imported, _ = parse_package(package)
    before = deepcopy(imported.structure)
    canvas = canvas_from_snapshot(imported.structure)
    attributes = canvas["objects"][0]["attributes"]
    inputs = canvas["behaviors"][0]["inputs"]
    assert [field["type_hint"] for field in attributes] == ["string", "decimal"]
    assert [field["type_hint"] for field in inputs] == ["decimal", "integer"]
    assert inputs[0]["required"] is True
    assert imported.structure == before


def test_unknown_snapshot_type_still_fails_canvas_validation(package: dict[str, Any]) -> None:
    structure = package["structure"]
    structure["object_types"][0]["properties"][0]["type"] = "unknown"
    with pytest.raises(AgentException) as error:
        canvas_from_snapshot(structure)
    assert error.value.error_code == "exploration_canvas_invalid"
    assert error.value.details["field"] == "attributes.0.type_hint"


async def _verify_http(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, ontology_id: UUID
) -> None:
    from api import deps
    from ontology.api import router

    app = FastAPI()
    app.include_router(router, prefix="/api/ontologies")
    app.add_exception_handler(AgentException, agent_error_handler)
    app.dependency_overrides[deps.get_db] = lambda: db
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=user_id)
    assert required_permission("ontology.api", "preview_import") == Permission.ONTOLOGY_WRITE
    assert required_permission("ontology.api", "import_ontology") == Permission.ONTOLOGY_WRITE
    assert required_permission("ontology.api", "export_ontology") == Permission.ONTOLOGY_READ
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        url = f"/api/ontologies/{ontology_id}/export"
        wrapped = await client.get(url)
        assert wrapped.status_code == 200 and wrapped.json()["data"]["format_version"] == 2
        file = await client.get(url, params={"download": True})
        assert file.status_code == 200 and "attachment" in file.headers["content-disposition"]
        assert file.headers["cache-control"] == "no-store"
        assert file.json()["instances"] == wrapped.json()["data"]["instances"]
        assert b"9007199254740993" in file.content
        headers = {"Content-Type": "application/json"}
        preview = await client.post(
            "/api/ontologies/import/preview", content=file.content, headers=headers
        )
        assert preview.status_code == 200
        assert preview.json()["data"]["counts"]["links"] == 1
        assert preview.json()["data"]["counts"]["action_rules"] == 1
        assert not preview.json()["data"]["errors"]
        bad = file.json()
        bad["instances"]["links"][0]["link_type_id"] = "missing"
        failed = await client.post("/api/ontologies/import", json=bad)
        assert failed.status_code == 422
        assert failed.json()["error"]["details"]["errors"][0]["path"].endswith("link_type_id")
        imported = await client.post(
            "/api/ontologies/import", content=file.content, headers=headers
        )
        assert imported.status_code == 200
        result = imported.json()["data"]
        assert result["ontology"]["name"] == preview.json()["data"]["name"]
        assert result["counts"] == preview.json()["data"]["counts"]

        # 新建的空 v0 也可以完整往返，旧版文件仍只允许携带原来的四个集合。
        legacy = file.json()
        for field in ("datasets", "dynamic_sentinels", "semantic", "instances"):
            legacy.pop(field)
        legacy["format_version"] = 1
        for field in ("sentinels", "mappings", "link_mappings"):
            legacy["structure"].pop(field)
        imported = await client.post("/api/ontologies/import", json=legacy)
        assert imported.status_code == 200
        counts = imported.json()["data"]["counts"]
        assert counts["object_types"] == 1 and counts["objects"] == counts["sentinels"] == 0
        empty = file.json()
        empty.update(
            structure=snapshot.empty_snapshot(),
            instances={"objects": [], "links": []},
            datasets=[],
            dynamic_sentinels=[],
            canvas_layout={},
            semantic=None,
        )
        imported = await client.post("/api/ontologies/import", json=empty)
        assert imported.status_code == 200
        empty_id = imported.json()["data"]["ontology"]["id"]
        again = await client.get(f"/api/ontologies/{empty_id}/export?download=true")
        assert again.json()["structure"] == snapshot.empty_snapshot()
        assert again.json()["instances"] == empty["instances"]


async def _exercise(
    db: AsyncSession, package: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    workspace_id, user_id, other_id, target_id = uuid7(), uuid7(), uuid7(), uuid7()
    db.add(UserRecord(id=user_id, email="demo@example.invalid", username="demo", password="unused"))
    db.add(WorkspaceRecord(id=workspace_id, name="demo", slug="demo", display_name="示例"))
    db.add(WorkspaceRecord(id=other_id, name="other", slug="other", display_name="另一工作区"))
    await db.flush()
    source_id = package["datasets"][0]["id"]
    columns = [{"name": "code"}, {"name": "parent"}]
    for workspace, identifier in ((workspace_id, target_id), (other_id, UUID(source_id))):
        dataset = DatasetRecord(
            workspace_id=workspace,
            name="订单源",
            kind="raw",
            source="upload",
            id=identifier,
            columns=columns,
        )
        db.add(dataset)
    await db.flush()
    preview = await service.preview_import(db, workspace_id, package)
    assert preview.datasets[0].target_id is None
    assert preview.errors[0]["code"] == "mapping_dataset_missing"
    with pytest.raises(AgentException):
        await service.import_ontology(db, workspace_id, user_id, package)
    curated_id = uuid7()
    curated = DatasetRecord(
        workspace_id=workspace_id,
        name="待审核订单",
        kind="curated",
        source="pipeline",
        id=curated_id,
        columns=columns,
    )
    db.add(curated)
    await db.flush()
    package["dataset_bindings"] = {source_id: str(curated_id)}
    pending = await service.preview_import(db, workspace_id, package)
    assert pending.errors[0]["code"] == "dataset_review_pending"
    with pytest.raises(AgentException):
        await service.import_ontology(db, workspace_id, user_id, package)
    approved = DatasetVersionRecord(
        dataset_id=curated_id,
        version_no=1,
        columns=columns,
        checksum="a" * 64,
        review_status="approved",
    )
    db.add(approved)
    await db.flush()
    curated.latest_version_id = approved.id
    await db.flush()
    assert not (await service.preview_import(db, workspace_id, package)).errors
    package["dataset_bindings"] = {source_id: str(target_id)}
    preview = await service.preview_import(db, workspace_id, package)
    assert not preview.errors and preview.counts["objects"] == 2
    assert preview.counts["canvas_layout"] == 3
    assert await db.scalar(sa.select(OntologyDomainRecord.id)) is None
    broken = deepcopy(package)
    broken["instances"]["links"][0]["source_instance_key"] = "bad"
    with pytest.raises(AgentException, match="实例"):
        await service.import_ontology(db, workspace_id, user_id, broken)
    broken = deepcopy(package)
    broken["structure"]["link_mappings"][0]["src_key"] = "unknown_column"
    with pytest.raises(AgentException):
        await service.import_ontology(db, workspace_id, user_id, broken)
    broken = deepcopy(package)
    broken["structure"]["link_types"][0]["target_object_type_id"] = str(uuid7())
    with pytest.raises(AgentException):
        await service.import_ontology(db, workspace_id, user_id, broken)
    broken = deepcopy(package)
    broken["semantic"]["canvas"]["objects"] = ["unknown"]
    with pytest.raises(AgentException) as error:
        await service.preview_import(db, workspace_id, broken)
    assert error.value.details["errors"][0]["code"] == "canvas_invalid"
    assert await db.scalar(sa.select(OntologyRecord.id)) is None

    # 运行态写入后再故障，检查整个事务回滚，连自动创建的领域也不能留下。
    with monkeypatch.context() as patch:
        fail = AsyncMock(side_effect=RuntimeError("写入中断"))
        patch.setattr(GovernanceService, "import_dynamic_definitions", fail)
        with pytest.raises(RuntimeError, match="写入中断"):
            async with db.begin_nested():
                await service.import_ontology(db, workspace_id, user_id, package)
    for model in (
        OntologyDomainRecord,
        OntologyRecord,
        OntologyVersionRecord,
        OntologyObjectInstanceRecord,
        OntologyLinkInstanceRecord,
        OntologyFactRecord,
        OntologyMappingSourceRecord,
        OntologySentinelRuntimeRecord,
    ):
        assert await db.scalar(sa.select(model.id)) is None

    monkeypatch.setattr("ontology.release.neo4j_configured", lambda: False)
    invalidate = AsyncMock()
    monkeypatch.setattr(actions, "invalidate", invalidate)
    result = await actions.import_ontology(db, workspace_id, user_id, package)
    invalidate.assert_awaited_once()
    assert result.ontology.status == "published"
    assert result.version.version_number == "v0"
    assert result.counts == preview.counts
    assert not await db.scalar(sa.select(OntologySentinelRuntimeRecord.enabled))
    dynamic = await db.scalar(sa.select(OntologyDynamicSentinelRecord))
    assert dynamic and not dynamic.enabled and dynamic.bound_release_id == result.version.id
    assert await db.scalar(sa.select(OntologyFactRecord.source)) == "import"
    sources = list(await db.scalars(sa.select(OntologyMappingSourceRecord)))
    assert len(sources) == 2 and all(row.dataset_id == target_id for row in sources)
    assert all(row.status == "pending" for row in sources)
    with pytest.raises(AgentException):
        await service.export_ontology(db, other_id, result.ontology.id)
    first = await service.export_ontology(db, workspace_id, result.ontology.id)
    data = json.loads(first.model_dump_json())
    assert data["semantic"] == package["semantic"]
    assert data["datasets"][0]["id"] == str(target_id)
    assert "dataset_bindings" not in data
    assert first.canvas_layout and f"dataset:{target_id}" in first.canvas_layout
    assert data["structure"]["mappings"][0]["curated_dataset_id"] == str(target_id)
    assert data["structure"]["link_mappings"][0]["edge_dataset_id"] == str(target_id)
    second = await service.import_ontology(db, workspace_id, user_id, data)
    assert second.ontology.name == "订单（2）"
    assert second.counts == result.counts
    exported = await service.export_ontology(db, workspace_id, second.ontology.id)
    structure = exported.structure
    obj = structure["object_types"][0]
    link = structure["link_types"][0]
    action = structure["actions"][0]
    assert obj["id"] != first.structure["object_types"][0]["id"]
    assert obj["properties"][1]["function_id"] == structure["functions"][0]["id"]
    assert action["rules"][0]["config"]["link_type_id"] == link["id"]
    assert structure["sentinels"][0]["action_ids"] == [action["id"]]
    assert exported.dynamic_sentinels[0]["bindings"][0]["object_type_id"] == obj["id"]
    assert exported.canvas_layout and f"l1:{obj['id']}" in exported.canvas_layout
    assert f"l2:property:{obj['id']}:{obj['properties'][0]['id']}" in exported.canvas_layout
    assert exported.instances and len(exported.instances.objects) == 2
    rows = {item.primary_key_value: item for item in exported.instances.objects}
    assert rows["A"].computed["total"] == 9007199254740993
    assert rows["A"].external_id == f"{target_id}:A"
    edge = exported.instances.links[0]
    assert edge.link_type_id == link["id"] and edge.properties == {"备注": "有效"}
    assert edge.source_instance_key == rows["A"].instance_key
    assert edge.target_instance_key == rows["B"].instance_key
    draft = await service.OntologyService(db).create_draft(
        workspace_id, second.ontology.id, second.version.id, user_id, DraftCreateRequest()
    )
    draft_pack = await service.export_ontology(
        db, workspace_id, second.ontology.id, version_id=draft.id
    )
    assert draft_pack.instances is None and draft_pack.dynamic_sentinels == []
    assert draft_pack.semantic == first.semantic
    definition_only = await service.import_ontology(
        db, workspace_id, user_id, draft_pack.model_dump(mode="json")
    )
    assert definition_only.counts["objects"] == definition_only.counts["links"] == 0
    assert definition_only.counts["mappings"] == definition_only.counts["sentinels"] == 1
    await _verify_http(db, workspace_id, user_id, second.ontology.id)


async def _run(package: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = sa.make_url(settings.test_database_url)
    main = sa.make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    engine = build_engine(config)
    schema = "test_ontology_" + uuid7().hex
    schemas = {key: schema for key in ("organization", "dataset", "ontology", "runtime")}
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            await conn.execution_options(schema_translate_map=schemas)
            # 动态哨兵的可选来源会话仅需一个外键目标，不启动会话运行时。
            await conn.exec_driver_sql(f"CREATE TABLE {schema}.sessions (id uuid PRIMARY KEY)")
            for model in (
                UserRecord,
                WorkspaceRecord,
                OntologyDomainRecord,
                OntologyRecord,
                OntologyVersionRecord,
                DatasetRecord,
                DatasetVersionRecord,
                OntologyObjectInstanceRecord,
                OntologyLinkInstanceRecord,
                OntologyFactRecord,
                OntologyMappingSourceRecord,
                OntologySentinelRuntimeRecord,
                OntologyDynamicSentinelRecord,
            ):
                table = model.__table__
                assert isinstance(table, sa.Table)
                await conn.run_sync(table.create)
            async with AsyncSession(
                conn, join_transaction_mode="create_savepoint", expire_on_commit=False
            ) as db:
                await _exercise(db, package, monkeypatch)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_ontology_transfer_postgres(
    package: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    asyncio.run(_run(package, monkeypatch))
