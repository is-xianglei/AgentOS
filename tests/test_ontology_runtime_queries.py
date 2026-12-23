import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateTable

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from core.config import settings
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from core.responses import PageResponse
from database.base import Base
from database.engine import connect_args
from dataset.models import DatasetRecord, DatasetVersionRecord
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.projection import ProjectionDataset, project
from ontology_runtime import actions as runtime_actions
from ontology_runtime import governance
from ontology_runtime.api import router
from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyDynamicSentinelRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelCdcRecord,
    OntologySentinelFiringRecord,
)
from ontology_runtime.service import OntologyRuntimeService


@asynccontextmanager
async def temporary_runtime_tables(*models: type[Base]) -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    engine = create_async_engine(url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as connection:
            await connection.execution_options(
                schema_translate_map={"ontology": "pg_temp", "dataset": "pg_temp"}
            )
            for model in models:
                table = CreateTable(model.__table__, include_foreign_key_constraints=[])
                await connection.execute(table)
            async with AsyncSession(bind=connection) as db:
                yield db
    finally:
        await engine.dispose()


def test_runtime_query_parameters_and_action_log_response_shapes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(router)
    workspace_id, ontology_id, release_id, action_id = (uuid4() for _ in range(4))
    db = object()
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[get_db] = lambda: db
    read = AsyncMock(return_value=[{"id": "old"}])
    monkeypatch.setattr(governance, "read_action_logs", read)

    with TestClient(app) as client:
        path = f"/{ontology_id}/action-logs"
        assert client.get(path, params={"limit": 1}).json()["data"] == [{"id": "old"}]
        read.assert_awaited_once_with(
            db, workspace_id, ontology_id, 1, release_id=None, action_id=None, status=None,
            offset=None,
        )

        read.reset_mock(return_value=True)
        read.return_value = PageResponse(items=[{"id": "new"}], total=4, limit=1, offset=0)
        params = {
            "release_id": release_id, "action_id": action_id, "status": "success",
            "offset": 0, "limit": 1,
        }
        body = client.get(path, params=params).json()["data"]
        assert body == {"items": [{"id": "new"}], "total": 4, "limit": 1, "offset": 0}
        read.assert_awaited_once_with(
            db, workspace_id, ontology_id, 1, release_id=release_id, action_id=str(action_id),
            status="success", offset=0,
        )
        for invalid in ({"offset": -1}, {"action_id": "bad"}, {"status": "unknown"}):
            assert client.get(path, params=invalid).status_code == 422


def test_apply_mapping_forwards_expected_release_id(monkeypatch: pytest.MonkeyPatch) -> None:
    app = FastAPI()
    app.include_router(router)
    workspace_id, ontology_id, release_id, actor_id = (uuid4() for _ in range(4))
    db = object()
    app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    apply = AsyncMock(return_value={"total_entities": 0})
    monkeypatch.setattr(runtime_actions, "apply_mapping", apply)

    with TestClient(app) as client:
        path = f"/{ontology_id}/mappings/mapping-1/apply"
        response = client.post(path, json={"expected_release_id": str(release_id)})
        assert response.status_code == 200
        assert response.json()["data"] == {"total_entities": 0}
        apply.assert_awaited_once_with(
            db, workspace_id, ontology_id, "mapping-1", actor_id, expected_release_id=release_id
        )

        apply.reset_mock()
        assert client.post(path).status_code == 200
        apply.assert_awaited_once_with(
            db, workspace_id, ontology_id, "mapping-1", actor_id, expected_release_id=None
        )
        assert client.post(path, json={"expected_release_id": "invalid"}).status_code == 422


def test_apply_mapping_rejects_old_release_before_writes_with_postgres() -> None:
    async def verify() -> None:
        models = (OntologyRecord, OntologyVersionRecord, OntologyMappingSourceRecord)
        async with temporary_runtime_tables(*models) as db:
            workspace_id, old_release, current_release = (uuid4() for _ in range(3))
            ontology_id, mapping_id, dataset_id, actor_id = (uuid4() for _ in range(4))
            ontology = OntologyRecord(
                id=ontology_id,
                workspace_id=workspace_id,
                domain_id=uuid4(),
                name="映射版本校验",
                current_release_id=current_release,
                projection_status="ready",
            )
            mapping = {"id": str(mapping_id), "curated_dataset_id": str(dataset_id)}
            snapshot = {"mappings": [mapping]}
            release = OntologyVersionRecord(
                id=current_release,
                ontology_id=ontology_id,
                version_number="v2",
                node_kind="release",
                lifecycle_status="released",
                snapshot=snapshot,
                snapshot_hash="0" * 64,
            )
            source = OntologyMappingSourceRecord(
                ontology_id=ontology_id,
                release_id=current_release,
                mapping_id=str(mapping_id),
                mapping_kind="object",
                dataset_id=dataset_id,
                role="object",
                status="pending",
            )
            db.add_all([ontology, release, source])
            await db.flush()

            app = FastAPI()
            app.include_router(router)
            app.add_exception_handler(AgentException, agent_error_handler)
            app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
            app.dependency_overrides[get_db] = lambda: db
            app.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                path = f"/{ontology_id}/mappings/{mapping_id}/apply"
                response = await client.post(path, json={"expected_release_id": str(old_release)})
                assert response.status_code == 409
                assert response.json()["error"]["error_code"] == "release_context_changed"
                assert response.json()["error"]["details"] == {
                    "expected_release_id": str(old_release),
                    "current_release_id": str(current_release),
                }
                # 旧调用与一致版本均继续执行原有的映射绑定校验。
                for kwargs in ({}, {"json": {"expected_release_id": str(current_release)}}):
                    next_response = await client.post(path, **kwargs)
                    assert next_response.status_code == 409
                    assert next_response.json()["error"]["error_code"] == "mapping_target_unbound"
            await db.refresh(ontology)
            await db.refresh(source)
            assert ontology.projection_status == "ready"
            assert source.status == "pending"

    asyncio.run(verify())


def test_ontology_runtime_queries_with_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    async def verify(db: AsyncSession) -> None:
        ontology_id, workspace_id, release_id, old_release, other_ontology = (
            uuid4() for _ in range(5)
        )
        type_id, action_id, other_action = (str(uuid4()) for _ in range(3))
        start = datetime(2026, 12, 18, tzinfo=UTC)
        tomorrow = start + timedelta(days=1)
        now = start + timedelta(days=3, hours=12)
        ontology = OntologyRecord(id=ontology_id)
        release = OntologyVersionRecord(id=release_id)
        service = governance.GovernanceService(db)
        monkeypatch.setattr(service, "context", AsyncMock(return_value=(ontology, release)))
        monkeypatch.setattr(governance, "utc_now", lambda: now)

        def log(
            status: str,
            number: int,
            executed_at: datetime,
            *,
            decided_at: datetime | None = None,
            release: UUID = release_id,
            ontology: UUID = ontology_id,
            action: str = action_id,
            dry_run: bool = False,
            is_deleted: bool = False,
        ) -> OntologyActionLogRecord:
            return OntologyActionLogRecord(
                id=UUID(int=number), ontology_id=ontology, release_id=release, action_id=action,
                action_name="审核", object_type_id=type_id, status=status,
                trigger_source="manual",
                executed_at=executed_at, decided_at=decided_at, dry_run=dry_run,
                is_deleted=is_deleted, created_at=now,
            )

        db.add_all([
            log("approved", 1, start - timedelta(days=2), decided_at=tomorrow),
            log("pending", 2, start - timedelta(days=2)),
            log("rejected", 3, start, decided_at=tomorrow + timedelta(hours=2)),
            log("pending", 4, tomorrow + timedelta(days=1)),
            log("approved", 5, start, decided_at=tomorrow, dry_run=True),
            log("approved", 6, start, decided_at=tomorrow, release=old_release),
            log("rejected", 7, start, decided_at=tomorrow, is_deleted=True),
            log("pending", 8, start, ontology=other_ontology),
            log("success", 9, tomorrow),
            log("success", 10, tomorrow),
            log("success", 11, tomorrow, action=other_action),
            log("success", 12, tomorrow, release=old_release),
            log("success", 13, tomorrow, is_deleted=True),
        ])
        for index, external_id, source, instance_release in (
            (1, "ERP-Ref", "manual", release_id),
            (2, "ERP-Ref-2", "pipeline", release_id),
            (3, "ERP-Ref", "manual", old_release),
        ):
            db.add(OntologyObjectInstanceRecord(
                ontology_id=ontology_id, release_id=instance_release, object_type_id=type_id,
                instance_key=f"instance-{index}", primary_key_value=str(index),
                external_id=external_id, source=source, properties={"state": "ready"},
            ))
        await db.flush()

        def object_query(external_id: str | None = None):
            return service.repo.object_page_query(
                ontology_id, release_id, type_id, keyword="Erp-rEF", external_id=external_id,
                source=None, filters={"state": ["ready"]}, computed_names=set(),
            )

        fuzzy = await db.scalars(object_query())
        assert {item.external_id for item in fuzzy} == {"ERP-Ref", "ERP-Ref-2"}
        exact = await db.scalars(object_query("ERP-Ref"))
        assert [item.instance_key for item in exact] == ["instance-1"]
        assert (await db.scalars(object_query("erp-ref"))).first() is None

        summary = await service.runtime_summary(
            workspace_id, ontology_id, start.date(), (now + timedelta(days=1)).date(),
        )
        days = summary["days"]
        assert [day["pending_approvals"] for day in days] == [3, 1, 2, 2, 0]
        assert days[0]["decisions"]["approval_rate"] is None
        assert days[1]["decisions"] == {
            "approved": 1, "rejected": 1, "total": 2, "approval_rate": 0.5,
        }
        assert days[1]["action_runs"] == {"success": 3, "failed": 0}

        for offset, expected in ((0, [10]), (1, [9]), (2, [])):
            rows, total = await service.repo.action_logs_page(
                ontology_id, release_id=release_id, action_id=action_id, status="success",
                offset=offset, limit=1,
            )
            assert total == 2
            assert [row.id.int for row in rows] == expected

    async def run() -> None:
        models = (
            OntologyActionLogRecord,
            OntologyObjectInstanceRecord,
            OntologySentinelFiringRecord,
        )
        async with temporary_runtime_tables(*models) as db:
            await verify(db)

    asyncio.run(run())


def test_projected_instances_are_visible_through_runtime_api() -> None:
    async def verify() -> None:
        models = (
            OntologyRecord,
            OntologyVersionRecord,
            OntologyObjectInstanceRecord,
            OntologyLinkInstanceRecord,
            OntologyMappingSourceRecord,
            OntologyDynamicSentinelRecord,
            OntologySentinelCdcRecord,
            OntologyFactRecord,
            DatasetRecord,
            DatasetVersionRecord,
        )
        async with temporary_runtime_tables(*models) as db:
            workspace_id, ontology_id, release_id, dataset_id = (uuid4() for _ in range(4))
            customer_id, order_id, link_id = (str(uuid4()) for _ in range(3))
            objects = [
                {
                    "id": customer_id, "name": "Customer", "primary_key": "code",
                    "properties": [{"name": "code"}, {"name": "name"}],
                },
                {
                    "id": order_id, "name": "Order", "primary_key": "order_no",
                    "properties": [{"name": "order_no"}, {"name": "name"}],
                },
            ]
            snapshot = {
                "object_types": objects,
                "link_types": [{
                    "id": link_id, "name": "placed", "source_object_type_id": customer_id,
                    "target_object_type_id": order_id,
                    "properties": [{"id": str(uuid4()), "name": "note"}],
                }],
                "mappings": [
                    {
                        "id": str(uuid4()), "target_object_type_id": customer_id,
                        "curated_dataset_id": str(dataset_id),
                        "field_mapping": {"code": "customer_code", "name": "customer_name"},
                    },
                    {
                        "id": str(uuid4()), "entity_class": "Order",
                        "curated_dataset_id": str(dataset_id),
                        "field_mapping": {"order_no": "order_no", "name": "order_name"},
                    },
                ],
                "link_mappings": [{
                    "id": str(uuid4()), "link_type_id": link_id, "edge_dataset_id": str(dataset_id),
                    "src_key": "customer_code", "tgt_key": "order_no",
                    "field_mapping": {"note": "note"},
                }],
            }
            ontology = OntologyRecord(
                id=ontology_id, workspace_id=workspace_id, domain_id=uuid4(),
                name="订单履约", current_release_id=release_id, projection_status="ready",
            )
            release = OntologyVersionRecord(
                id=release_id, ontology_id=ontology_id, version_number="v1",
                node_kind="release", lifecycle_status="released", snapshot=snapshot,
                snapshot_hash="0" * 64,
            )
            raw_data = ProjectionDataset(
                id=dataset_id, kind="raw", version_id=uuid4(), primary_key=("order_no",),
                rows=({
                    "customer_code": "C-10", "customer_name": "宁波客户",
                    "order_no": "O-20", "order_name": "本周订单", "note": None,
                },),
            )
            projected = project(ontology_id, snapshot, {dataset_id: raw_data})
            dataset = DatasetRecord(
                id=dataset_id, workspace_id=workspace_id, name="履约订单", kind="raw",
                source="manual", latest_version_id=raw_data.version_id,
            )
            dataset_version = DatasetVersionRecord(
                id=raw_data.version_id, dataset_id=dataset_id, version_no=1,
                rowcount=1, checksum="0" * 64,
            )
            db.add_all([ontology, release, dataset, dataset_version])
            await db.flush()
            service = OntologyRuntimeService(db)
            stats = await service.activate_release(
                ontology, release, None, None, projected.objects, projected.links,
                {dataset_id: dataset_version.id}, None,
            )
            assert (stats.objects, stats.links) == (2, 1)
            assert stats.facts > 0
            sources = await service.repo.mapping_sources(release_id)
            next(source for source in sources if source.role == "object").last_error = (
                "底层驱动异常详情"
            )
            mappings, _ = await service.backfill_mappings(
                release, snapshot["mappings"], snapshot["link_mappings"],
            )
            apply_errors = [
                item["field_mapping"]["__last_apply_error__"]
                for item in mappings
                if "__last_apply_error__" in item["field_mapping"]
            ]
            assert apply_errors == ["灌入失败，请查看服务端日志"]

            app = FastAPI()
            app.include_router(router, prefix="/api/ontologies")
            app.add_exception_handler(AgentException, agent_error_handler)
            app.dependency_overrides[get_current_workspace_id] = lambda: workspace_id
            app.dependency_overrides[get_db] = lambda: db
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                api = f"/api/ontologies/{ontology_id}/instances"
                catalog_response = await client.get(f"{api}/catalog")
                assert catalog_response.status_code == 200
                catalog = catalog_response.json()["data"]
                assert len(catalog["object_types"]) == 2
                for object_type in catalog["object_types"]:
                    assert object_type["instance_count"] == 1
                    assert object_type["associated_datasets"][0]["name"] == "履约订单"
                assert catalog["link_types"][0]["instance_count"] == 1
                objects_response = await client.get(f"{api}/objects", params={
                    "object_type_id": order_id, "external_id": f"{dataset_id}:O-20",
                })
                assert objects_response.status_code == 200
                listed = objects_response.json()["data"]
                assert listed["release"]["id"] == str(release_id)
                assert listed["total"] == 1
                assert listed["items"][0]["properties"]["name"] == "本周订单"
                assert listed["items"][0]["external_id"] == f"{dataset_id}:O-20"
                key = listed["items"][0]["id"]
                detail_response = await client.get(f"{api}/{key}")
                assert detail_response.status_code == 200
                detail = detail_response.json()["data"]
                assert detail["label"] == "本周订单"
                assert detail["links"][0]["other"]["label"] == "宁波客户"
                assert detail["links_truncated"] is False
                facts_response = await client.get(
                    f"{api}/{key}/facts", params={"property_name": "name"},
                )
                assert facts_response.status_code == 200
                fact, = facts_response.json()["data"]
                assert fact["value"] == "本周订单"
                assert fact["source_dataset_version"] == "履约订单 v1"
                links_response = await client.get(f"{api}/links", params={
                    "link_type_id": link_id, "keyword": "宁波客户", "filters": '{"note":[null]}',
                })
                assert links_response.status_code == 200
                assert links_response.json()["data"]["total"] == 1

    asyncio.run(verify())
