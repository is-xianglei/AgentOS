import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.schema import CreateSchema

from api import deps
from core.config import settings
from core.errors import AgentException
from database.base import Base
from ontology import api as ontology_api
from ontology import service as catalog
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from ontology.schemas import (
    OntologyCreateRequest,
    OntologyDomainCreateRequest,
    OntologyDomainUpdateRequest,
    OntologyPage,
    OntologyUpdateRequest,
)
from user.models import UserRecord
from workspace.models import WorkspaceRecord


def test_catalog_http_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    app = FastAPI()
    app.include_router(ontology_api.router, prefix="/api/ontologies")
    app.include_router(ontology_api.domain_router, prefix="/api/ontology-domains")
    workspace_id, actor_id, domain_id = uuid4(), uuid4(), uuid4()
    app.dependency_overrides[deps.get_db] = object
    app.dependency_overrides[deps.get_current_workspace_id] = lambda: workspace_id
    app.dependency_overrides[deps.get_current_active_user] = lambda: SimpleNamespace(id=actor_id)
    monkeypatch.setattr(ontology_api.ontology_actions, "_cache_enabled", lambda: False)
    list_catalog = AsyncMock(return_value=OntologyPage(items=[], total=0, page=2, page_size=5))
    monkeypatch.setattr(ontology_api.ontology_scripts, "list_ontologies", list_catalog)

    with TestClient(app) as client:
        query = {
            "description": "订单",
            "keyword": "采购",
            "domain_id": str(domain_id),
            "page": 2,
            "page_size": 5,
        }
        page = client.get("/api/ontologies", params=query)
        bad_query = client.get("/api/ontologies", params={"domain_id": "invalid"})
        missing_domain = client.post("/api/ontologies", json={"name": "订单"})
        bad_code = client.post("/api/ontology-domains", json={"name": "采购", "code": " "})
        contract = client.get("/openapi.json").json()

    assert page.json()["data"] == {"items": [], "total": 0, "page": 2, "page_size": 5}
    assert bad_query.status_code == missing_domain.status_code == bad_code.status_code == 422
    assert list_catalog.await_args.args[1:] == (
        workspace_id, None, "订单", "采购", None, domain_id, 2, 5
    )
    schemas = contract["components"]["schemas"]
    assert {"domain_id", "function_count"} <= schemas["OntologyListItem"]["properties"].keys()
    assert "code" in schemas["OntologyDomainItem"]["properties"]


def test_catalog_filters_and_domain_codes_on_postgresql() -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")

    async def verify() -> None:
        engine = create_async_engine(settings.test_database_url)
        suffix = uuid4().hex
        temporary_organization = f"organization_test_{suffix}"
        temporary_ontology = f"ontology_test_{suffix}"
        try:
            async with engine.connect() as connection, connection.begin() as transaction:
                await connection.execute(CreateSchema(temporary_organization))
                await connection.execute(CreateSchema(temporary_ontology))
                schema_map = {
                    "organization": temporary_organization,
                    "ontology": temporary_ontology,
                }
                await connection.execution_options(schema_translate_map=schema_map)
                tables = [
                    UserRecord.__table__,
                    WorkspaceRecord.__table__,
                    OntologyDomainRecord.__table__,
                    OntologyRecord.__table__,
                    OntologyVersionRecord.__table__,
                ]
                await connection.run_sync(
                    lambda sync_connection: Base.metadata.create_all(sync_connection, tables=tables)
                )
                async with AsyncSession(
                    bind=connection, autoflush=False, expire_on_commit=False
                ) as db:
                    await _verify_catalog(db)
                await transaction.rollback()
        finally:
            await engine.dispose()

    asyncio.run(verify())


async def _verify_catalog(db: AsyncSession) -> None:
    user = UserRecord(email="catalog@test.invalid", username="catalog", password="fixture")
    workspace = WorkspaceRecord(name="主工作区", slug="main", display_name="主工作区")
    other_workspace = WorkspaceRecord(name="另一工作区", slug="other", display_name="另一工作区")
    db.add_all([user, workspace, other_workspace])
    await db.flush()
    actor_id, workspace_id = user.id, workspace.id
    policy = OntologyDomainCreateRequest(name="采购", code="  SCM  ")
    domain = await catalog.create_domain(db, workspace_id, actor_id, policy)
    foreign = await catalog.create_domain(db, other_workspace.id, actor_id, policy)
    legacy = await catalog.create_domain(
        db, workspace_id, actor_id, OntologyDomainCreateRequest(name="旧领域")
    )
    assert domain.code == foreign.code == "SCM"
    assert legacy.code is None
    assert [item.id for item in await catalog.list_domains(db, workspace_id, "scm")] == [domain.id]

    with pytest.raises(AgentException, match="同编码") as conflict:
        duplicate = OntologyDomainCreateRequest(name="重复编码", code="scm")
        await catalog.create_domain(db, workspace_id, actor_id, duplicate)
    assert conflict.value.status_code == 409
    assert conflict.value.error_code == "domain_code_conflict"
    assert conflict.value.details == {"field": "code"}
    with pytest.raises(AgentException) as update_conflict:
        duplicate_code = OntologyDomainUpdateRequest(code="Scm")
        await catalog.update_domain(db, workspace_id, legacy.id, duplicate_code)
    assert update_conflict.value.error_code == "domain_code_conflict"
    policy = OntologyDomainUpdateRequest(code="  LEGACY  ")
    updated = await catalog.update_domain(db, workspace_id, legacy.id, policy)
    assert updated.code == "LEGACY"
    policy = OntologyDomainUpdateRequest(code=None)
    updated = await catalog.update_domain(db, workspace_id, legacy.id, policy)
    assert updated.code is None

    first = OntologyCreateRequest(name="Order% key", domain_id=domain.id, description="客户")
    second = OntologyCreateRequest(name="客户业务", domain="采购", description="ORDER 处理")
    third = OntologyCreateRequest(name="其他业务", domain_id=legacy.id, description="Order 处理")
    archived = OntologyCreateRequest(name="已删除", domain_id=domain.id, description="Order 处理")
    a = await catalog.create_ontology(db, workspace_id, actor_id, first)
    b = await catalog.create_ontology(db, workspace_id, actor_id, second)
    c = await catalog.create_ontology(db, workspace_id, actor_id, third)
    deleted = await catalog.create_ontology(db, workspace_id, actor_id, archived)
    await db.execute(update(OntologyRecord).where(OntologyRecord.id == deleted.id).values(is_deleted=True))
    await db.execute(
        update(OntologyVersionRecord)
        .where(OntologyVersionRecord.id == a.current_release_id)
        .values(stats={"functions": 3})
    )
    assert a.domain_id == b.domain_id == domain.id and a.domain == "采购"
    assert (await catalog.read_ontology(db, workspace_id, a.id)).function_count == 3

    page = await catalog.list_ontologies(db, workspace_id, None, None, "order", None, domain.id, 1, 1)
    assert page.total == 2
    assert [item.id for item in page.items] == [b.id]
    page = await catalog.list_ontologies(db, workspace_id, None, "order", None, "采购", None, 1, 5)
    assert [item.id for item in page.items] == [b.id]
    page = await catalog.list_ontologies(db, workspace_id, "客户", "order", "%", None, None, 1, 5)
    assert page.items == [] and page.total == 0
    page = await catalog.list_ontologies(db, workspace_id, None, None, "%", None, None, 1, 5)
    assert [item.id for item in page.items] == [a.id]
    page = await catalog.list_ontologies(db, workspace_id, None, "order", None, None, foreign.id, 1, 5)
    assert page.items == [] and page.total == 0

    reassign = OntologyUpdateRequest(domain_id=domain.id)
    changed = await catalog.update_ontology(db, workspace_id, c.id, actor_id, reassign)
    assert changed.domain_id == domain.id and changed.domain == "采购"
    forbidden = OntologyUpdateRequest(domain_id=foreign.id)
    with pytest.raises(AgentException) as foreign_domain:
        await catalog.update_ontology(db, workspace_id, c.id, actor_id, forbidden)
    assert foreign_domain.value.error_code == "domain_not_found"
    mismatch = OntologyCreateRequest(name="错配", domain="旧领域", domain_id=domain.id)
    with pytest.raises(AgentException) as wrong_domain:
        await catalog.create_ontology(db, workspace_id, actor_id, mismatch)
    assert wrong_domain.value.status_code == 422

    await catalog.update_domain(db, workspace_id, legacy.id, OntologyDomainUpdateRequest(code="reuse"))
    await catalog.delete_domain(db, workspace_id, legacy.id)
    replacement = OntologyDomainCreateRequest(name="新领域", code="REUSE")
    reused = await catalog.create_domain(db, workspace_id, actor_id, replacement)
    assert reused.code == "REUSE"
    with pytest.raises(AgentException) as deleted_domain:
        invalid = OntologyCreateRequest(name="绑定已删除领域", domain_id=legacy.id)
        await catalog.create_ontology(db, workspace_id, actor_id, invalid)
    assert deleted_domain.value.error_code == "domain_not_found"
