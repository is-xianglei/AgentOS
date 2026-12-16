"""验证应用迁移、源码校验和草稿接口。"""

import importlib.util
import io
import stat
import zipfile
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from httpx import ASGITransport, AsyncClient
from sqlalchemy import Connection, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from application import actions
from application.api import router
from application.models import ApplicationBuildRecord
from core.error_handlers import agent_error_handler, validation_error_handler
from core.errors import AgentException
from ontology.models import OntologyDomainRecord, OntologyRecord, OntologyVersionRecord
from session.models import SessionContextRecord, SessionRecord
from user.models import UserRecord
from workspace.models import WorkspaceMemberRecord, WorkspaceRecord

pytestmark = pytest.mark.anyio


def source_zip(filename: str = "index.html") -> bytes:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("package.json", "{}")
        archive.writestr(filename, "<p>本体应用</p>")
    return data.getvalue()


@pytest.mark.parametrize("filename", ["../outside", "/outside", "node_modules/content.js"])
async def test_source_rejects_unsafe_zip(filename: str) -> None:
    with pytest.raises(AgentException) as error:
        await actions.validate_source(1, source_zip(filename))
    assert error.value.status_code == 422


async def test_source_rejects_symbolic_links() -> None:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("package.json", "{}")
        link = zipfile.ZipInfo("src/linked")
        link.create_system = 3
        link.external_attr = stat.S_IFLNK << 16
        archive.writestr(link, "../../outside")
    with pytest.raises(AgentException) as error:
        await actions.validate_source(1, data.getvalue())
    assert error.value.status_code == 422


@pytest.fixture
async def application_postgres(postgres: AsyncSession) -> AsyncIterator[AsyncSession]:
    """在测试事务的独立 schema 执行本次迁移并验证反向迁移。"""
    versions = Path(__file__).resolve().parents[1] / "alembic/versions"
    migrations = []
    for name in (
        "0061_application_core",
        "0062_application_initial_release",
        "0063_application_runtime_worker",
        "0064_application_build_logs_redis",
    ):
        spec = importlib.util.spec_from_file_location(name, versions / f"{name}.py")
        assert spec is not None and spec.loader is not None
        migration = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(migration)
        migrations.append(migration)
    schema = f"test_application_{uuid4().hex}"
    await postgres.execute(text(f'CREATE SCHEMA "{schema}"'))
    # 历史迁移用未限定的表名引用用户、工作区和本体版本，应用表仍建在独立 schema。
    await postgres.execute(text(f'SET LOCAL search_path TO "{schema}", organization, ontology'))
    connection = await postgres.connection()

    def run_migration(conn: Connection, upgrade: bool) -> None:
        with Operations.context(MigrationContext.configure(conn)):
            if upgrade:
                for migration in migrations:
                    migration.upgrade()
            else:
                for migration in reversed(migrations):
                    migration.downgrade()

    await connection.run_sync(run_migration, True)
    # 当前 ORM 显式指定了 application，须将读写指向本次迁移创建的表。
    await connection.execution_options(schema_translate_map={"application": schema})
    # 模板构建记录只存在于测试数据中，回滚后才能验证旧结构的降级。
    savepoint = await postgres.begin_nested()
    try:
        yield postgres
    finally:
        await savepoint.rollback()
    await connection.run_sync(run_migration, False)
    result = await postgres.scalar(text(f"SELECT to_regclass('{schema}.applications')"))
    assert result is None


async def test_create_and_restore_draft(
    application_postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = application_postgres
    suffix = uuid4().hex
    workspace = WorkspaceRecord(name=suffix, slug=suffix, display_name="应用测试工作区")
    developer = UserRecord(username=suffix, email=f"{suffix}@example.test", password="fixture")
    db.add_all([workspace, developer])
    await db.flush()
    db.add(
        WorkspaceMemberRecord(
            workspace_id=workspace.id,
            user_id=developer.id,
            joined_at=datetime.now(UTC),
        )
    )
    await db.flush()
    domain = OntologyDomainRecord(workspace_id=workspace.id, name="测试")
    db.add(domain)
    await db.flush()
    ontology = OntologyRecord(workspace_id=workspace.id, domain_id=domain.id, name="订单")
    db.add(ontology)
    await db.flush()
    release = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v0",
        node_kind="release",
        lifecycle_status="released",
        snapshot_hash="0" * 64,
    )
    draft_node = OntologyVersionRecord(
        ontology_id=ontology.id,
        version_number="v0.1",
        node_kind="draft",
        lifecycle_status="editing",
        snapshot_hash="0" * 64,
    )
    db.add_all([release, draft_node])
    await db.flush()
    stored: dict[str, bytes] = {}

    async def put_object(key: str, data: bytes, content_type: str) -> None:
        assert content_type == "application/zip"
        stored[key] = data

    async def get_object(key: str) -> bytes:
        return stored[key]

    monkeypatch.setattr(actions.object_storage, "put_object", put_object)
    monkeypatch.setattr(actions.object_storage, "get_object", get_object)
    api = FastAPI()
    api.add_exception_handler(AgentException, agent_error_handler)
    api.add_exception_handler(RequestValidationError, validation_error_handler)
    api.include_router(router, prefix="/api/applications")
    api.dependency_overrides[get_db] = lambda: db
    active = SimpleNamespace(user_id=developer.id, workspace_id=workspace.id)
    api.dependency_overrides[get_current_active_user] = lambda: SimpleNamespace(id=active.user_id)
    api.dependency_overrides[get_current_workspace_id] = lambda: active.workspace_id

    async with AsyncClient(transport=ASGITransport(app=api), base_url="http://test") as client:
        root = "/api/applications"
        files = {"file": ("source.zip", source_zip(), "application/zip")}
        rejected = await client.post(
            root, json={"name": "草稿节点", "ontology_release_id": draft_node.id}
        )
        assert rejected.status_code == 404

        create_input = {
            "name": " 订单应用 ",
            "description": "用于查看订单",
            "ontology_release_id": release.id,
        }
        schema = api.openapi()["paths"][root]["post"]["requestBody"]
        assert set(schema["content"]) == {"application/json"}
        assert (await client.post(root, data=create_input, files=files)).status_code == 422
        assert (
            await client.post(root, json={**create_input, "visibility": "workspace"})
        ).status_code == 422
        created = await client.post(root, json=create_input)
        assert created.status_code == 201, created.text
        application = created.json()["data"]
        assert application["name"] == "订单应用"
        assert application["description"] == "用于查看订单"
        assert application["visibility"] == "private"
        assert application["draft_revision_id"] is None
        assert application["ontology_id"] == ontology.id
        assert isinstance(application["id"], str)
        assert stored == {}
        application_path = f"{root}/{application['id']}"
        page = await client.get(root, params={"ontology_id": ontology.id})
        assert page.json()["data"]["items"] == [application]
        assert (await client.get(application_path)).json()["data"] == application
        assert (await client.get(f"{application_path}/draft")).status_code == 404

        runtime = await client.get(f"{application_path}/runtime")
        assert runtime.status_code == 200, runtime.text
        assert runtime.json()["data"]["source_ready"] is False
        build = runtime.json()["data"]["latest_build"]
        assert build["status"] == "queued"
        build_response = await client.get(f"{application_path}/builds/{build['id']}")
        assert build_response.status_code == 200, build_response.text
        assert build_response.json()["data"] == build

        development_session = await client.post(
            f"{application_path}/development-sessions",
        )
        assert development_session.status_code == 201, development_session.text
        session_data = development_session.json()["data"]
        assert session_data["title"] == "订单应用"
        assert session_data["agent_id"] is None
        assert session_data["workflow_id"] is None
        assert session_data["team_definition_id"] is None
        assert session_data["metadata"]["app_id"] == application["id"]
        assert session_data["metadata"]["application_id"] == int(application["id"])
        context = await db.scalar(
            select(SessionContextRecord).where(
                SessionContextRecord.session_id == session_data["id"],
                SessionContextRecord.kind == "application_development",
            )
        )
        assert context is not None
        assert context.status == "active"
        session = await db.get(SessionRecord, session_data["id"])
        assert session is not None
        assert session.extra["app_id"] == application["id"]

        uploaded = await client.post(f"{application_path}/sources", files=files)
        assert uploaded.status_code == 201, uploaded.text
        artifact_id = uploaded.json()["data"]["id"]
        assert len(stored) == 1
        template_build = await db.scalar(
            select(ApplicationBuildRecord).where(
                ApplicationBuildRecord.application_id == int(application["id"]),
                ApplicationBuildRecord.revision_id.is_(None),
            )
        )
        assert template_build is not None
        template_build.source_artifact_id = int(artifact_id)
        await db.flush()
        runtime = await client.get(f"{application_path}/runtime")
        assert runtime.status_code == 200, runtime.text
        assert runtime.json()["data"]["source_ready"] is True
        first_save = {"base_revision_id": None, "source_artifact_id": artifact_id, "definition": {}}
        response = await client.put(f"{application_path}/draft", json=first_save)
        assert response.status_code == 200, response.text
        revision = response.json()["data"]
        assert revision["revision_number"] == 1
        assert revision["parent_revision_id"] is None
        assert revision["ontology_release_id"] == release.id
        assert (await client.get(f"{application_path}/draft")).json()["data"] == revision
        assert (await client.put(f"{application_path}/draft", json=first_save)).status_code == 409
        duplicate = await client.post(f"{application_path}/sources", files=files)
        assert duplicate.json()["data"]["id"] == revision["source_artifact_id"]

        payload = {
            "base_revision_id": revision["id"],
            "source_artifact_id": revision["source_artifact_id"],
            "definition": {"bindings": {"title": {"kind": "static", "data": "订单"}}},
        }
        saved = await client.put(f"{application_path}/draft", json=payload)
        assert saved.status_code == 200, saved.text
        current = saved.json()["data"]
        assert current["revision_number"] == 2
        assert current["parent_revision_id"] == revision["id"]
        stale = await client.put(f"{application_path}/draft", json=payload)
        assert stale.status_code == 409
        assert stale.json()["error"]["details"]["current_revision_id"] == current["id"]

        restored = await client.post(
            f"{application_path}/draft/revisions/{revision['id']}/restore",
            json={"base_revision_id": current["id"]},
        )
        assert restored.status_code == 201, restored.text
        assert restored.json()["data"]["definition"]["bindings"] == {}
        history = (await client.get(f"{application_path}/draft/revisions")).json()["data"]
        assert [item["revision_number"] for item in history["items"]] == [3, 2, 1]

        active.user_id = developer.id + 1
        assert (await client.get(application_path)).status_code == 404
        active.user_id = developer.id
        active.workspace_id = workspace.id + 1
        assert (await client.get(application_path)).status_code == 404
