"""工程模板跨镜像复用、历史构建指纹及运行模板登记。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import create_async_engine

from application import actions, preview, runtime_service, service
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionRecord,
)
from application.service import ApplicationService, _build_inputs, _fingerprint
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from session.models import APPLICATION_RUNTIME_KIND, APPLICATION_TARGET_KIND


def test_unsupported_sdk_cannot_be_registered(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(actions, "SUPPORTED_RUNTIME_SDK_VERSIONS", frozenset())
    with pytest.raises(AgentException, match="不支持的 SDK"):
        actions.template_manifest.__wrapped__()


@pytest.mark.parametrize(
    ("package", "handshake"),
    [("1.0.0", "1.0.0"), ("1.0.1", "1.1.0"), ("1.1.0", "1.1.0"), ("1.2.0", "1.2.0")],
)
def test_runtime_handshake_uses_sdk_protocol_version(
    monkeypatch: pytest.MonkeyPatch, package: str, handshake: str,
) -> None:
    version = ApplicationVersionRecord(
        id=uuid4(), application_id=uuid4(), version_type="release", build_id=uuid4(), definition={},
    )
    context = SimpleNamespace(
        kind=APPLICATION_RUNTIME_KIND, target_kind=APPLICATION_TARGET_KIND, target_id=version.id,
    )
    application = SimpleNamespace(id=version.application_id, current_version_id=version.id)
    build = ApplicationBuildRecord(
        id=version.build_id, application_version_id=version.id, template_release_id=uuid4(),
        status="succeeded", output_artifact_id=uuid4(), edit_sequence=1,
    )
    template = SimpleNamespace(runtime_sdk_version=package)
    svc = runtime_service.ApplicationRuntimeService(Mock())
    svc.auth.require = AsyncMock()
    svc.auth.allowed = AsyncMock(return_value=False)
    svc.repo.get_version = AsyncMock(return_value=version)
    svc.repo.get_visible = AsyncMock(return_value=application)
    svc.repo.get_build = AsyncMock(return_value=build)
    svc.repo.get_template = AsyncMock(return_value=template)
    svc.repo.binding_ids = AsyncMock(return_value=[])
    monkeypatch.setattr(
        runtime_service.SessionService, "require_active_context", AsyncMock(return_value=context)
    )
    monkeypatch.setattr(
        runtime_service.OntologyService, "release_contracts", AsyncMock(return_value={})
    )
    access = asyncio.run(svc.resolve(uuid4(), uuid4(), uuid4()))
    assert access.sdk_version == handshake


def test_template_registration_is_independent_of_cube(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "cube_template_id", None)
    manifest = actions.template_manifest.__wrapped__()
    assert "sandbox_template_id" not in manifest and "image_digest" not in manifest
    template = ApplicationTemplateReleaseRecord(
        id=uuid4(),
        source_artifact_id=uuid4(),
        sandbox_template_id="retired",
        image_digest="cube:retired",
        **manifest,
    )
    monkeypatch.setattr(settings, "cube_template_id", "current")
    svc = ApplicationService(Mock())
    svc.repo.find_template = AsyncMock(return_value=template)
    svc.repo.register_template = AsyncMock()
    assert asyncio.run(svc.register_deployment_template()) == (
        template.id, template.source_artifact_id,
    )
    svc.repo.register_template.assert_not_awaited()
    template.toolchain = {**template.toolchain, "sdk_sha256": "a" * 64}
    with pytest.raises(AgentException, match="升级模板版本号"):
        asyncio.run(svc.register_deployment_template())


@pytest.mark.parametrize("legacy", [True, False])
def test_release_verifies_build_snapshot_after_image_change(
    legacy: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    template = ApplicationTemplateReleaseRecord(
        id=uuid4(), runtime_sdk_version="1.1.0", toolchain={"sdk_sha256": "a" * 64},
        protected_files=["platform.ts"], sandbox_template_id="retired", image_digest="cube:retired",
    )
    source = ApplicationArtifactRecord(id=uuid4(), content_hash="b" * 64)
    version = ApplicationVersionRecord(
        id=uuid4(), application_id=uuid4(), template_release_id=template.id,
        source_artifact_id=source.id, edit_sequence=2, definition={}, version_type="draft",
    )
    inputs = _build_inputs(version, template, source, [])
    assert "image_digest" not in inputs["toolchain"] and "template_ref" not in inputs["toolchain"]
    if legacy:
        inputs["toolchain"].update(template_ref="retired", image_digest="cube:retired")
    build = ApplicationBuildRecord(
        id=uuid4(), application_version_id=version.id, edit_sequence=2, status="succeeded",
        toolchain=inputs["toolchain"], input_hash=_fingerprint(inputs), definition_snapshot={},
        template_release_id=template.id, source_artifact_id=source.id, ontology_release_ids=[],
    )
    svc = ApplicationService(Mock())
    svc.repo.get_build = AsyncMock(return_value=build)
    svc.repo.binding_ids = AsyncMock(return_value=[])
    svc.repo.get_template = AsyncMock(return_value=template)
    svc.repo.get_artifact = AsyncMock(return_value=source)
    artifact = SimpleNamespace(entrypoint="index.html")
    monkeypatch.setattr(preview, "authorize_preview_access", AsyncMock(return_value=artifact))
    monkeypatch.setattr(preview, "read_preview_member", AsyncMock())
    monkeypatch.setattr(actions, "read_source", AsyncMock())
    monkeypatch.setattr(service, "validate_definition", AsyncMock())
    monkeypatch.setattr(settings, "cube_template_id", "different")
    workspace_id, user_id = uuid4(), uuid4()
    asyncio.run(svc._verify_release(workspace_id, user_id, version, build.id))
    version.version_type = "release"
    asyncio.run(svc._verify_release(workspace_id, user_id, version, build.id))
    build.toolchain["sdk_sha256"] = "c" * 64
    with pytest.raises(AgentException, match="构建与应用版本不匹配"):
        asyncio.run(svc._verify_release(workspace_id, user_id, version, build.id))


def test_application_runtime_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0022_application_runtime")
        assert revision is not None and revision.down_revision == "0021_application_workspaces"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        connection.execute(text("""
            CREATE TEMP TABLE application_template_releases (
                id uuid PRIMARY KEY, sandbox_template_id varchar(128) NOT NULL,
                image_digest varchar(128) NOT NULL
            )
        """))
        connection.execute(text("""
            CREATE TEMP TABLE application_builds (
                id uuid PRIMARY KEY, toolchain jsonb, template_release_id uuid,
                started_at timestamptz, source_artifact_id uuid,
                definition_snapshot jsonb, ontology_release_ids jsonb,
                input_hash text
            )
        """))
        connection.execute(text("""
            CREATE TEMP TABLE application_artifacts (id uuid PRIMARY KEY, content_hash text)
        """))
        ids = {"old": uuid4(), "new": uuid4(), "unused": uuid4(), "src": uuid4()}
        connection.execute(text("""
            INSERT INTO pg_temp.application_artifacts VALUES (:src, 'source')
        """), ids)
        connection.execute(text("""
            INSERT INTO pg_temp.application_template_releases VALUES (:old, 'old', 'cube:old')
        """), ids)
        connection.execute(text("""
            INSERT INTO pg_temp.application_builds
            VALUES (:old, '{"template_ref":"old","image_digest":"cube:old"}', :old, now(),
                    :src, '{}', '[]', 'unchanged')
        """), ids)
        migration.upgrade()
        connection.execute(text("""
            INSERT INTO pg_temp.application_template_releases (id) VALUES (:new), (:unused)
        """), ids)
        connection.execute(text("""
            INSERT INTO pg_temp.application_builds
            VALUES (:new, '{}', :new, now(), :src, '{"title":"测试"}', '[]', 'new', 'chosen')
        """), ids)
        refs = text("SELECT id, sandbox_template_id FROM pg_temp.application_template_releases")
        assert dict(connection.execute(refs).all()) == {
            ids["old"]: "old", ids["new"]: None, ids["unused"]: None,
        }
        monkeypatch.setattr(settings, "cube_template_id", None)
        with (
            pytest.raises(RuntimeError, match="AGENTOS_CUBE_TEMPLATE_ID"),
            connection.begin_nested(),
        ):
            migration.downgrade()
        monkeypatch.setattr(settings, "cube_template_id", "fallback")
        migration.downgrade()
        assert dict(connection.execute(refs).all()) == {
            ids["old"]: "old", ids["new"]: "chosen", ids["unused"]: "fallback",
        }
        hashes = text("SELECT id, input_hash FROM pg_temp.application_builds")
        inputs = {
            "source_hash": "source",
            "template_release_id": str(ids["new"]),
            "definition": {"title": "测试"},
            "ontology_release_ids": [],
            "toolchain": {"template_ref": "chosen", "image_digest": "cube:chosen"},
        }
        assert dict(connection.execute(hashes).all()) == {
            ids["old"]: "unchanged", ids["new"]: _fingerprint(inputs),
        }
        migration.upgrade()

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())
