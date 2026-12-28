"""在专用 PostgreSQL 库验证删除单个开发分支的权限、并发保护和资源隔离。"""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from application.models import (
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationVersionOntologyBindingRecord,
    ApplicationVersionRecord,
    ApplicationWorkspaceRecord,
)
from application.service import ApplicationService
from core.config import settings
from core.errors import AgentException
from database.engine import build_engine
from session.service import SessionService


async def _verify_deletion(db: AsyncSession, sessions: AsyncMock) -> None:
    workspace, developer, ontology = uuid7(), uuid7(), uuid7()
    app = ApplicationRecord(
        workspace_id=workspace,
        developer_user_id=developer,
        name="测试应用",
        visibility="workspace",
    )
    service = ApplicationService(db)
    repo = service.repo
    await repo.add_application(app)
    source, template = uuid7(), uuid7()
    fields = {
        "application_id": app.id,
        "template_release_id": template,
        "source_artifact_id": source,
    }
    args = workspace, developer, app.id
    base = ApplicationVersionRecord(**fields)
    await repo.save_version(base, [ontology])
    with pytest.raises(AgentException, match="初始草稿"):
        await service.delete_version(*args, base.id, 0)

    now = datetime.now(UTC)
    base.version_type = "release"
    base.version_number = "1.0.0"
    base.build_id = uuid7()
    base.published_by_user_id = developer
    base.published_at = now
    app.current_version_id = base.id
    await db.flush()
    sibling = ApplicationVersionRecord(**fields, base_version_id=base.id)
    target = ApplicationVersionRecord(**fields, base_version_id=base.id, edit_sequence=2)
    builds: list[ApplicationBuildRecord] = []
    for draft in (sibling, target):
        await repo.save_version(draft, [ontology])
        await repo.add_workspace(draft.id, draft.edit_sequence)
        build = ApplicationBuildRecord(
            **fields,
            application_version_id=draft.id,
            edit_sequence=draft.edit_sequence,
            input_hash="a" * 64,
        )
        db.add(build)
        await db.flush()
        builds.append(build)
        db.add(ApplicationRuntimeRecord(application_version_id=draft.id, latest_build_id=build.id))
    running = builds[1]
    running.status = "running"
    running.phase = "initializing"
    running.started_at = now
    running.lease_token = uuid7()
    running.lease_expires_at = now + timedelta(minutes=1)
    await db.flush()

    with pytest.raises(AgentException, match="正式版本已冻结"):
        await service.delete_version(*args, base.id, 0)
    with pytest.raises(AgentException, match="草稿已被其他会话修改"):
        await service.delete_version(*args, target.id, 1)
    with pytest.raises(AgentException, match="只有应用开发者"):
        await service.delete_version(workspace, uuid7(), app.id, target.id, 2)
    with pytest.raises(AgentException, match="应用版本不存在"):
        await service.delete_version(*args, uuid7(), 2)
    sibling.base_version_id = target.id
    await db.flush()
    with pytest.raises(AgentException, match="仍有子分支"):
        await service.delete_version(*args, target.id, 2)
    sibling.base_version_id = base.id
    await db.flush()
    sessions.assert_not_awaited()

    await service.delete_version(*args, target.id, 2)
    sessions.assert_awaited_once_with(workspace, target.id)
    assert await repo.get_version(app.id, target.id) is None
    assert await repo.get_runtime(target.id) is None
    assert await repo.get_workspace(target.id) is None
    assert await repo.binding_ids(target.id) == []
    assert running.is_deleted and running.status == "failed"
    assert running.lease_token is None and running.error_code == "application_version_deleted"
    assert (await repo.next_workspace_cleanup()).application_version_id == target.id
    assert app.current_version_id == base.id
    assert await repo.binding_ids(base.id) == [ontology]
    assert await repo.binding_ids(sibling.id) == [ontology]
    assert await repo.get_workspace(sibling.id) is not None
    assert (await repo.get_runtime(sibling.id)).latest_build_id == builds[0].id
    assert builds[0].status == "queued" and not builds[0].is_deleted
    rows, total = await repo.list_visible(workspace, developer, None, offset=0, limit=10)
    assert total == 1 and rows[0][1].id == sibling.id
    with pytest.raises(AgentException, match="应用版本不存在"):
        await service.delete_version(*args, target.id, 2)
    await service.delete_version(*args, sibling.id, 0)
    rows, total = await repo.list_visible(workspace, developer, None, offset=0, limit=10)
    assert total == 1 and rows[0][1].id == base.id
    assert builds[0].status == "failed"

    # 整应用删除仍保留历史会话和正式版本。
    remaining = ApplicationVersionRecord(**fields, base_version_id=base.id)
    await repo.save_version(remaining, [ontology])
    sessions.reset_mock()
    await service.delete_application(*args)
    await db.flush()
    sessions.assert_not_awaited()
    assert app.is_deleted and remaining.is_deleted and not base.is_deleted
    assert await repo.binding_ids(remaining.id) == [ontology]


async def _run_postgres(sessions: AsyncMock) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_application_{uuid7().hex}"
    engine = build_engine(config).execution_options(schema_translate_map={"application": schema})
    records = (
        ApplicationRecord,
        ApplicationVersionRecord,
        ApplicationVersionOntologyBindingRecord,
        ApplicationWorkspaceRecord,
        ApplicationBuildRecord,
        ApplicationRuntimeRecord,
    )
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            # 仅创建本次操作涉及的表，保留表间外键和状态约束。
            created: set[sa.Table] = set()
            for record in records:
                table = record.__table__
                created.add(table)
                keys = [
                    key for key in table.foreign_key_constraints if key.referred_table in created
                ]
                create = sa.schema.CreateTable(table, include_foreign_key_constraints=keys)
                await conn.execute(create)
            async with AsyncSession(conn, autoflush=False, expire_on_commit=False) as db:
                await _verify_deletion(db, sessions)
            await conn.rollback()
    finally:
        await engine.dispose()


def test_delete_application_version_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = AsyncMock(return_value=1)
    monkeypatch.setattr(SessionService, "delete_application_development_sessions", sessions)
    asyncio.run(_run_postgres(sessions))
