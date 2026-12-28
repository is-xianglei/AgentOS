"""在专用 PostgreSQL 库验证记忆清理按工作区隔离、空间覆盖和实际级联删除。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

import pytest
import sqlalchemy as sa
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from database.engine import build_engine
from memory.jobs.retention import MemoryRetentionService
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from memory.repository import MemoryPhysicalDeleteCounts
from workspace.models import WorkspaceRecord
from workspace.schemas import DEFAULT_MEMORY_SETTINGS


async def _add_space(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    now: datetime,
    overrides: dict[str, int] | None = None,
) -> UUID:
    space_id = uuid7()
    space = {
        "id": space_id,
        "workspace_id": workspace_id,
        "user_id": user_id,
        "settings": overrides or {},
    }
    await db.execute(sa.insert(MemorySpaceRecord), space)
    old = now - timedelta(days=100)
    content = {"memory_type": "user", "name": "偏好", "description": "摘要", "body": "正文"}
    for key, status, updated in (
        ("active", "active", old),
        ("old", "archived", old),
        ("new", "archived", now),
    ):
        item_id = uuid7()
        item = {
            **content,
            "id": item_id,
            "space_id": space_id,
            "memory_key": key,
            "status": status,
            "updated_at": updated,
        }
        await db.execute(sa.insert(MemoryItemRecord), item)
        if key == "old":
            revision_id = uuid7()
            revision = {
                **content, "id": revision_id, "memory_id": item_id,
                "revision": 1, "actor_type": "user",
            }
            await db.execute(sa.insert(MemoryRevisionRecord), revision)
            source = {"memory_id": item_id, "revision_id": revision_id, "source_kind": "manual"}
            await db.execute(sa.insert(MemorySourceRecord), source)

    for state, finished in (("dead", old), ("succeeded", now), ("running", None)):
        job = {
            "space_id": space_id,
            "job_type": "extract",
            "idempotency_key": str(uuid7()),
            "status": state,
            "finished_at": finished,
        }
        await db.execute(sa.insert(MemoryJobRecord), job)
    return space_id


async def _verify_retention(db: AsyncSession) -> None:
    now = datetime.now(UTC)
    same_user = uuid7()
    first, second, disabled, invalid = uuid7(), uuid7(), uuid7(), uuid7()
    for workspace_id, name, enabled, item_days, job_days in (
        (first, "first", True, 0, 7),
        (second, "second", True, 20, 0),
        (disabled, "disabled", False, 0, 0),
        (invalid, "invalid", True, 0, 0),
    ):
        policy = DEFAULT_MEMORY_SETTINGS.model_dump()
        policy["retention_enabled"] = enabled
        policy["archived_item_retention_days"] = item_days
        policy["terminal_job_retention_days"] = job_days
        if workspace_id == invalid:
            del policy["retention_enabled"]
        workspace = {
            "id": workspace_id, "name": name, "display_name": name, "slug": name,
            "settings": {"memory": policy},
        }
        await db.execute(sa.insert(WorkspaceRecord), workspace)

    # 同一用户跨工作区时遵循各自策略。同一工作区另一个用户已有的空间期限仍优先。
    immediate = await _add_space(db, first, same_user, now)
    deferred = await _add_space(db, second, same_user, now)
    overrides = {"archived_item_retention_days": 1, "terminal_job_retention_days": 0}
    custom = await _add_space(db, first, uuid7(), now, overrides)
    preserved = await _add_space(db, disabled, same_user, now, overrides)
    broken = await _add_space(db, invalid, same_user, now)

    service = MemoryRetentionService(db)
    result = await service.cleanup_batch(now=now)
    assert result.spaces_scanned == 5
    assert result.counts == MemoryPhysicalDeleteCounts(items=4, revisions=3, sources=3, jobs=5)
    for space_id, items, jobs in (
        (immediate, {"active"}, {"running", "succeeded"}),
        (deferred, {"active", "new"}, {"running"}),
        (custom, {"active", "new"}, {"running"}),
        (preserved, {"active", "old", "new"}, {"running", "succeeded", "dead"}),
        (broken, {"active", "old", "new"}, {"running", "succeeded", "dead"}),
    ):
        item_keys = sa.select(MemoryItemRecord.memory_key).where(
            MemoryItemRecord.space_id == space_id,
        )
        job_states = sa.select(MemoryJobRecord.status).where(MemoryJobRecord.space_id == space_id)
        assert set(await db.scalars(item_keys.execution_options(include_deleted=True))) == items
        assert set(await db.scalars(job_states.execution_options(include_deleted=True))) == jobs
    for model in (MemoryRevisionRecord, MemorySourceRecord):
        assert await db.scalar(sa.select(sa.func.count()).select_from(model)) == 2
    assert (await service.cleanup_batch(now=now)).counts == MemoryPhysicalDeleteCounts()


async def _run_postgres() -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_memory_retention_{uuid7().hex}"
    schemas = {"organization": schema, "memory": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    models = (
        WorkspaceRecord, MemorySpaceRecord, MemoryItemRecord,
        MemoryRevisionRecord, MemorySourceRecord, MemoryJobRecord,
    )
    try:
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            for model in models:
                # 保留清理依赖的全部级联外键，不在测试中创建用户与会话等无关表。
                table = model.__table__
                keys = [
                    fk for fk in table.foreign_key_constraints
                    if fk.referred_table.schema == "memory"
                ]
                create = sa.schema.CreateTable(table, include_foreign_key_constraints=keys)
                await conn.execute(create)
            async with AsyncSession(bind=conn) as db:
                await _verify_retention(db)
    finally:
        await engine.dispose()


def test_memory_retention_postgres() -> None:
    asyncio.run(_run_postgres())
