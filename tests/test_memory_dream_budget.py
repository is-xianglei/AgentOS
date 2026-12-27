"""Dream 整理与回滚都按整批操作后的目录校验 UTF-8 字节预算。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from memory import service
from memory.jobs.dream import (
    DreamArchiveOperation,
    DreamMemoryTarget,
    DreamMergeOperation,
    DreamOperation,
    DreamUpdateOperation,
    MemoryDreamFailure,
    MemoryDreamResult,
    MemoryDreamService,
    PreparedDream,
)
from memory.jobs.service import finish_dream
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from tests.memory_db import memory_db

DREAM_TABLES = (
    MemoryJobRecord, MemorySpaceRecord, MemoryItemRecord, MemoryRevisionRecord, MemorySourceRecord,
)


async def _prepare_dream(db: AsyncSession) -> PreparedDream:
    workspace_id, user_id, application_id = uuid4(), uuid4(), uuid4()
    memories = service.MemoryService(db)
    for key in ("first", "second"):
        detail = await memories.create_memory(
            workspace_id, user_id, memory_key=key, memory_type="project",
            name=key, description="摘要", body="原始正文",
        )
        # 手动创建的项目默认未归属，预算用例需要两条属于同一应用的记忆。
        detail.item.scope_kind = "application"
        detail.item.scope_id = application_id
        await db.flush()
    space = await db.scalar(select(MemorySpaceRecord))
    assert space is not None
    job = MemoryJobRecord(
        job_type="dream", space_id=space.id, idempotency_key="dream:budget",
        status="running", worker_id="worker", lease_until=datetime.now(UTC) + timedelta(hours=1),
    )
    db.add(job)
    await db.flush()
    prepared = await MemoryDreamService(db).freeze(job.id, "worker", model="test")
    await db.commit()
    return prepared


@pytest.mark.parametrize("action", ["update", "merge"])
def test_dream_rejects_oversized_catalog(monkeypatch: pytest.MonkeyPatch, action: str) -> None:
    monkeypatch.setattr(service, "MEMORY_CATALOG_MAX_BYTES", 150)

    async def run() -> None:
        async with memory_db(*DREAM_TABLES) as db:
            prepared = await _prepare_dream(db)
            first, second = prepared.entries
            target = DreamMemoryTarget(
                memory_key=first.memory_key, type="project", name="整理结果",
                description="字" * 40, body="更新正文",
            )
            operation: DreamOperation
            if action == "merge":
                operation = DreamMergeOperation(
                    action="merge", source_ids=[first.item_id, second.item_id], target=target,
                )
            else:
                operation = DreamUpdateOperation(
                    action="update", item_id=first.item_id, expected_version=first.version,
                    target=target,
                )
            result = MemoryDreamResult(operations=[operation])
            with pytest.raises(MemoryDreamFailure) as failure:
                async with db.begin():
                    await finish_dream(db, prepared.job_id, "worker", prepared, result)
            assert failure.value.code == "catalog_full" and not failure.value.retryable
            space = await db.get(MemorySpaceRecord, prepared.space_id)
            assert space is not None and space.catalog_version == prepared.base_catalog_version
            assert space.last_dream_at is None
            items = list(await db.scalars(select(MemoryItemRecord)))
            assert len(items) == 2 and all(i.status == "active" and i.version == 1 for i in items)
            job = await db.get(MemoryJobRecord, prepared.job_id)
            assert job is not None and job.status == "running" and "dream_audit" not in job.payload
            assert await db.scalar(select(func.count()).select_from(MemoryRevisionRecord)) == 2
            assert await db.scalar(select(func.count()).select_from(MemorySourceRecord)) == 2

    asyncio.run(run())


def test_dream_checks_final_catalog_and_refuses_oversized_restore(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(service, "MEMORY_CATALOG_MAX_BYTES", 150)

    async def run() -> None:
        async with memory_db(*DREAM_TABLES) as db:
            prepared = await _prepare_dream(db)
            first, second = prepared.entries
            # 更新后的两行合计超限，归档第二条后只剩第一行，整批可提交。
            target = DreamMemoryTarget(
                memory_key=first.memory_key, type="project", name="整理结果",
                description="字" * 15, body="更新正文",
            )
            operations: list[DreamOperation] = [
                DreamUpdateOperation(
                    action="update", item_id=first.item_id, expected_version=first.version,
                    target=target,
                ),
                DreamArchiveOperation(action="archive", item_id=second.item_id),
            ]
            result = MemoryDreamResult(operations=operations)
            async with db.begin():
                applied = await finish_dream(db, prepared.job_id, "worker", prepared, result)
            assert applied.catalog_version == prepared.base_catalog_version + 1
            # 收紧预算后可以容纳当前目录，但不能恢复原来的两行。
            monkeypatch.setattr(service, "MEMORY_CATALOG_MAX_BYTES", 110)
            with pytest.raises(MemoryDreamFailure) as failure:
                async with db.begin():
                    await MemoryDreamService(db).rollback_dream(
                        prepared.workspace_id, prepared.user_id, prepared.job_id,
                        expected_after_catalog_version=applied.catalog_version,
                    )
            assert failure.value.code == "catalog_full" and not failure.value.retryable
            space = await db.get(MemorySpaceRecord, prepared.space_id)
            assert space is not None and space.catalog_version == applied.catalog_version
            job = await db.get(MemoryJobRecord, prepared.job_id)
            assert job is not None and "dream_rollback" not in job.payload
            updated = await db.get(MemoryItemRecord, first.item_id)
            assert updated is not None and updated.description == target.description
            item = await db.get(MemoryItemRecord, second.item_id)
            assert item is not None and item.status == "archived"
            assert await db.scalar(select(func.count()).select_from(MemoryRevisionRecord)) == 4
            assert await db.scalar(select(func.count()).select_from(MemorySourceRecord)) == 4

    asyncio.run(run())
