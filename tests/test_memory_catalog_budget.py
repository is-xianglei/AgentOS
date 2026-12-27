"""在 PostgreSQL 验证自动提取的目录预算、来源记录和超限存量召回。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from memory import service
from memory.jobs.extraction import ExtractedMemory, MemoryExtractionResult, MemoryExtractionService
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from memory.scope import USER_SCOPE
from session.models import SessionInputRecord, SessionMessage, SessionRecord, SessionTurnRecord
from tests.memory_db import memory_db

MEMORY_TABLES = (
    MemorySpaceRecord,
    MemoryItemRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
)
EXTRACTION_TABLES = (
    *MEMORY_TABLES,
    MemoryJobRecord,
    SessionRecord,
    SessionInputRecord,
    SessionMessage,
    SessionTurnRecord,
)
WORKSPACE_ID, USER_ID = uuid4(), uuid4()


async def _prepare_extraction(db: AsyncSession) -> tuple[UUID, UUID]:
    session = SessionRecord(id=uuid4(), workspace_id=WORKSPACE_ID, user_id=USER_ID)
    turn_id = uuid4()
    start = SessionMessage(
        id=uuid4(), session_id=session.id, turn_id=turn_id, role="user", content="记住项目偏好",
    )
    reply = SessionMessage(
        id=uuid4(), session_id=session.id, turn_id=turn_id, role="assistant",
        content=[{"kind": "text", "text": "已处理"}],
    )
    now = datetime.now(UTC)
    turn = SessionTurnRecord(
        id=turn_id, session_id=session.id, workspace_id=WORKSPACE_ID, user_id=USER_ID,
        status="completed", started_message_id=start.id, completed_message_id=reply.id,
        completed_at=now,
    )
    space = MemorySpaceRecord(id=uuid4(), workspace_id=WORKSPACE_ID, user_id=USER_ID)
    job = MemoryJobRecord(
        job_type="extract", space_id=space.id, session_id=session.id, turn_id=turn_id,
        idempotency_key="extract:budget", status="running", worker_id="worker",
        lease_until=now + timedelta(hours=1),
    )
    submitted = SessionInputRecord(
        session_id=turn.session_id,
        user_id=turn.user_id,
        content=start.content,
        consumed_at=turn.completed_at,
        consumed_turn_id=turn.id,
        consumed_message_id=start.id,
    )
    db.add_all([session, start, submitted, reply, turn, space, job])
    await db.flush()
    return job.id, start.id


def _candidate(key: str, description: str, source: UUID) -> ExtractedMemory:
    return ExtractedMemory(
        memory_key=key,
        type="project",
        name=key,
        description=description,
        body="项目约定",
        source_message_ids=[source],
    )


def test_extraction_skips_oversized_candidates_and_keeps_fitting_ones() -> None:
    async def run() -> None:
        async with memory_db(*EXTRACTION_TABLES) as db:
            job_id, source = await _prepare_extraction(db)
            memories = service.MemoryService(db)
            extract = MemoryExtractionService(db)
            snapshot = await extract.load_source(job_id, "worker")
            # 模型调用期间其他写入占用了部分预算，应用时必须按持锁后的目录判断。
            for index in range(16):
                await memories.create_memory(
                    WORKSPACE_ID, USER_ID, memory_key=f"test-{index:02}", memory_type="project",
                    name="项目", description="字" * 500, body="已有内容",
                )
            candidates = [
                _candidate("large", "字" * 500, source),
                _candidate("small", "字" * 100, source),
                _candidate("extra", "字" * 100, source),
            ]
            result = MemoryExtractionResult(memories=candidates)
            applied = await extract.apply(snapshot, "worker", result)
            assert applied.rejected_candidates == (
                {"memory_key": "large", "reason": "catalog_full"},
                {"memory_key": "extra", "reason": "catalog_full"},
            )
            assert len(applied.created_ids) == 1 and applied.catalog_version == 17
            catalog = await memories.read_full_catalog(WORKSPACE_ID, USER_ID)
            assert len(catalog.snapshot.entries) == 17
            assert catalog.byte_count == len(catalog.content.encode()) <= 25 * 1024
            assert "[small]" in catalog.content
            assert await db.scalar(select(func.count()).select_from(MemoryRevisionRecord)) == 17
            assert await db.scalar(select(func.count()).select_from(MemorySourceRecord)) == 17

    asyncio.run(run())


@pytest.mark.parametrize("action", ["update", "supersede", "version"])
def test_oversized_replacement_preserves_active_item_and_history(
    monkeypatch: pytest.MonkeyPatch, action: str,
) -> None:
    async def run() -> None:
        async with memory_db(*EXTRACTION_TABLES) as db:
            job_id, source = await _prepare_extraction(db)
            memories = service.MemoryService(db)
            # 手动创建的项目条目没有会话归属，先用同范围提取建立真正的更新目标。
            extract = MemoryExtractionService(db)
            snapshot = await extract.load_source(job_id, "worker")
            initial = MemoryExtractionResult(memories=[_candidate("key", "摘要", source)])
            (item_id,) = (await extract.apply(snapshot, "worker", initial)).created_ids
            item = await db.get(MemoryItemRecord, item_id)
            if action == "version":
                # 只改变正文时，版本号 9 进到 10 也会多占一个字节。
                for version in range(1, 9):
                    await memories.update_memory(
                        WORKSPACE_ID, USER_ID, item_id,
                        expected_version=version, name=f"项目-{version}",
                    )
            snapshot = await extract.load_source(job_id, "worker")
            before = await memories.read_full_catalog(WORKSPACE_ID, USER_ID)
            monkeypatch.setattr(service, "MEMORY_CATALOG_MAX_BYTES", before.byte_count)
            candidate = _candidate("key", "摘要加长", source)
            if action == "version":
                candidate.name = item.name
                candidate.description = "摘要"
                candidate.body = "有补充"
                candidate.supplements_existing = True
            if action == "supersede":
                candidate.body = "新的规则"
                candidate.supersedes_existing = True
            result = MemoryExtractionResult(memories=[candidate])
            applied = await extract.apply(snapshot, "worker", result)
            assert applied.rejected_candidates == ({"memory_key": "key", "reason": "catalog_full"},)
            assert not applied.created_ids and not applied.updated_ids
            assert not applied.superseded_ids
            assert await memories.read_full_catalog(WORKSPACE_ID, USER_ID) == before
            assert item.status == "active" and item.body == "项目约定"
            assert await db.scalar(select(func.count()).select_from(MemoryItemRecord)) == 1
            expected_count = before.snapshot.entries[0].version
            for model in (MemoryRevisionRecord, MemorySourceRecord):
                assert await db.scalar(select(func.count()).select_from(model)) == expected_count

    asyncio.run(run())


def test_legacy_oversized_catalog_limits_recall_but_keeps_manual_writes_strict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        async with memory_db(*MEMORY_TABLES) as db:
            memories = service.MemoryService(db)
            for key in ("first", "other", "third"):
                await memories.create_memory(
                    WORKSPACE_ID, USER_ID, memory_key=key, memory_type="user",
                    name=key, description="摘要", body="原始正文",
                )
            full = await memories.read_full_catalog(WORKSPACE_ID, USER_ID)
            first = full.content.splitlines()[0]
            monkeypatch.setattr(service, "MEMORY_CATALOG_MAX_BYTES", len(first.encode()))
            limited = await memories.get_rendered_catalog(
                WORKSPACE_ID, USER_ID, local_scope=USER_SCOPE,
            )
            assert limited.content == first and limited.byte_count == len(first.encode())
            assert limited.snapshot.entries == full.snapshot.entries[:1]
            assert limited.snapshot.catalog_version == full.snapshot.catalog_version
            with pytest.raises(AgentException, match="Catalog"):
                async with db.begin_nested():
                    await memories.create_memory(
                        WORKSPACE_ID, USER_ID, memory_key="fourth", memory_type="project",
                        name="新增", description="摘要", body="新增正文",
                    )
            # 旧数据可能需要多次删除才能回到预算内。
            await memories.delete_memory(
                WORKSPACE_ID, USER_ID, full.snapshot.entries[-1].id, expected_version=1,
            )
            active = select(func.count()).select_from(MemoryItemRecord)
            assert await db.scalar(active) == 2

    asyncio.run(run())
