"""整理进度按上次整理后提取成功的不同会话计数。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from memory.jobs.repository import MemoryJobRepository
from memory.jobs.service import MemoryJobService
from memory.models import MemoryJobRecord, MemorySpaceRecord
from memory.rollout_service import MemoryRolloutService
from tests.memory_db import memory_db


def test_multiple_extractions_count_session_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 只验证提取成功后的会话计数，不触发后续的整理任务。
    monkeypatch.setattr(MemoryRolloutService, "dream_enabled", lambda _: False)

    async def run() -> None:
        async with memory_db(MemoryJobRecord, MemorySpaceRecord) as db:
            now = datetime.now(UTC)
            session_id = uuid4()
            space = MemorySpaceRecord(id=uuid4(), workspace_id=uuid4(), user_id=uuid4())
            db.add(space)
            await db.flush()
            service = MemoryJobService(db)
            for turn_number in range(2):
                job = MemoryJobRecord(
                    job_type="extract",
                    space_id=space.id,
                    session_id=session_id,
                    turn_id=uuid4(),
                    idempotency_key=f"extract:{turn_number}",
                    status="running",
                )
                db.add(job)
                await db.flush()
                await service.record_extract_success_and_maybe_enqueue_dream(
                    job,
                    completed_at=now,
                    env_model=lambda _: "test",
                )
                job.status = "succeeded"
                job.finished_at = now
                await db.flush()
                await db.refresh(space)
                assert space.sessions_since_dream == 1

    asyncio.run(run())


def test_only_count_successes_in_same_space_session_and_period() -> None:
    async def run() -> None:
        async with memory_db(MemoryJobRecord) as db:
            space_id, session_id = uuid4(), uuid4()
            now = datetime.now(UTC)
            job = MemoryJobRecord(
                job_type="extract",
                space_id=space_id,
                session_id=session_id,
                idempotency_key="extract:prior",
                status="succeeded",
                finished_at=now,
            )
            db.add(job)
            await db.flush()
            counted = MemoryJobRepository(db).has_succeeded_extract_for_session_since
            assert await counted(space_id, session_id, now)
            assert not await counted(uuid4(), session_id, now)
            assert not await counted(space_id, uuid4(), now)
            assert not await counted(space_id, session_id, now + timedelta(seconds=1))
            job.status = "dead"
            await db.flush()
            assert not await counted(space_id, session_id, now)
            job.status = "succeeded"
            job.is_deleted = True
            await db.flush()
            assert not await counted(space_id, session_id, now)

    asyncio.run(run())
