"""用专用 PostgreSQL 临时表验证历史提取任务的隔离和降级。"""

import asyncio
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.engine import Connection

from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from memory.jobs.repository import MemoryJobRepository
from memory.jobs.service import MemoryJobService
from memory.models import MemoryJobRecord
from tests.memory_db import memory_db


def test_archive_old_extractions_without_replaying_or_counting_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scripts = ScriptDirectory.from_config(Config("alembic.ini"))
    revision = scripts.get_revision("0019_memory_extraction")
    assert revision is not None and revision.down_revision == "0018_team_mailbox"
    migration = revision.module
    monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")

    def migrate(connection: Connection, *, upgrade: bool) -> None:
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        if upgrade:
            migration.upgrade()
        else:
            migration.downgrade()

    async def run() -> None:
        async with memory_db(MemoryJobRecord) as db:
            now = datetime.now(UTC)
            space_id, session_id = uuid4(), uuid4()
            archived = []
            for status in ("succeeded", "dead", "pending", "retry", "running"):
                turn_id = uuid4()
                key = f"extract:{session_id}:{turn_id}:v1"
                payload = {"mode": "shadow", "result": {"candidate_count": 2}}
                job = MemoryJobRecord(
                    job_type="extract",
                    space_id=space_id,
                    session_id=session_id,
                    turn_id=turn_id,
                    idempotency_key=f"{key}:shadow",
                    status=status,
                    payload=payload,
                    finished_at=now if status in ("succeeded", "dead") else None,
                    worker_id="old" if status == "running" else None,
                    lease_until=now - timedelta(minutes=1) if status == "running" else None,
                )
                archived.append(job)

            # 同一轮次可能已另有待执行的写入任务，两个幂等键不能合并。
            active = MemoryJobRecord(
                job_type="extract",
                space_id=space_id,
                session_id=session_id,
                turn_id=archived[0].turn_id,
                idempotency_key=f"extract:{session_id}:{archived[0].turn_id}:v1",
                status="pending",
                payload={"mode": "active", "model_provider_id": str(uuid4())},
            )
            deleted = MemoryJobRecord(
                job_type="extract", space_id=space_id, idempotency_key="deleted",
                status="dead", is_deleted=True, deleted_at=now, payload={"mode": "shadow"},
            )
            dream = MemoryJobRecord(
                job_type="dream", space_id=space_id, idempotency_key="dream", status="pending",
            )
            db.add_all([*archived, active, deleted, dream])
            await db.flush()
            table = MemoryJobRecord.__table__
            stmt = select(table).order_by(table.c.id).execution_options(include_deleted=True)
            before = (await db.execute(stmt)).mappings().all()
            connection = await db.connection()
            await connection.run_sync(migrate, upgrade=True)
            after = (await db.execute(stmt)).mappings().all()
            assert len(before) == len(after)
            for original, row in zip(before, after, strict=True):
                if original.id in (active.id, deleted.id, dream.id):
                    assert row == original
                    continue
                assert row.idempotency_key == original.idempotency_key
                assert row.payload["result"] == original.payload["result"]
                assert row.is_deleted and row.deleted_at is not None
                assert row.status == ("succeeded" if original.status == "succeeded" else "dead")
                assert row.finished_at is not None and row.worker_id is row.lease_until is None

            jobs = MemoryJobService(db)
            repo = MemoryJobRepository(db)
            assert not await repo.has_succeeded_extract_for_session_since(space_id, session_id, now)
            assert await repo.due_job_ids("extract", timedelta(0), 10) == [active.id]
            for job in archived:
                assert not await jobs.claim(job.id, "extract", "worker", None)
                assert await jobs.retry_delay(job.id, "extract", None) is None

            await connection.run_sync(migrate, upgrade=False)
            restored = (await db.execute(stmt)).mappings().all()
            assert len(restored) == len(before)
            for original, row in zip(before, restored, strict=True):
                for column in original.keys():
                    if column != "updated_at":
                        assert row[column] == original[column]

    asyncio.run(run())
