"""用 PostgreSQL 临时表验证任务单次读取上限和增量续读位置的升降级。"""

import asyncio
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from core.config import settings
from database.engine import connect_args
from dataset.models import PipelineTaskRecord


def test_task_run_row_limit_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0014_task_run_row_limit")
        assert revision is not None and revision.down_revision == "0013_pipeline_run_trigger"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        tasks = text(
            "CREATE TEMP TABLE pipeline_tasks ("
            "id uuid PRIMARY KEY, last_cursor_value text NOT NULL DEFAULT '')"
        )
        connection.execute(tasks)
        existing = {"id": uuid4(), "watermark": "2026-12-24T10:00:00"}
        insert = text(
            "INSERT INTO pg_temp.pipeline_tasks (id, last_cursor_value) VALUES (:id, :watermark)"
        )
        connection.execute(insert, existing)

        migration.upgrade()
        fresh = {"id": uuid4(), "watermark": ""}
        connection.execute(insert, fresh)
        # 升级前的存量任务和升级后未设置限制的新任务都应保留原有行为。
        defaults = text(
            "SELECT id, last_cursor_value FROM pg_temp.pipeline_tasks "
            "WHERE max_rows_per_run IS NULL AND cursor_key IS NULL"
        )
        expected = {existing["id"]: existing["watermark"], fresh["id"]: ""}
        assert dict(connection.execute(defaults).all()) == expected

        update = text(
            "UPDATE pg_temp.pipeline_tasks SET max_rows_per_run = :limit, cursor_key = :key "
            "WHERE id = :id"
        ).bindparams(bindparam("key", type_=PipelineTaskRecord.__table__.c.cursor_key.type))
        key = ["华东", "0001"]
        values = {"id": existing["id"], "limit": 1, "key": key}
        connection.execute(update, values)
        for invalid in (0, -1):
            with pytest.raises(IntegrityError) as error, connection.begin_nested():
                connection.execute(update, {**values, "limit": invalid})
            assert error.value.orig.diag.constraint_name == "ck_pipeline_tasks_max_rows_per_run"
        position = text(
            "SELECT max_rows_per_run, cursor_key, jsonb_typeof(cursor_key) "
            "FROM pg_temp.pipeline_tasks WHERE id = :id"
        )
        assert connection.execute(position, existing).one() == (1, key, "array")
        connection.execute(update, {"id": existing["id"], "limit": None, "key": None})
        assert dict(connection.execute(defaults).all()) == expected

        connection.execute(update, values)
        migration.downgrade()
        remaining = connection.execute(text("SELECT * FROM pg_temp.pipeline_tasks"))
        assert list(remaining.keys()) == ["id", "last_cursor_value"]
        assert dict(remaining.all()) == expected

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())
