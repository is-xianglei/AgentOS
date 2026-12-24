"""使用 PostgreSQL 临时表验证调度版本和任务触发去重迁移。"""

import asyncio
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from core.config import settings
from database.engine import connect_args


def test_pipeline_trigger_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        # 只在当前连接的临时表上运行迁移，不修改业务 schema 或测试库的 Alembic 版本。
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0013_pipeline_run_trigger")
        assert revision is not None
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        connection.execute(text("CREATE TEMP TABLE pipeline_tasks (id uuid PRIMARY KEY)"))
        runs_table = text(
            "CREATE TEMP TABLE pipeline_runs (task_id uuid, stats jsonb NOT NULL DEFAULT '{}')"
        )
        connection.execute(runs_table)
        task = {"id": uuid4()}
        connection.execute(text("INSERT INTO pg_temp.pipeline_tasks VALUES (:id)"), task)
        old_run = text("INSERT INTO pg_temp.pipeline_runs (task_id) VALUES (:id)")
        connection.execute(old_run, [task, task])

        migration.upgrade()
        assert connection.scalar(text("SELECT schedule_version FROM pg_temp.pipeline_tasks")) == 1
        history = text("SELECT count(*) FROM pg_temp.pipeline_runs WHERE trigger_id IS NULL")
        assert connection.scalar(history) == 2
        new_run = text(
            "INSERT INTO pg_temp.pipeline_runs (task_id, trigger_id) VALUES (:id, 'scheduled:1')"
        )
        connection.execute(new_run, task)
        connection.execute(new_run, {"id": uuid4()})
        with pytest.raises(IntegrityError) as duplicate, connection.begin_nested():
            connection.execute(new_run, task)
        assert duplicate.value.orig.diag.constraint_name == "uq_pipeline_runs_task_trigger"

        migration.downgrade()
        tasks = connection.execute(text("SELECT * FROM pg_temp.pipeline_tasks"))
        runs = connection.execute(text("SELECT * FROM pg_temp.pipeline_runs"))
        task_columns = tasks.keys()
        run_columns = runs.keys()
        assert "schedule_version" not in task_columns
        assert "trigger_id" not in run_columns
        assert len(runs.all()) == 4

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())
