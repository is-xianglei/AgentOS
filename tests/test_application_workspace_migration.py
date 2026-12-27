"""通过专用 PostgreSQL 测试库的临时表验证开发工作区升降级和回收索引。"""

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

from application.models import ApplicationWorkspaceRecord
from core.config import settings
from database.engine import connect_args


def test_application_workspace_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0021_application_workspaces")
        assert revision is not None and revision.down_revision == "0020_memory_scope"
        migration = revision.module
        monkeypatch.setattr(migration, "_SCHEMA", "pg_temp")
        monkeypatch.setattr(migration, "op", Operations(MigrationContext.configure(connection)))
        connection.execute(text("CREATE TEMP TABLE application_versions (id uuid PRIMARY KEY)"))
        draft = {"draft": uuid4()}
        connection.execute(text("INSERT INTO pg_temp.application_versions VALUES (:draft)"), draft)
        migration.upgrade()

        table = ApplicationWorkspaceRecord.__table__
        columns = text(
            "SELECT attname, col_description(attrelid, attnum) FROM pg_attribute "
            "WHERE attrelid = 'pg_temp.application_workspaces'::regclass "
            "AND attnum > 0 AND NOT attisdropped"
        )
        assert dict(connection.execute(columns).all()) == {c.name: c.comment for c in table.c}
        query = text(
            "SELECT c.relname, i.indisunique, pg_get_indexdef(i.indexrelid, 1, true), "
            "pg_get_expr(i.indpred, i.indrelid) "
            "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "WHERE i.indrelid = 'pg_temp.application_workspaces'::regclass AND NOT i.indisprimary"
        )
        indexes = {}
        for name, unique, key, where in connection.execute(query):
            indexes[name] = (unique, key, where)
        assert set(indexes) == {index.name for index in table.indexes}
        assert indexes["uq_application_workspaces_active"][:2] == (True, "application_version_id")
        unique, key, where = indexes["ix_application_workspaces_cleanup"]
        assert not unique and key == "operation_deadline"
        assert where.replace("(", "").replace(")", "") == "is_deleted AND cleaned_at IS NULL"
        assert indexes["ix_application_workspaces_is_deleted"] == (False, "is_deleted", None)

        insert = text(
            "INSERT INTO pg_temp.application_workspaces "
            "(id, application_version_id, edit_sequence) "
            "VALUES (:id, :draft, 0) RETURNING initialized, is_deleted, cleaned_at"
        )
        first = {"id": uuid4(), **draft}
        second = {"id": uuid4(), **draft}
        assert connection.execute(insert, first).one() == (False, False, None)
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(insert, second)
        with pytest.raises(IntegrityError), connection.begin_nested():
            connection.execute(text("DELETE FROM pg_temp.application_versions"))
        for update in ("edit_sequence = -1", "operation_id = id", "operation_deadline = now()"):
            with pytest.raises(IntegrityError), connection.begin_nested():
                connection.execute(text(f"UPDATE pg_temp.application_workspaces SET {update}"))

        # 旧卷等待异步清理期间，同一草稿可以认领新的有效工作区。
        retire = text(
            "UPDATE pg_temp.application_workspaces SET is_deleted = true, deleted_at = now(), "
            "operation_id = id, operation_deadline = now() WHERE id = :id"
        )
        connection.execute(retire, first)
        connection.execute(insert, second)
        migration.downgrade()
        lookup = text("SELECT to_regclass('pg_temp.application_workspaces')")
        assert connection.scalar(lookup) is None
        original = text("SELECT id FROM pg_temp.application_versions")
        assert connection.scalar(original) == draft["draft"]

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())
