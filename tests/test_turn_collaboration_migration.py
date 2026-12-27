"""对照 0016 真实列定义，在 PostgreSQL 临时表验证协作回执的升降级。"""

import asyncio
from uuid import uuid4

import pytest
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import bindparam, text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import create_async_engine

from core.config import settings
from database.engine import connect_args
from harness.domain.collaboration import Assignment, Collaboration
from session.models import SessionInputRecord, SessionTurnRecord


def test_collaboration_migration_preserves_execution_snapshots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")

    def verify(connection: Connection) -> None:
        scripts = ScriptDirectory.from_config(Config("alembic.ini"))
        revision = scripts.get_revision("0017_turn_collaboration")
        assert revision is not None and revision.down_revision == "0016_execution_targets"
        previous = scripts.get_revision(revision.down_revision)
        assert previous is not None
        migration = revision.module
        operations = Operations(MigrationContext.configure(connection))
        for module in (previous.module, migration):
            monkeypatch.setattr(module, "_SCHEMA", "pg_temp")
            monkeypatch.setattr(module, "op", operations)

        schema = text(
            "CREATE TEMP TABLE sessions "
            "(id int, agent_id uuid, team_definition_id uuid, workflow_id uuid)"
        )
        connection.execute(schema)
        team_id = uuid4()
        insert = text("INSERT INTO pg_temp.sessions VALUES (1, null, :team, null)")
        connection.execute(insert, {"team": team_id})
        models = (SessionInputRecord, SessionTurnRecord)
        for model in models:
            table = model.__tablename__
            create = text(
                f"CREATE TEMP TABLE {table} AS SELECT id AS session_id FROM pg_temp.sessions"
            )
            connection.execute(create)
        previous.module.upgrade()

        columns = text(
            "SELECT attname, col_description(attrelid, attnum) "
            "FROM pg_attribute WHERE attrelid = to_regclass(:name) "
            "AND attnum > 0 AND NOT attisdropped"
        )
        old_columns = {}
        for model in models:
            name = model.__tablename__
            params = {"name": f"pg_temp.{name}"}
            old_columns[name] = dict(connection.execute(columns, params).all())
        migration.upgrade()

        target = {"type": "team", "id": str(team_id)}
        for model in models:
            name = model.__tablename__
            params = {"name": f"pg_temp.{name}"}
            current = dict(connection.execute(columns, params).all())
            assert current["execution_target"] == model.__table__.c.execution_target.comment
            assert current["execution_target"] != old_columns[name]["execution_target"]
            query = text(f"SELECT execution_target FROM pg_temp.{name}")
            assert connection.scalar(query) == target

        column = SessionTurnRecord.__table__.c.collaboration
        params = {"name": "pg_temp.session_turns"}
        assert dict(connection.execute(columns, params).all())["collaboration"] == column.comment
        null_row = text("SELECT collaboration IS NULL FROM pg_temp.session_turns")
        assert connection.scalar(null_row)
        member = Assignment(
            agent_id=uuid4(), name="审查", role="审查修改", status="succeeded",
        )
        plan = Collaboration(
            team_name="开发团队",
            phase="completed",
            note="交付完成",
            members=(member,),
            build_id=uuid4(),
        )
        update = text("UPDATE pg_temp.session_turns SET collaboration = :data").bindparams(
            bindparam("data", type_=column.type)
        )
        data = plan.model_dump(mode="json")
        connection.execute(update, {"data": data})
        check = text(
            "SELECT collaboration, pg_typeof(collaboration)::text, jsonb_typeof(collaboration), "
            "jsonb_typeof(collaboration -> 'members') FROM pg_temp.session_turns"
        )
        assert connection.execute(check).one() == (data, "jsonb", "object", "array")
        migration.downgrade()
        for name, expected in old_columns.items():
            params = {"name": f"pg_temp.{name}"}
            assert dict(connection.execute(columns, params).all()) == expected
            query = text(f"SELECT execution_target FROM pg_temp.{name}")
            assert connection.scalar(query) == target

    async def run() -> None:
        engine = create_async_engine(url, connect_args=connect_args(settings))
        try:
            async with engine.connect() as connection:
                await connection.run_sync(verify)
        finally:
            await engine.dispose()

    asyncio.run(run())
