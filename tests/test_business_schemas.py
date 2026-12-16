"""验证业务表所属 schema、自动比对边界和 PostgreSQL 原地迁移。"""

from pathlib import Path
from runpy import run_path
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from database.base import Base
from database.migration_history import BUSINESS_SCHEMAS, include_alembic_name

MIGRATION = Path(__file__).resolve().parents[1] / "alembic/versions/0066_business_schemas.py"


def test_autogenerate_scope() -> None:
    """模型和跨域外键都应能在受管范围内解析。"""
    assert {table.schema for table in Base.metadata.tables.values()} == BUSINESS_SCHEMAS
    for table in Base.metadata.sorted_tables:
        assert include_alembic_name(table.schema, "schema", {})
        assert include_alembic_name(table.name, "table", {"schema_name": table.schema})
        for foreign_key in table.foreign_keys:
            assert foreign_key.column.table.schema in BUSINESS_SCHEMAS

    for schema in (None, "public", "lake", "other"):
        assert not include_alembic_name(schema, "schema", {})
    assert not include_alembic_name("run_event_offsets", "table", {"schema_name": "runtime"})
    assert include_alembic_name("unknown_table", "table", {"schema_name": "runtime"})
    # 索引名被唯一约束冲突处理和迁移引用，不能随 schema 变化。
    user_indexes = {index.name for index in Base.metadata.tables["organization.users"].indexes}
    assert {"ix_users_email", "ix_users_username", "ix_users_is_deleted"} <= user_indexes


@pytest.mark.anyio
async def test_business_schema_round_trip(postgres: AsyncSession) -> None:
    """在专用测试库的回滚事务内验证降级和再升级，不改写 Alembic 版本记录。"""
    migration = run_path(str(MIGRATION))
    tables: dict[str, str] = {}
    for schema, names in migration["_TABLES_BY_SCHEMA"].items():
        for name in names:
            assert name not in tables
            tables[name] = schema
    assert len(tables) == 107
    assert tables["run_event_offsets"] == "runtime"

    run_id = uuid4()
    insert = text(
        "INSERT INTO runtime.run_event_offsets (run_type, run_id, last_offset) "
        "VALUES ('turn', :id, 42)"
    )
    await postgres.execute(insert, {"id": run_id})
    connection = await postgres.connection()

    def round_trip(conn: Connection) -> None:
        # 比对 OID，避免删表重建丢失数据、外键和索引。
        lookup = text(
            "SELECT c.relname, n.nspname, c.oid FROM pg_class c "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.relkind = 'r' AND c.relname = ANY(:names) AND n.nspname = ANY(:schemas)"
        )
        params = {"names": list(tables), "schemas": ["public", *BUSINESS_SCHEMAS]}
        before = conn.execute(lookup, params).all()
        assert len(before) == len(tables)
        assert {name: schema for name, schema, _ in before} == tables
        for name, schema in tables.items():
            if name != "run_event_offsets":
                assert f"{schema}.{name}" in Base.metadata.tables

        with Operations.context(MigrationContext.configure(conn)):
            migration["downgrade"]()
            downgraded = conn.execute(lookup, params).all()
            assert set(downgraded) == {(name, "public", oid) for name, _, oid in before}
            offset = text("SELECT last_offset FROM public.run_event_offsets WHERE run_id = :id")
            assert conn.scalar(offset, {"id": run_id}) == 42
            migration["upgrade"]()

        assert set(conn.execute(lookup, params)) == set(before)
        offset = text("SELECT last_offset FROM runtime.run_event_offsets WHERE run_id = :id")
        assert conn.scalar(offset, {"id": run_id}) == 42
        fk = text(
            "SELECT count(*) FROM pg_constraint "
            "WHERE conrelid = 'runtime.sessions'::regclass AND contype = 'f' "
            "AND confrelid = 'organization.users'::regclass"
        )
        assert conn.scalar(fk) == 1

    await connection.run_sync(round_trip)
