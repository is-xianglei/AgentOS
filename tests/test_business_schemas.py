"""验证固定表所属 schema、跨域外键和 Alembic 自动比对边界。"""

import database.registry  # noqa: F401
from database.base import Base
from database.migration_history import BUSINESS_SCHEMAS, include_alembic_name
from database.system_tables import SYSTEM_METADATA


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
    for table in SYSTEM_METADATA.tables.values():
        assert not include_alembic_name(table.name, "table", {"schema_name": table.schema})
    assert include_alembic_name("unknown_table", "table", {"schema_name": "runtime"})


def test_fixed_table_contracts() -> None:
    assert "runtime.run_event_offsets" in SYSTEM_METADATA.tables
    assert "public.alembic_version_history" in SYSTEM_METADATA.tables
    sessions = Base.metadata.tables["runtime.sessions"]
    users = Base.metadata.tables["organization.users"]
    assert sessions.c.user_id.references(users.c.id)
    # 业务代码按名称处理唯一约束冲突。
    user_indexes = {index.name for index in users.indexes}
    assert {"ix_users_email", "ix_users_username", "ix_users_is_deleted"} <= user_indexes


def test_jetstream_tasks_do_not_create_database_queues() -> None:
    old_queues = {
        "dataset.dataset_version_events",
        "ontology.ontology_cdc_outbox",
        "runtime.sandbox_releases",
    }
    assert old_queues.isdisjoint(Base.metadata.tables)
    assert old_queues.isdisjoint(SYSTEM_METADATA.tables)
