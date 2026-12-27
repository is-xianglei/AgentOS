from collections.abc import Collection, Mapping
from typing import Any, Literal

import sqlalchemy as sa
from alembic.runtime.migration import MigrationContext, MigrationInfo

from database.system_tables import HISTORY_TABLE

BUSINESS_SCHEMAS = {
    "agent",
    "application",
    "dataset",
    "market",
    "memory",
    "ontology",
    "organization",
    "permission",
    "pipeline",
    "runtime",
}


def include_alembic_name(
    name: str | None,
    type_: str,
    parent_names: Mapping[
        Literal["schema_name", "table_name", "schema_qualified_table_name"], str | None
    ],
) -> bool:
    """仅比对业务 schema，跳过 public 迁移记录、lake 动态表和无 ORM 的运行游标表。"""
    if type_ == "schema":
        return name in BUSINESS_SCHEMAS
    if type_ == "table":
        schema = parent_names.get("schema_name")
        return schema in BUSINESS_SCHEMAS and (schema, name) != ("runtime", "run_event_offsets")
    return True


def record_version_apply(
    ctx: MigrationContext,
    step: MigrationInfo,
    heads: Collection[str],
    run_args: Mapping[str, Any],
) -> None:
    """在迁移事务内记录版本变化；历史表尚未创建时跳过。"""
    del run_args
    if ctx.as_sql:
        return

    connection = ctx.connection
    if connection is None or not sa.inspect(connection).has_table(
        HISTORY_TABLE.name, schema=HISTORY_TABLE.schema
    ):
        return

    revision: str | None
    if step.is_stamp:
        operation = "stamp"
        revision_ids = step.destination_revision_ids or step.source_revision_ids
        revision = ",".join(revision_ids)
    else:
        operation = "upgrade" if step.is_upgrade else "downgrade"
        revision = step.up_revision_id

    if not revision:
        raise RuntimeError("无法确定本次 Alembic 版本变化对应的 revision")

    connection.execute(
        sa.insert(HISTORY_TABLE).values(
            revision=revision,
            operation=operation,
            source_revisions=list(step.source_revision_ids),
            destination_revisions=list(step.destination_revision_ids),
            resulting_heads=sorted(heads),
            is_backfilled=False,
        )
    )
