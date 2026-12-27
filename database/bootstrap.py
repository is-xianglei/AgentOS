"""启动时按已登记的模型初始化空库，已有库只检查，不自动升级。"""

import logging
from pathlib import Path

import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy.ext.asyncio import AsyncEngine

import database.registry  # noqa: F401  建表前必须完成所有实体的登记
from alembic import command
from authorization.catalog import PERMISSION_CATALOG
from authorization.models import PermissionRecord
from database.base import Base
from database.migration_history import BUSINESS_SCHEMAS
from database.system_tables import SYSTEM_METADATA
from model_usage.models import ModelUsageStartRecord

logger = logging.getLogger(__name__)

_SCRIPT_LOCATION = Path(__file__).resolve().parents[1] / "alembic"
_BOOTSTRAP_LOCK = 0x424F4F54  # BOOT，与业务咨询锁使用不同的命名空间。

# 检查所有用户 schema，防止把缺失版本记录的旧库、部分建表的库或其他应用的库当成空库。
_HAS_USER_OBJECTS = sa.text("""
    SELECT EXISTS (
        SELECT 1 FROM pg_catalog.pg_class AS c
        JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
        WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
          AND c.relkind IN ('r', 'p', 'v', 'm', 'f', 'S')
          AND NOT (n.nspname = 'public' AND c.relname = 'alembic_version' AND c.relkind = 'r')
    )
""")


def _check_unversioned_database(connection: sa.Connection) -> None:
    """首份迁移出现前，重启时一次核对所有固定表，拒绝部分建表的库。"""
    tables = [*Base.metadata.tables, *SYSTEM_METADATA.tables]
    missing_tables = sa.text("""
        SELECT expected.name
        FROM unnest(CAST(:tables AS text[])) AS expected(name)
        LEFT JOIN pg_catalog.pg_class AS c ON c.oid = to_regclass(expected.name)
        WHERE c.oid IS NULL OR c.relkind NOT IN ('r', 'p')
    """)
    missing = connection.scalars(missing_tables, {"tables": tables}).all()
    if missing:
        raise RuntimeError(
            f"数据库非空且缺少 {len(missing)} 张固定表（如 {missing[0]}），请核对目标库"
        )


def _initialize(connection: sa.Connection) -> str | None:
    # 先取事务锁再读取版本。并发启动的其他进程在本事务提交后才能判断是否需要建表。
    connection.execute(sa.select(sa.func.pg_advisory_xact_lock(_BOOTSTRAP_LOCK, 1)))
    config = Config(attributes={"connection": connection})
    config.set_main_option("script_location", str(_SCRIPT_LOCATION))
    head = ScriptDirectory.from_config(config).get_current_head()
    context = MigrationContext.configure(connection, opts={"version_table_schema": "public"})
    revisions = context.get_current_heads()
    if revisions == (head,):
        return None
    if revisions:
        if head is None:
            raise RuntimeError(
                f"数据库仍有旧迁移版本 {', '.join(revisions)}，当前迁移历史已清空，请核对目标库"
            )
        raise RuntimeError(
            f"数据库版本 {', '.join(revisions)} 与代码版本 {head} 不一致。"
            "请核对迁移要求，确认可升级后手动执行 uv run alembic upgrade head"
        )
    if connection.scalar(_HAS_USER_OBJECTS):
        if head is not None:
            raise RuntimeError(
                "数据库非空且没有 Alembic 版本记录，请核对目标库和迁移起点，"
                "确认可升级后手动执行 uv run alembic upgrade head"
            )
        _check_unversioned_database(connection)
        return None

    for schema in sorted(BUSINESS_SCHEMAS | {"lake", "public"}):
        connection.execute(sa.schema.CreateSchema(schema, if_not_exists=True))
    connection.execute(sa.text("CREATE EXTENSION IF NOT EXISTS pg_trgm WITH SCHEMA public"))
    Base.metadata.create_all(connection, checkfirst=False)
    SYSTEM_METADATA.create_all(connection, checkfirst=False)

    permissions = [
        {"code": code.value, "category": category, "name": name, "delegable": delegable}
        for code, category, name, delegable in PERMISSION_CATALOG
    ]
    connection.execute(sa.insert(PermissionRecord), permissions)
    connection.execute(sa.insert(ModelUsageStartRecord).values(id=1))
    # 无迁移时保持 Alembic 的 base 状态，首份增量迁移可直接从这里升级。
    if head is not None:
        command.stamp(config, head)
    return head or "base"


async def initialize_database(engine: AsyncEngine) -> None:
    """表结构、权限种子和版本标记在同一事务提交，任一步失败都可重新启动。"""
    async with engine.begin() as connection:
        created_revision = await connection.run_sync(_initialize)
    if created_revision:
        logger.info("已按 ORM 模型初始化空库", extra={"revision": created_revision})
