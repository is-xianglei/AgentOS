"""验证记忆策略升级、按工作区授权及可逆迁移。"""

import asyncio
from argparse import Namespace
from io import StringIO
from pathlib import Path
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.runtime.environment import EnvironmentContext
from alembic.script import ScriptDirectory
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncConnection

from authorization.models import PermissionRecord, RolePermissionRecord, RoleRecord
from core.config import settings
from database.engine import build_engine
from user.models import UserRecord
from workspace.models import WorkspaceRecord


def _migration_sql(schema: str, source: Path | None = None, *, upgrade: bool = True) -> str:
    args = [f"memory_env={source}"] if source else []
    config = Config(cmd_opts=Namespace(x=args))
    config.set_main_option("script_location", str(Path(__file__).resolve().parents[1] / "alembic"))
    scripts = ScriptDirectory.from_config(config)
    revision = scripts.get_revision("0029_workspace_memory_settings")
    assert revision is not None
    output = StringIO()
    opts = {"as_sql": True, "literal_binds": True, "output_buffer": output}
    migration = MigrationContext.configure(dialect_name="postgresql", opts=opts)
    with EnvironmentContext(config, scripts), Operations.context(migration):
        if upgrade:
            revision.module.upgrade()
        else:
            revision.module.downgrade()
    sql = output.getvalue().replace("organization.", schema + ".")
    return sql.replace("permission.", schema + ".")


def test_invalid_legacy_config_is_not_silently_ignored(tmp_path: Path) -> None:
    source = tmp_path / "previous.env"
    with pytest.raises(ValueError, match="绝对路径"):
        _migration_sql("unused", source)
    source.write_text("AGENTOS_MEMORY_RETENTION_ENABLED=invalid-value\n", encoding="utf-8")
    with pytest.raises(ValueError, match="retention_enabled") as exc:
        _migration_sql("unused", source)
    assert "invalid-value" not in str(exc.value)
    source.write_text("AGENTOS_MEMORY_TERMINAL_JOB_RETENTION_DAYS=-1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="terminal_job_retention_days"):
        _migration_sql("unused", source)


async def _add_workspace(conn: AsyncConnection, name: str) -> None:
    workspace_id = uuid7()
    workspace = {
        "id": workspace_id,
        "name": name,
        "slug": name,
        "display_name": name,
        "settings": {"unrelated": {"name": name}},
    }
    await conn.execute(sa.insert(WorkspaceRecord), workspace)
    for code in ("admin", "custom"):
        role = {
            "workspace_id": workspace_id,
            "name": code,
            "code": code,
            "is_system": code == "admin",
            "description": code,
        }
        await conn.execute(sa.insert(RoleRecord), role)


async def _verify_migration(conn: AsyncConnection, schema: str, source: Path) -> None:
    for model in (WorkspaceRecord, UserRecord, PermissionRecord, RoleRecord, RolePermissionRecord):
        await conn.run_sync(model.__table__.create)
    await _add_workspace(conn, "default")
    await conn.exec_driver_sql(_migration_sql(schema))
    default_policy = {
        "recall_enabled": False,
        "extraction_enabled": True,
        "dream_enabled": False,
        "retention_enabled": True,
        "archived_item_retention_days": 90,
        "terminal_job_retention_days": 30,
    }
    values = sa.select(WorkspaceRecord.name, WorkspaceRecord.settings)
    current = dict((await conn.execute(values)).tuples().all())
    assert current["default"] == {"memory": default_policy, "unrelated": {"name": "default"}}

    downgrade = _migration_sql(schema, upgrade=False)
    await conn.exec_driver_sql(downgrade)
    assert await conn.scalar(sa.select(sa.func.count()).select_from(PermissionRecord)) == 0
    assert await conn.scalar(sa.select(sa.func.count()).select_from(RolePermissionRecord)) == 0
    await _add_workspace(conn, "imported")
    source.write_text(
        "agentos_memory_recall_rollout_percent=100\n"
        "AGENTOS_MEMORY_DREAM_ROLLOUT_PERCENT=100\n"
        "AGENTOS_MEMORY_EXTRACTION_ENABLED=Yes\n"
        "AGENTOS_MEMORY_DREAM_ENABLED=1\n"
        "AGENTOS_MEMORY_RETENTION_ENABLED=off\n"
        "AGENTOS_MEMORY_ARCHIVED_ITEM_RETENTION_DAYS=36500\n"
        "AGENTOS_MEMORY_TERMINAL_JOB_RETENTION_DAYS=0\n"
        "UNRELATED=ignored-value\n",
        encoding="utf-8",
    )
    sql = _migration_sql(schema, source)
    assert "ignored-value" not in sql
    await conn.exec_driver_sql(sql)
    current = dict((await conn.execute(values)).tuples().all())
    assert current["default"]["memory"] == default_policy
    assert current["imported"]["unrelated"] == {"name": "imported"}
    assert current["imported"]["memory"] == {
        "recall_enabled": True,
        "extraction_enabled": True,
        "dream_enabled": True,
        "retention_enabled": False,
        "archived_item_retention_days": 36_500,
        "terminal_job_retention_days": 0,
    }
    privilege = sa.select(PermissionRecord.delegable).where(
        PermissionRecord.code == "memory.manage",
    )
    assert await conn.scalar(privilege) is False
    grants = sa.select(RoleRecord.code).join(
        RolePermissionRecord, RolePermissionRecord.role_id == RoleRecord.id,
    )
    assert list(await conn.scalars(grants)) == ["admin", "admin"]

    await conn.exec_driver_sql(downgrade)
    await _add_workspace(conn, "partial")
    source.write_text(
        "AGENTOS_MEMORY_RECALL_ROLLOUT_PERCENT=50\n"
        "AGENTOS_MEMORY_EXTRACTION_ENABLED=false\n"
        "AGENTOS_MEMORY_DREAM_ROLLOUT_PERCENT=100\n",
        encoding="utf-8",
    )
    await conn.exec_driver_sql(_migration_sql(schema, source))
    current = dict((await conn.execute(values)).tuples().all())
    assert current["partial"]["memory"] == {**default_policy, "extraction_enabled": False}


async def _run_postgres(source: Path) -> None:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test = make_url(settings.test_database_url)
    main = make_url(settings.database_url or "")
    assert test.get_backend_name() == "postgresql"
    assert (test.host, test.port, test.database) != (main.host, main.port, main.database)
    config = settings.model_copy(update={"database_url": settings.test_database_url})
    schema = f"test_memory_migration_{uuid7().hex}"
    schemas = {"organization": schema, "permission": schema}
    engine = build_engine(config).execution_options(schema_translate_map=schemas)
    try:
        # 不提交测试事务，退出连接时连同独立 schema 一起回滚。
        async with engine.connect() as conn:
            await conn.execute(sa.schema.CreateSchema(schema))
            await _verify_migration(conn, schema, source)
    finally:
        await engine.dispose()


def test_workspace_memory_migration_postgres(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    asyncio.run(_run_postgres(tmp_path / "previous.env"))
    assert "仅部分用户开启" in caplog.text
