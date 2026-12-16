"""在专用 PostgreSQL 库的回滚事务内核对启动建表及重入行为。"""

from pathlib import Path
from shutil import copyfile
from unittest.mock import AsyncMock, Mock

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

import main
from authorization.catalog import PERMISSION_CATALOG
from database import bootstrap
from database.base import Base
from database.migration_history import BUSINESS_SCHEMAS, include_alembic_name


def _park_existing_schema(connection: Connection) -> None:
    """临时让出正式表名。外层测试事务回滚时还原全部原有对象。"""
    for schema in sorted(BUSINESS_SCHEMAS | {"lake"}):
        if connection.scalar(text("SELECT to_regnamespace(:schema)"), {"schema": schema}):
            connection.exec_driver_sql(f'ALTER SCHEMA "{schema}" RENAME TO "saved_{schema}"')
    connection.exec_driver_sql("CREATE SCHEMA saved_public")
    connection.exec_driver_sql("CREATE TABLE saved_public.existing (id integer)")
    for table in ("alembic_version", "alembic_version_history"):
        name = f"public.{table}"
        if connection.scalar(text("SELECT to_regclass(:name)"), {"name": name}):
            connection.exec_driver_sql(f"ALTER TABLE {name} SET SCHEMA saved_public")


@pytest.fixture
def scripts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """使用真实的迁移环境，脚本目录与仓库当前的迁移数量无关。"""
    for name in ("env.py", "script.py.mako"):
        copyfile(bootstrap._SCRIPT_LOCATION / name, tmp_path / name)
    monkeypatch.setattr(bootstrap, "_SCRIPT_LOCATION", tmp_path)
    return tmp_path


def _add_first_revision(scripts: Path) -> None:
    # Git 不跟踪空目录，首份脚本必须能从没有 versions 目录的检出创建。
    revision = ScriptDirectory(str(scripts)).generate_revision(
        "first",
        "probe",
        imports="",
        upgrades='op.execute("CREATE TABLE public.migration_probe (id integer)")',
        downgrades='op.execute("DROP TABLE public.migration_probe")',
    )
    assert revision is not None and revision.down_revision is None


def _compare_schema(connection: Connection) -> None:
    opts = {"include_schemas": True, "include_name": include_alembic_name}
    context = MigrationContext.configure(connection, opts=opts)
    assert compare_metadata(context, Base.metadata) == []


@pytest.mark.anyio
async def test_database_bootstrap_without_migrations(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch, scripts: Path
) -> None:
    connection = await postgres.connection()
    await connection.run_sync(_park_existing_schema)
    with pytest.raises(RuntimeError, match="非空且缺少"):
        await connection.run_sync(bootstrap._initialize)

    (scripts / "versions").mkdir()
    # 只在首次建表时模拟空库，重启及缺表检查都查询真实的 PostgreSQL 对象。
    with monkeypatch.context() as empty:
        empty.setattr(bootstrap, "_HAS_USER_OBJECTS", text("SELECT false"))
        empty.setattr(command, "upgrade", Mock(side_effect=AssertionError))
        empty.setattr(command, "stamp", Mock(side_effect=AssertionError))
        assert await connection.run_sync(bootstrap._initialize) == "base"

    assert await connection.scalar(text("SELECT to_regclass('public.alembic_version')")) is None
    assert await connection.scalar(text("SELECT to_regnamespace('lake')")) is not None
    assert await connection.scalar(text("SELECT similarity('a', 'a')")) == 1
    await connection.run_sync(_compare_schema)
    catalog = text("SELECT code, category, name, delegable, id FROM permission.permissions")
    rows = (await connection.execute(catalog)).all()
    assert {row[:4] for row in rows} == set(PERMISSION_CATALOG)
    assert all(row.id.version == 7 for row in rows)
    tools = main.platform_tool_set()
    await main.sync_builtin_tools(postgres, tools)
    presets = await main.sync_official_presets(postgres)
    assert await connection.scalar(text("SELECT count(*) FROM agent.tools")) == len(tools.names)
    assert presets and all(item.listing_id.version == 7 for item in presets)

    # 另一条连接无法同时持有启动锁。
    lock = select(func.pg_try_advisory_xact_lock(bootstrap._BOOTSTRAP_LOCK, 1))
    async with connection.engine.connect() as other:
        assert await other.scalar(lock) is False

    assert await connection.run_sync(bootstrap._initialize) is None
    assert set((await connection.execute(catalog)).all()) == set(rows)
    history = text("SELECT operation, revision FROM public.alembic_version_history")
    assert (await connection.execute(history)).all() == []

    await connection.execute(text("ALTER TABLE runtime.run_event_offsets RENAME TO missing"))
    with pytest.raises(RuntimeError, match="runtime.run_event_offsets"):
        await connection.run_sync(bootstrap._initialize)
    assert await connection.scalar(text("SELECT to_regclass('runtime.run_event_offsets')")) is None

    await connection.execute(text("CREATE TABLE public.alembic_version (version_num varchar(32))"))
    await connection.execute(text("INSERT INTO public.alembic_version VALUES ('older')"))
    with pytest.raises(RuntimeError, match="旧迁移版本 older"):
        await connection.run_sync(bootstrap._initialize)
    assert (
        await connection.scalar(text("SELECT version_num FROM public.alembic_version")) == "older"
    )


@pytest.mark.anyio
async def test_first_migration_requires_explicit_upgrade(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch, scripts: Path
) -> None:
    connection = await postgres.connection()
    await connection.run_sync(_park_existing_schema)
    with monkeypatch.context() as empty:
        empty.setattr(bootstrap, "_HAS_USER_OBJECTS", text("SELECT false"))
        await connection.run_sync(bootstrap._initialize)

    _add_first_revision(scripts)
    with pytest.raises(RuntimeError, match="没有 Alembic 版本.*alembic upgrade head"):
        await connection.run_sync(bootstrap._initialize)
    probe = text("SELECT to_regclass('public.migration_probe')")
    assert await connection.scalar(probe) is None

    def upgrade(conn: Connection) -> None:
        config = Config(attributes={"connection": conn})
        config.set_main_option("script_location", str(scripts))
        command.upgrade(config, "head")

    await connection.run_sync(upgrade)
    assert await connection.scalar(probe) is not None
    assert await connection.run_sync(bootstrap._initialize) is None
    history = text("SELECT operation, revision FROM public.alembic_version_history")
    assert (await connection.execute(history)).all() == [("upgrade", "first")]


@pytest.mark.anyio
async def test_database_bootstrap_with_migrations(
    postgres: AsyncSession, monkeypatch: pytest.MonkeyPatch, scripts: Path
) -> None:
    connection = await postgres.connection()
    await connection.run_sync(_park_existing_schema)
    _add_first_revision(scripts)
    monkeypatch.setattr(bootstrap, "_HAS_USER_OBJECTS", text("SELECT false"))
    with monkeypatch.context() as failed:
        failed.setattr(command, "stamp", Mock(side_effect=RuntimeError("标记失败")))
        with pytest.raises(RuntimeError, match="标记失败"):
            async with connection.begin_nested():
                await connection.run_sync(bootstrap._initialize)
    assert await connection.scalar(text("SELECT to_regclass('organization.users')")) is None

    assert await connection.run_sync(bootstrap._initialize) == "first"
    assert await connection.scalar(text("SELECT to_regclass('public.migration_probe')")) is None
    assert await connection.run_sync(bootstrap._initialize) is None
    history = text("SELECT operation, revision FROM public.alembic_version_history")
    assert (await connection.execute(history)).all() == [("stamp", "first")]

    await connection.execute(text("UPDATE public.alembic_version SET version_num='older'"))
    with pytest.raises(RuntimeError, match="older.*alembic upgrade head"):
        await connection.run_sync(bootstrap._initialize)
    assert (
        await connection.scalar(text("SELECT version_num FROM public.alembic_version")) == "older"
    )


@pytest.mark.anyio
@pytest.mark.parametrize("executor", [False, True])
async def test_database_check_precedes_workers(
    monkeypatch: pytest.MonkeyPatch, executor: bool
) -> None:
    check = AsyncMock(side_effect=RuntimeError("数据库未就绪"))
    session = Mock(side_effect=AssertionError)
    run = AsyncMock(side_effect=AssertionError)
    monkeypatch.setattr(main, "initialize_database", check)
    monkeypatch.setattr(main, "AsyncSessionLocal", session)
    monkeypatch.setattr(main, "run_executor", run)
    monkeypatch.setattr(main, "setup_logging", Mock())
    monkeypatch.setattr(main, "close_sandbox_driver", AsyncMock())
    with pytest.raises(RuntimeError, match="数据库未就绪"):
        if executor:
            await main.pipeline_executor()
        else:
            async with main.lifespan(main.app):
                pytest.fail("数据库未就绪时不能开始服务")
    check.assert_awaited_once_with(main.engine)
    session.assert_not_called()
    run.assert_not_awaited()
