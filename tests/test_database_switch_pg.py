"""测试进程只连测试库：settings、环境变量、全局引擎都指向 AGENTOS_TEST_DATABASE_URL，且已迁移到 head。"""

import os

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from core.config import settings
from tests.fixtures.database_switch import DatabaseSwitch, _PROJECT_ROOT, switch_to_test_database

pytestmark = pytest.mark.anyio


async def test_global_engine_connects_to_test_database(database_switch: DatabaseSwitch) -> None:
    from database.engine import engine

    assert settings.database_url == settings.test_database_url
    assert os.environ["AGENTOS_DATABASE_URL"] == settings.test_database_url
    try:
        async with engine.connect() as conn:
            name = await conn.scalar(text("select current_database()"))
            version = await conn.scalar(text("select version_num from alembic_version"))
    except OperationalError as exc:  # 库不可达时与其他 PG 测试一样跳过
        pytest.skip(f"测试库不可达(AGENTOS_TEST_DATABASE_URL): {type(exc).__name__}")
    assert name == database_switch.test_database
    assert name != database_switch.dev_database
    config = Config()
    config.set_main_option("script_location", str(_PROJECT_ROOT / "alembic"))
    assert version == ScriptDirectory.from_config(config).get_current_head()


def test_switch_refuses_missing_or_same_database(monkeypatch: pytest.MonkeyPatch) -> None:
    dev = "postgresql+psycopg://u:p@127.0.0.1:5432/agentos"
    monkeypatch.setattr(settings, "database_url", dev)
    monkeypatch.setattr(settings, "test_database_url", None)
    with pytest.raises(RuntimeError, match="未配置 AGENTOS_TEST_DATABASE_URL"):
        switch_to_test_database()
    monkeypatch.setattr(settings, "test_database_url", "postgresql+psycopg://u:p@localhost/agentos")
    with pytest.raises(RuntimeError, match="指向同一个库"):
        switch_to_test_database()
    monkeypatch.setenv("AGENTOS_DATABASE_URL", dev)
    test = "postgresql+psycopg://u:p@127.0.0.1:5432/agentos_test"
    monkeypatch.setattr(settings, "test_database_url", test)
    assert switch_to_test_database() == DatabaseSwitch("agentos_test", "agentos")
    assert settings.database_url == test
    assert os.environ["AGENTOS_DATABASE_URL"] == test
