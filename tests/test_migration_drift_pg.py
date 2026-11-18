"""迁移历史与 ORM 声明不漂移（真实 PostgreSQL）。

测试库只由迁移建出来（会话开始时迁移到 head，见 tests/conftest.py），在它上面做 alembic 的模型比较（与 alembic check
同一套比较与过滤规则），断言没有差异：迁移历史建不出 ORM 声明的结构（如只在开发库上改过的注释）时这里失败，
不必等到有人在新库上跑 alembic check 才发现。
"""

import pytest
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool

import database.registry  # noqa: F401  汇总全部实体，比较的是完整的 ORM 声明
from core.config import settings
from database.base import Base
from database.migration_history import include_alembic_name
from tests.fixtures.database_switch import DatabaseSwitch


# session_turns、session_messages、turn_memory_contexts 之间的外键成环是既有设计（alembic check 同样只告警），
# 排序表时的这条告警与比较结果无关；全量测试以 -W error::RuntimeWarning 运行（SAWarning 是它的子类）。
@pytest.mark.filterwarnings("ignore:Cannot correctly sort tables:sqlalchemy.exc.SAWarning")
def test_migrated_test_database_matches_orm(database_switch: DatabaseSwitch) -> None:
    engine = create_engine(settings.database_url, poolclass=NullPool)
    try:
        connection = engine.connect()
    except OperationalError as exc:
        engine.dispose()
        pytest.skip(f"测试库不可达(AGENTOS_TEST_DATABASE_URL): {type(exc).__name__}")
    try:
        assert connection.engine.url.database == database_switch.test_database
        context = MigrationContext.configure(
            connection,
            opts={"target_metadata": Base.metadata, "include_name": include_alembic_name},
        )
        diffs = compare_metadata(context, Base.metadata)
    finally:
        connection.close()
        engine.dispose()
    assert diffs == [], f"迁移历史建出的结构与 ORM 声明不一致：{diffs}"
