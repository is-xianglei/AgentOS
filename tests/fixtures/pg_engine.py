"""PG 测试的引擎：连接参数与生产引擎同源（database/engine.py 的 connect_args），测试连接受同一组数据库时限约束。

tests/ 里只有这里直接调用 create_async_engine（tests/test_database_limits.py 静态检查）；要连接池语义的用例用
生产的 build_engine。用例需要与默认不同的时限时改 Settings 的值再建引擎，不在这里关掉时限。
"""

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from core.config import settings
from database.engine import connect_args


def pg_engine(*, application_name: str | None = None) -> AsyncEngine:
    """NullPool 的测试引擎：每次检出都新建连接，连接参数（含数据库时限）取建引擎时的 Settings。"""
    return create_async_engine(
        settings.database_url,
        poolclass=NullPool,
        connect_args=connect_args(settings, application_name=application_name),
    )
