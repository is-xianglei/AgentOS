from collections.abc import AsyncIterator

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from core.config import settings
from database.engine import connect_args


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
async def postgres(anyio_backend: str) -> AsyncIterator[AsyncSession]:
    if not settings.test_database_url:
        pytest.skip("未配置 AGENTOS_TEST_DATABASE_URL")
    test_url = make_url(settings.test_database_url)
    dev_url = make_url(settings.database_url)
    if test_url.get_backend_name() != "postgresql" or not test_url.database:
        pytest.fail("需要配置专用的 PostgreSQL 测试库")
    if test_url.database == dev_url.database:
        pytest.fail("测试库必须与开发库使用不同的数据库名")
    engine = create_async_engine(test_url, connect_args=connect_args(settings))
    try:
        async with engine.connect() as conn, conn.begin() as transaction:
            async with AsyncSession(bind=conn, expire_on_commit=False, autoflush=False) as db:
                yield db
            await transaction.rollback()
    finally:
        await engine.dispose()
