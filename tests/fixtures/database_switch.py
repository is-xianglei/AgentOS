"""pytest 专用库：在任何模块建引擎之前把数据库连接切到测试库，测试会话开始时迁移到 head。

起因：调度器会认领库里排队与租约过期的运行；测试与开发后端共用一个库时，开着的后端会认领测试建的会话、
用真实模型去跑。测试库没配置或与开发库相同时直接报错，不回落到开发库。
"""

import os
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy.engine import URL, make_url

from core.config import settings

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


@dataclass(frozen=True)
class DatabaseSwitch:
    """切换结果：测试库库名，以及开发库库名（只用于断言两者不同）。"""

    test_database: str
    dev_database: str | None


def switch_to_test_database() -> DatabaseSwitch:
    """把 settings 与环境变量里的 AGENTOS_DATABASE_URL 换成测试库；子进程同样继承测试库。"""
    test_url = settings.test_database_url
    if not test_url:
        raise RuntimeError(
            "未配置 AGENTOS_TEST_DATABASE_URL：测试必须连接专用测试库，不会回落到开发库 AGENTOS_DATABASE_URL"
        )
    test = make_url(test_url)
    if not test.drivername.startswith("postgresql") or not test.database:
        raise RuntimeError("AGENTOS_TEST_DATABASE_URL 必须是带库名的 PostgreSQL 连接地址")
    dev = make_url(settings.database_url) if settings.database_url else None
    if dev is not None and _same_database(dev, test):
        raise RuntimeError(
            f"AGENTOS_TEST_DATABASE_URL 与 AGENTOS_DATABASE_URL 指向同一个库（{test.database}）："
            "测试会写入并物理删除数据，必须使用独立的测试库"
        )
    settings.database_url = test_url
    os.environ["AGENTOS_DATABASE_URL"] = test_url
    return DatabaseSwitch(test_database=test.database, dev_database=dev.database if dev else None)


def migrate_test_database() -> None:
    """把测试库迁移到 head；不读 alembic.ini 的日志段，fileConfig 会改写 pytest 的日志配置。"""
    from alembic import command
    from alembic.config import Config

    config = Config()
    config.set_main_option("script_location", str(_PROJECT_ROOT / "alembic"))
    config.set_main_option("path_separator", "os")
    command.upgrade(config, "head")


def _same_database(left: URL, right: URL) -> bool:
    return (
        left.database == right.database
        and _host(left) == _host(right)
        and (left.port or 5432) == (right.port or 5432)
    )


def _host(url: URL) -> str:
    host = (url.host or "localhost").lower()
    return "localhost" if host in _LOOPBACK_HOSTS else host
