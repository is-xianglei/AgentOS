"""数据库引擎、异步会话工厂与全局软删除读过滤。"""

import math
from collections.abc import AsyncIterator
from typing import Any

from sqlalchemy import event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import Session, with_loader_criteria

# 实体分散到各 feature 包后，导入单个模型不再连带注册其余实体，
# 而跨包的字符串式 relationship（如 UserRecord.sessions 指向 SessionRecord）
# 要求映射配置时全部实体在册，否则首次查询即报 InvalidRequestError。
# 在此副作用导入 registry，保证“能拿到 session 就一定已注册全部映射”。
import database.registry  # noqa: F401
from core.config import Settings, settings
from core.errors import AgentException
from core.task_queue import dispatch_committed
from database.base import Base
from database.errors import database_timeout_error
from database.tasks import register_dispatcher


def connect_args(config: Settings, *, application_name: str | None = None) -> dict[str, Any]:
    """建连参数：每条连接的数据库时限放进启动参数 options，对引擎的所有连接生效（§14）。

    走连接参数而不是 ALTER ROLE / ALTER DATABASE：后者改的是共享服务器上同一角色、同一库的全部会话。
    事务模式的连接池（如 Supabase pooler 的事务模式）可能不转发启动参数，接入时须用 SHOW 核对。
    事务空闲时限由连接参数统一设置，事务生命周期由请求或后台执行的会话上下文管理。
    """
    limits = {
        "lock_timeout": config.db_lock_timeout_seconds,
        "statement_timeout": config.db_statement_timeout_seconds,
        "idle_in_transaction_session_timeout": config.db_idle_in_transaction_timeout_seconds,
    }
    args: dict[str, Any] = {
        # Supabase pooler(事务模式)不支持服务端 prepared statements,
        # psycopg3 下需禁用 prepare,否则并发会话会报 DuplicatePreparedStatement。
        "prepare_threshold": None,
        "options": " ".join(f"-c {name}={milliseconds(value)}" for name, value in limits.items()),
    }
    if application_name is not None:
        args["application_name"] = application_name
    return args


def milliseconds(seconds: float) -> int:
    """秒换成 PostgreSQL 时限参数的毫秒数；向上取整，正数不会变成表示「不限」的 0。"""
    return math.ceil(seconds * 1000)


def build_engine(config: Settings) -> AsyncEngine:
    """按配置建引擎：连接池大小、等连接上限与每条连接的数据库时限都取自 config。

    连接池按并发执行数推导。常驻连接承载请求与后台 Worker，溢出按本进程可同时运行的 Agent 数量预留。
    服务端 max_connections 须不小于进程数 × (db_pool_size + run_max_local_executions) 再加管理余量。
    """
    if not config.database_url:
        raise AgentException.message("未配置 AGENTOS_DATABASE_URL")
    return create_async_engine(
        config.database_url,
        pool_pre_ping=True,
        pool_size=config.db_pool_size,
        max_overflow=config.run_max_local_executions,
        pool_timeout=config.db_pool_timeout_seconds,
        connect_args=connect_args(config),
    )


register_dispatcher(dispatch_committed)
engine = build_engine(settings)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    autoflush=False,
    expire_on_commit=False,
    class_=AsyncSession,
)


async def get_db() -> AsyncIterator[AsyncSession]:
    """提供一个请求级会话，请求成功后提交，异常时回滚。"""
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception as exc:
            await session.rollback()
            translated = database_timeout_error(exc)
            if translated is not None:
                raise translated from exc
            raise


@event.listens_for(Session, "do_orm_execute")
def _filter_soft_deleted(state) -> None:
    """全局软删除读过滤:所有实体 SELECT 自动追加 is_deleted = false。

    挂在 Base 上对每个子类生效,新增模型无需改动、不会漏。
    AsyncSession 底层委托同步 Session,故监听 Session 即可覆盖异步执行。
    需要读到已删除行时(回收站/管理端),给语句或会话传
    execution_options(include_deleted=True) 即可跳过本过滤。
    """
    if (
        not state.is_select
        or state.is_column_load
        or state.is_relationship_load
        or state.execution_options.get("include_deleted", False)
    ):
        return
    state.statement = state.statement.options(
        with_loader_criteria(
            Base,
            lambda cls: cls.is_deleted.is_(False),
            include_aliases=True,
        )
    )
