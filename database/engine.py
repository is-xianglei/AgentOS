"""数据库引擎、会话工厂与全局软删除读过滤（docs/short-transaction-design.md §5、R6）。

引擎与会话工厂只交给工作单元网关：组装根（harness/bootstrap.py）把 AsyncSessionLocal 交给三种网关，
全仓其余代码只经网关执行事务脚本，不直接打开会话。
"""

from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, with_loader_criteria

from core.config import settings
from database.base import Base

# 实体分散到各 feature 包后，导入单个模型不再连带注册其余实体，
# 而跨包的字符串式 relationship（如 UserRecord.sessions 指向 SessionRecord）
# 要求映射配置时全部实体在册，否则首次查询即报 InvalidRequestError。
# 在此副作用导入 registry，保证“能拿到 session 就一定已注册全部映射”。
import database.registry  # noqa: F401,E402

DATABASE_URL = settings.database_url

# Supabase pooler(事务模式)不支持服务端 prepared statements,
# psycopg3 下需禁用 prepare,否则并发会话会报 DuplicatePreparedStatement。
engine = create_async_engine(
    DATABASE_URL,
    future=True,
    pool_pre_ping=True,
    connect_args={"prepare_threshold": None},
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    autoflush=False,
    expire_on_commit=False,
    class_=AsyncSession,
)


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
