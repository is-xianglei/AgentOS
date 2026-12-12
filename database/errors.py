"""数据库时限与锁冲突的统一识别。"""

import logging
from typing import Any

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from core.errors import DatabaseTimeoutError

logger = logging.getLogger(__name__)

_SQLSTATE_TIMEOUTS: dict[str, tuple[str, str]] = {
    "55P03": ("lock_timeout", "数据库繁忙：等待数据锁超时，请稍后重试"),
    "40P01": ("deadlock", "数据库繁忙：与其他操作发生锁冲突，请稍后重试"),
    "57014": ("statement_timeout", "数据库繁忙：语句执行超时，请稍后重试"),
    "25P03": ("idle_in_transaction_timeout", "数据库事务空闲超时，已被数据库断开，请稍后重试"),
}
_POOL_TIMEOUT = ("pool_timeout", "数据库繁忙：等待数据库连接超时，请稍后重试")


def database_timeout_error(exc: Exception) -> DatabaseTimeoutError | None:
    """将 PostgreSQL 时限、锁冲突和连接池等待超时识别为统一业务外壳错误。"""
    if isinstance(exc, PoolTimeoutError):
        reason, message = _POOL_TIMEOUT
    elif isinstance(exc, DBAPIError):
        sqlstate: Any = getattr(getattr(exc, "orig", None), "sqlstate", None)
        if not isinstance(sqlstate, str) or sqlstate not in _SQLSTATE_TIMEOUTS:
            return None
        reason, message = _SQLSTATE_TIMEOUTS[sqlstate]
    else:
        return None

    logger.warning(
        "数据库操作遇到时限或锁冲突",
        extra={"reason": reason},
    )
    return DatabaseTimeoutError(message, {"reason": reason})
