"""按约束名识别撞上唯一索引的写：写入操作把用户操作能撞上的唯一索引转成 409 业务错误。

只认调用方列出的约束名，其余完整性错误原样抛出：不做吞掉所有 IntegrityError 的通用转换，也不靠先查后插
（已软删除的行仍占着非部分索引、并发请求在插入前都查不到对方，冲突只由唯一索引判定）。
"""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager

from sqlalchemy.exc import IntegrityError

from core.errors import AgentException


def violated_constraint(exc: IntegrityError) -> str | None:
    """驱动报出的约束名（psycopg 的 diag.constraint_name）；取不到时为 None。"""
    return getattr(getattr(exc.orig, "diag", None), "constraint_name", None)


@contextmanager
def unique_conflicts(conflicts: Mapping[str, AgentException]) -> Iterator[None]:
    """块内撞上 conflicts 里的唯一索引时抛对应的业务错误（保留异常链），其余完整性错误原样抛出。

    索引冲突在 flush 时报出，事务随之失效：业务错误由写入操作抛给网关，整个事务回滚。
    """
    try:
        yield
    except IntegrityError as exc:
        error = conflicts.get(violated_constraint(exc) or "")
        if error is None:
            raise
        raise error from exc
