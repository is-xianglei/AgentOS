from datetime import datetime
from typing import Annotated
from uuid import UUID, uuid7

from sqlalchemy import BigInteger, Boolean, DateTime, Identity, MetaData, false, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

# 实体主键在 INSERT 时生成。共享父表主键的记录直接映射外键，不生成新 ID。
UUIDPrimaryKey = Annotated[UUID, mapped_column(primary_key=True, default=uuid7)]
# 需要按写入顺序回放的记录，单独使用数据库分配的序号。
WriteSequence = Annotated[int, mapped_column(BigInteger, Identity(always=True), unique=True)]


def json_type(*, none_as_null: bool = False) -> JSONB:
    """JSON 列类型的统一入口，便于后续按方言切换实现。

    历史上各 models 模块各自定义了同名函数，新代码统一从此处导入。
    none_as_null=True 时 Python 的 None 写成 SQL NULL 而不是 JSON 的 null，可空列用它区分「未设置」。
    """
    return JSONB(none_as_null=none_as_null)


def sql_in(column: str, values: tuple[str, ...]) -> str:
    """渲染 CHECK 约束与部分索引谓词里的 ``column IN ('a', 'b')``；取值只能是代码里的常量。"""
    quoted = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({quoted})"


class Base(DeclarativeBase):
    """全部 ORM 实体的基类，统一提供审计时间与软删除字段。

    sort_order 取 100 起，让这四列排在各表自有列之后；软删除的读过滤见 database/engine.py。
    """

    # 默认 column_0_label 会带上 schema 前缀，沿用迁移前的索引名以免误判为重建。
    metadata = MetaData(naming_convention={"ix": "ix_%(table_name)s_%(column_0_name)s"})

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        comment="创建时间",
        sort_order=100,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        comment="更新时间",
        sort_order=101,
    )
    is_deleted: Mapped[bool] = mapped_column(
        Boolean,
        server_default=false(),
        default=False,
        index=True,
        comment="软删除标记: false 有效 / true 已删除",
        sort_order=102,
    )
    deleted_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="软删除时间, 空表示未删除",
        sort_order=103,
    )
