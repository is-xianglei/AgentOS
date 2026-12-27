"""外部数据库数据源持久化模型。"""

from typing import ClassVar
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type


class DataSourceRecord(Base):
    __tablename__ = "data_sources"
    __table_args__: ClassVar[tuple] = (
        UniqueConstraint("workspace_id", "name", name="uq_data_sources_workspace_name"),
        CheckConstraint(
            "source_type IN ('mysql', 'postgresql', 'starrocks')", name="ck_data_sources_type"
        ),
        CheckConstraint(
            "status IN ('pending', 'active', 'disabled', 'error')", name="ck_data_sources_status"
        ),
        Index("ix_data_sources_workspace_status", "workspace_id", "status"),
        {"schema": "pipeline", "comment": "外部数据库数据源连接"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="数据源ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(120), comment="数据源名称")
    source_type: Mapped[str] = mapped_column(
        String(20), comment="数据库类型: mysql/postgresql/starrocks"
    )
    host: Mapped[str] = mapped_column(String(255), comment="数据库主机或域名")
    port: Mapped[int] = mapped_column(Integer, comment="数据库服务端口")
    database_name: Mapped[str] = mapped_column(String(255), comment="数据库名称")
    username: Mapped[str] = mapped_column(String(255), comment="只读连接账号")
    password: Mapped[str] = mapped_column(Text, comment="连接密码，仅服务端使用")
    ssl_config: Mapped[dict] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="TLS 配置，不含私密密钥"
    )
    extra_config: Mapped[dict] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="数据源扩展配置"
    )
    connection_version: Mapped[int] = mapped_column(Integer, default=1, comment="连接配置版本")
    status: Mapped[str] = mapped_column(String(16), default="pending", comment="连接状态")
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="最近脱敏错误")


class DataSourceGrantRecord(Base):
    __tablename__ = "data_source_grants"
    __table_args__: ClassVar[tuple] = (
        UniqueConstraint("data_source_id", "member_id", name="uq_data_source_grants_source_member"),
        Index("ix_data_source_grants_member", "member_id"),
        {"schema": "pipeline", "comment": "数据源使用授权"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="授权ID")
    data_source_id: Mapped[UUID] = mapped_column(
        ForeignKey("pipeline.data_sources.id", ondelete="CASCADE"),
        index=True,
        comment="数据源ID（关联 data_sources.id 主键）",
    )
    member_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspace_members.id", ondelete="CASCADE"),
        comment="工作区成员ID（关联 workspace_members.id 主键）",
    )
    granted_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="授权人ID（关联 users.id 主键）",
    )
    can_query: Mapped[bool] = mapped_column(Boolean, default=True, comment="是否允许查询")
