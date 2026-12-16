from datetime import datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import Boolean, DateTime, Index, String, false
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, UUIDPrimaryKey, json_type

if TYPE_CHECKING:
    from session.models import SessionRecord
    from workspace.models import WorkspaceMemberRecord


class UserRecord(Base):
    __tablename__ = "users"
    __table_args__ = (
        # 第三方登录按提供方和外部用户 ID 定位用户。
        Index("ix_users_auth_provider_provider_user_id", "auth_provider", "provider_user_id"),
        {"schema": "organization", "comment": "用户表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="用户ID")
    email: Mapped[str] = mapped_column(
        String(255), unique=True, index=True, comment="邮箱(唯一登录标识)"
    )
    username: Mapped[str] = mapped_column(
        String(64), unique=True, index=True, comment="用户名(唯一)"
    )
    password: Mapped[str] = mapped_column(String(255), comment="密码哈希(MD5)")
    full_name: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="真实姓名"
    )
    avatar_url: Mapped[str | None] = mapped_column(
        String(512), nullable=True, comment="头像URL"
    )
    phone: Mapped[str | None] = mapped_column(
        String(32), nullable=True, comment="手机号"
    )

    # 状态字段
    email_verified: Mapped[bool] = mapped_column(
        Boolean, default=False, comment="邮箱是否验证"
    )
    suspended: Mapped[bool] = mapped_column(
        Boolean, default=False, index=True, comment="是否被暂停使用"
    )
    # 仅在注册时由 UserService.lock_and_check_first_user 判定写入。
    is_platform_admin: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        server_default=false(),
        comment="是否平台管理员（平台首个注册用户）",
    )

    # OAuth 字段
    auth_provider: Mapped[str] = mapped_column(
        String(32), default="local", comment="认证提供商: local/google/github/saml"
    )
    provider_user_id: Mapped[str | None] = mapped_column(
        String(255), nullable=True, comment="第三方用户ID"
    )

    # 偏好设置
    preferences: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment=(
            "用户偏好设置，model_defaults_by_workspace 的键关联 workspaces.id 主键，"
            "值关联 model_providers.provider_id 主键"
        ),
    )

    # 时间戳（created_at, updated_at, is_deleted, deleted_at 继承自 Base）
    last_login_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最后登录时间"
    )

    # 关联关系
    workspace_memberships: Mapped[list[WorkspaceMemberRecord]] = relationship(
        "WorkspaceMemberRecord",
        foreign_keys="WorkspaceMemberRecord.user_id",
        back_populates="user"
    )
    sessions: Mapped[list[SessionRecord]] = relationship(
        "SessionRecord",
        foreign_keys="SessionRecord.user_id",
        back_populates="user"
    )
