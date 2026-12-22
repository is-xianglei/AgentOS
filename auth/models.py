"""认证会话持久化记录。"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import DateTime, ForeignKey, Index, String
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey


class RefreshSessionRecord(Base):
    """Refresh Token 会话记录；token 本体只以 SHA-256 摘要形式落库。"""

    __tablename__ = "auth_sessions"
    __table_args__ = (
        Index("ix_auth_sessions_user_id", "user_id"),
        Index("ix_auth_sessions_expires_at", "expires_at"),
        Index("ix_auth_sessions_revoked_at", "revoked_at"),
        {
            "schema": "organization",
            "comment": "认证 Refresh Token 会话（仅保存摘要）",
        },
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="认证会话ID")
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        comment="用户ID（关联 users.id 主键）",
    )
    workspace_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="SET NULL"),
        nullable=True,
        comment=(
            "Token 绑定的工作区ID（关联 workspaces.id 主键），"
            "无工作区时为空"
        ),
    )
    token_hash: Mapped[str] = mapped_column(
        String(64),
        unique=True,
        comment="Refresh Token 的 SHA-256 摘要，不保存原始令牌",
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="Refresh Token 过期时间",
    )
    revoked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="撤销时间，空表示尚未撤销",
    )
    replaced_by_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.auth_sessions.id", ondelete="SET NULL"),
        nullable=True,
        comment="轮换后替代会话ID（关联 auth_sessions.id 主键）",
    )
