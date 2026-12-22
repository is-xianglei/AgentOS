from __future__ import annotations

from uuid import UUID

from sqlalchemy import BigInteger, ForeignKey, Index, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey


class ArtifactRecord(Base):
    """会话附件元数据，原始内容存放在对象存储。"""

    __tablename__ = "artifacts"
    __table_args__ = (
        Index("ix_artifacts_workspace_created", "workspace_id", "created_at"),
        Index("ix_artifacts_workspace_sha256", "workspace_id", "sha256"),
        {"schema": "runtime", "comment": "会话附件资源元数据"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="附件ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    owner_user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        index=True,
        comment="上传用户ID（关联 users.id 主键）",
    )
    original_name: Mapped[str] = mapped_column(String(500), comment="原始文件名")
    content_type: Mapped[str] = mapped_column(String(200), comment="媒体类型")
    size: Mapped[int] = mapped_column(BigInteger, comment="文件大小（字节）")
    sha256: Mapped[str] = mapped_column(String(64), comment="内容 SHA-256")
    object_key: Mapped[str] = mapped_column(Text, comment="对象存储键")

