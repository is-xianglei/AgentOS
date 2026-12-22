from typing import ClassVar
from uuid import UUID

from sqlalchemy import ForeignKey, String, Text
from sqlalchemy.ext.mutable import MutableList
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type


class TaskRecord(Base):
    __tablename__ = "tasks"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "runtime", "comment": "会话任务记录"}

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="任务ID")
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    subject: Mapped[str] = mapped_column(String(200), comment="任务主题")
    description: Mapped[str] = mapped_column(Text, default="", comment="任务描述")
    status: Mapped[str] = mapped_column(String(32), default="pending", index=True, comment="任务状态")
    owner: Mapped[str] = mapped_column(String(120), default="agent", comment="任务负责人")
    blocked_by: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="阻塞任务ID列表（关联 tasks.id 主键）",
    )
