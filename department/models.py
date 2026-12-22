from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, Integer, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, UUIDPrimaryKey

if TYPE_CHECKING:
    from user.models import UserRecord
    from workspace.models import WorkspaceMemberRecord, WorkspaceRecord


class DepartmentRecord(Base):
    """工作区内的树形部门。"""

    __tablename__ = "departments"
    __table_args__ = (
        CheckConstraint(
            "parent_id IS NULL OR parent_id <> id",
            name="ck_departments_parent_not_self",
        ),
        Index("ix_departments_workspace_parent", "workspace_id", "parent_id"),
        Index(
            "uq_departments_workspace_code",
            "workspace_id",
            "code",
            unique=True,
            postgresql_where=text("NOT is_deleted AND code IS NOT NULL"),
        ),
        Index(
            "uq_departments_workspace_root_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("NOT is_deleted AND parent_id IS NULL"),
        ),
        Index(
            "uq_departments_workspace_parent_name",
            "workspace_id",
            "parent_id",
            "name",
            unique=True,
            postgresql_where=text("NOT is_deleted AND parent_id IS NOT NULL"),
        ),
        {"schema": "organization", "comment": "部门表（支持层级结构）"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="部门ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    parent_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.departments.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="父部门ID（关联 departments.id 主键），空表示顶级部门",
    )
    name: Mapped[str] = mapped_column(String(128), comment="部门名称")
    code: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment="部门编码（用于对接HR系统）",
    )
    description: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="部门描述",
    )
    manager_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="部门负责人用户ID（关联 users.id 主键）",
    )
    sort_order: Mapped[int] = mapped_column(Integer, default=0, comment="排序顺序")
    is_active: Mapped[bool] = mapped_column(default=True, comment="是否启用")

    workspace: Mapped[WorkspaceRecord] = relationship(back_populates="departments")
    parent: Mapped[DepartmentRecord | None] = relationship(
        remote_side=[id],
        back_populates="children",
        foreign_keys=[parent_id],
    )
    children: Mapped[list[DepartmentRecord]] = relationship(
        back_populates="parent",
        foreign_keys=[parent_id],
    )
    members: Mapped[list[WorkspaceMemberRecord]] = relationship(
        back_populates="department",
    )
    manager: Mapped[UserRecord | None] = relationship(foreign_keys=[manager_id])
