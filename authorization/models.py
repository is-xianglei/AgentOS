"""工作区角色、权限目录及其分配关系。"""

from typing import ClassVar

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base


class RoleRecord(Base):
    __tablename__ = "roles"
    __table_args__ = (
        UniqueConstraint("workspace_id", "id", name="uq_roles_workspace_id"),
        UniqueConstraint("workspace_id", "code", name="uq_roles_workspace_code"),
        CheckConstraint("is_system = (code = 'admin')", name="ck_roles_system_code"),
        Index(
            "uq_roles_workspace_active_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("NOT is_deleted"),
        ),
        {"schema": "permission", "comment": "工作区角色"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="角色ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    code: Mapped[str] = mapped_column(String(64), comment="工作区内稳定角色编码")
    name: Mapped[str] = mapped_column(String(100), comment="角色名称")
    description: Mapped[str] = mapped_column(String(500), comment="角色描述")
    is_system: Mapped[bool] = mapped_column(Boolean, comment="是否为受保护的系统角色")
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        comment="创建人用户ID（关联 users.id 主键；迁移生成时可为空）",
    )


class PermissionRecord(Base):
    __tablename__ = "permissions"
    __table_args__: ClassVar[dict[str, str]] = {"schema": "permission", "comment": "平台业务权限目录"}

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="权限点ID")
    code: Mapped[str] = mapped_column(String(100), unique=True, comment="唯一权限编码")
    name: Mapped[str] = mapped_column(String(100), comment="权限展示名")
    category: Mapped[str] = mapped_column(String(100), comment="管理页面的分组名称")
    delegable: Mapped[bool] = mapped_column(Boolean, comment="是否允许分配给自定义角色")


class RolePermissionRecord(Base):
    __tablename__ = "role_permissions"
    __table_args__ = (
        UniqueConstraint("role_id", "permission_id", name="uq_role_permissions_grant"),
        {"schema": "permission", "comment": "角色持有的业务权限"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="角色权限关联ID")
    role_id: Mapped[int] = mapped_column(
        ForeignKey("permission.roles.id", ondelete="CASCADE"), comment="角色ID（关联 roles.id 主键）"
    )
    permission_id: Mapped[int] = mapped_column(
        ForeignKey("permission.permissions.id", ondelete="RESTRICT"),
        comment="权限点ID（关联 permissions.id 主键）",
    )


class WorkspaceMemberRoleRecord(Base):
    __tablename__ = "workspace_member_roles"
    __table_args__ = (
        ForeignKeyConstraint(
            ["workspace_id", "workspace_member_id"],
            ["organization.workspace_members.workspace_id", "organization.workspace_members.id"],
            name="fk_member_roles_workspace_member",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["workspace_id", "role_id"],
            ["permission.roles.workspace_id", "permission.roles.id"],
            name="fk_member_roles_workspace_role",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "workspace_id", "workspace_member_id", "role_id", name="uq_workspace_member_roles_grant"
        ),
        Index("ix_workspace_member_roles_workspace_role", "workspace_id", "role_id"),
        {"schema": "permission", "comment": "工作区成员的角色分配"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="成员角色关联ID")
    workspace_id: Mapped[int] = mapped_column(
        Integer, comment="工作区ID（关联 workspaces.id 主键；成员与角色须同工作区）"
    )
    workspace_member_id: Mapped[int] = mapped_column(
        Integer, comment="成员记录ID（关联 workspace_members.id 主键）"
    )
    role_id: Mapped[int] = mapped_column(Integer, comment="角色ID（关联 roles.id 主键）")
    assigned_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        comment="授权人用户ID（关联 users.id 主键；迁移生成时可为空）",
    )
