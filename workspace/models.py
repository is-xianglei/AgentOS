from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, ClassVar
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, String, UniqueConstraint, text
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, UUIDPrimaryKey, json_type

if TYPE_CHECKING:
    from department.models import DepartmentRecord
    from group.models import GroupRecord
    from session.models import SessionRecord
    from user.models import UserRecord


class WorkspaceRecord(Base):
    __tablename__ = "workspaces"
    __table_args__: ClassVar[dict[str, str]] = {
        "schema": "organization",
        "comment": "工作区表（个人/团队/企业）",
    }

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="工作区ID")
    name: Mapped[str] = mapped_column(
        String(255), unique=True, index=True, comment="工作区名称(唯一)"
    )
    slug: Mapped[str] = mapped_column(
        String(64), unique=True, index=True, comment="工作区标识(URL友好)"
    )
    display_name: Mapped[str] = mapped_column(String(255), comment="显示名称")
    logo_url: Mapped[str | None] = mapped_column(
        String(512), nullable=True, comment="工作区Logo URL"
    )

    # 类型与状态
    workspace_type: Mapped[str] = mapped_column(
        String(32),
        default="personal",
        index=True,
        comment="类型: personal/team/enterprise",
    )
    suspended: Mapped[bool] = mapped_column(default=False, index=True, comment="是否被暂停使用")

    # 企业信息
    industry: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="所属行业")
    company_size: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="公司规模")
    billing_email: Mapped[str | None] = mapped_column(
        String(255), nullable=True, comment="账单邮箱"
    )

    # 配额与计费
    plan: Mapped[str] = mapped_column(
        String(32), default="free", comment="订阅计划: free/pro/enterprise"
    )
    quotas: Mapped[dict] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="配额配置 {sessions_per_month: 100}",
    )

    # 设置
    settings: Mapped[dict] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="工作区设置"
    )

    # 关联关系
    members: Mapped[list[WorkspaceMemberRecord]] = relationship(
        back_populates="workspace", cascade="all, delete-orphan"
    )
    sessions: Mapped[list[SessionRecord]] = relationship(
        "SessionRecord",
        foreign_keys="SessionRecord.workspace_id",
        back_populates="workspace",
    )
    departments: Mapped[list[DepartmentRecord]] = relationship(
        "DepartmentRecord",
        back_populates="workspace",
    )
    groups: Mapped[list[GroupRecord]] = relationship(
        "GroupRecord",
        back_populates="workspace",
    )


class WorkspaceMemberRecord(Base):
    __tablename__ = "workspace_members"
    __table_args__ = (
        UniqueConstraint("workspace_id", "id", name="uq_workspace_members_workspace_id"),
        Index("ix_workspace_members_workspace_user", "workspace_id", "user_id", unique=True),
        {"schema": "organization", "comment": "工作区成员关系表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="成员记录ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"), index=True,
        comment="工作区ID（关联 workspaces.id 主键）",
    )
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"), index=True,
        comment="用户ID（关联 users.id 主键）",
    )
    department_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.departments.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="所属部门ID（关联 departments.id 主键，一个成员只能属于一个部门）",
    )
    job_title: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="职位/岗位",
    )

    # 邀请与加入
    invited_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id"), nullable=True, comment="邀请人用户ID（关联 users.id 主键）"
    )
    invited_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="邀请时间"
    )
    joined_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="加入时间(接受邀请的时间)"
    )

    # 关联关系
    workspace: Mapped[WorkspaceRecord] = relationship(back_populates="members")
    user: Mapped[UserRecord] = relationship(
        "UserRecord",
        foreign_keys=[user_id],
        back_populates="workspace_memberships",
    )
    inviter: Mapped[UserRecord | None] = relationship("UserRecord", foreign_keys=[invited_by])
    department: Mapped[DepartmentRecord | None] = relationship(
        "DepartmentRecord",
        foreign_keys=[department_id],
        back_populates="members",
    )


class WorkspaceInvitationLinkRecord(Base):
    __tablename__ = "workspace_invitation_links"
    __table_args__ = (
        UniqueConstraint("token_hash", name="uq_workspace_invitation_links_token_hash"),
        Index("ix_workspace_invitation_links_workspace_created", "workspace_id", "created_at"),
        Index("ix_workspace_invitation_links_expires_at", "expires_at"),
        {"schema": "organization", "comment": "工作区邀请注册链接"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="邀请链接ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="工作区ID（关联 workspaces.id 主键）",
    )
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="创建人用户ID（关联 users.id 主键）",
    )
    token_hash: Mapped[str] = mapped_column(
        String(64),
        comment="邀请 token 的 SHA-256 摘要，用于校验用户提交的 token",
    )
    token: Mapped[str | None] = mapped_column(
        String(256),
        nullable=True,
        comment="邀请 token 明文，用于授权管理列表持续回显；历史链接可能为空",
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="链接失效时间",
    )
    revoked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="撤销时间，空表示未撤销",
    )


class WorkspaceJoinRequestRecord(Base):
    __tablename__ = "workspace_join_requests"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'approved', 'rejected')",
            name="ck_workspace_join_requests_status",
        ),
        Index(
            "uq_workspace_join_requests_pending_user",
            "workspace_id",
            "user_id",
            unique=True,
            postgresql_where=text("status = 'pending' AND NOT is_deleted"),
        ),
        Index("ix_workspace_join_requests_workspace_status", "workspace_id", "status"),
        Index("ix_workspace_join_requests_invitation_user", "invitation_link_id", "user_id"),
        {"schema": "organization", "comment": "工作区邀请链接加入申请"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="加入申请ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="工作区ID（关联 workspaces.id 主键）",
    )
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        comment="申请人用户ID（关联 users.id 主键）",
    )
    invitation_link_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.workspace_invitation_links.id", ondelete="SET NULL"),
        nullable=True,
        comment="邀请链接ID（关联 workspace_invitation_links.id 主键）",
    )
    status: Mapped[str] = mapped_column(
        String(16),
        default="pending",
        server_default="pending",
        comment="审核状态：pending 待审核 / approved 已批准 / rejected 已拒绝",
    )
    reviewed_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="审核人用户ID（关联 users.id 主键）",
    )
    reviewed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="审核时间",
    )
    review_note: Mapped[str | None] = mapped_column(
        String(1000),
        nullable=True,
        comment="审核意见",
    )
