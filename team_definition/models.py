from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import Boolean, CheckConstraint, ForeignKey, Index, Integer, String, Text, text
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, UUIDPrimaryKey

if TYPE_CHECKING:
    from agent.models import AgentRecord
    from user.models import UserRecord
    from workspace.models import WorkspaceRecord

# lead 是主 Agent 在团队里的固定名字，* 是广播写法，二者都不能当成员名（与 CHECK 约束一致）。
RESERVED_MEMBER_NAMES = frozenset({"lead", "*"})


class TeamDefinitionRecord(Base):
    """工作区内可复用的 Team 定义：只描述队友名单，lead 是会话的默认主 Agent。"""

    __tablename__ = "team_definitions"
    __table_args__ = (
        Index(
            "uq_team_definitions_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index("ix_team_definitions_workspace_enabled", "workspace_id", "is_enabled"),
        {"schema": "agent", "comment": "Team定义表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="Team定义ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(128), comment="Team名称")
    description: Mapped[str | None] = mapped_column(Text, nullable=True, comment="Team用途说明")
    is_enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        index=True,
        comment="是否启用，停用后不能用于新建会话",
    )
    created_by_user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        index=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )

    workspace: Mapped[WorkspaceRecord] = relationship()
    created_by_user: Mapped[UserRecord] = relationship(foreign_keys=[created_by_user_id])
    # 成员按 (sort_order, id) 升序：同一 Agent 可出现多次，id 保持请求里的先后。
    members: Mapped[list[TeamDefinitionMemberRecord]] = relationship(
        back_populates="definition",
        cascade="all, delete-orphan",
        order_by=lambda: (TeamDefinitionMemberRecord.sort_order, TeamDefinitionMemberRecord.id),
    )


class TeamDefinitionMemberRecord(Base):
    """Team 定义的一个成员：成员名在 Team 内唯一，同一个自建 Agent 可以用不同成员名出现多次。"""

    __tablename__ = "team_definition_members"
    __table_args__ = (
        Index(
            "uq_team_definition_members_active_definition_name",
            "definition_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        CheckConstraint(
            "name NOT IN ('lead', '*')",
            name="ck_team_definition_members_name_reserved",
        ),
        {"schema": "agent", "comment": "Team定义成员表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="成员ID")
    definition_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.team_definitions.id", ondelete="CASCADE"),
        index=True,
        comment="所属Team定义ID（关联 team_definitions.id 主键）",
    )
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="RESTRICT"),
        index=True,
        comment="成员对应的自建Agent ID（关联 agents.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(120), comment="成员名，Team内唯一")
    role: Mapped[str] = mapped_column(String(120), comment="成员角色说明")
    sort_order: Mapped[int] = mapped_column(
        Integer,
        default=0,
        comment="展示与预建顺序，越小越靠前",
    )

    definition: Mapped[TeamDefinitionRecord] = relationship(back_populates="members")
    agent: Mapped[AgentRecord] = relationship()
