from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    ForeignKey,
    Index,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.ext.mutable import MutableList
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, UUIDPrimaryKey, json_type

if TYPE_CHECKING:
    from skill.models import SkillRecord
    from tools.models import ToolRecord
    from user.models import UserRecord
    from workspace.models import WorkspaceRecord


class AgentRecord(Base):
    """工作区内可配置的 Agent 定义。"""

    __tablename__ = "agents"
    __table_args__ = (
        Index(
            "uq_agents_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index("ix_agents_workspace_enabled", "workspace_id", "is_enabled"),
        {"schema": "agent", "comment": "自定义Agent定义表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="Agent ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(128), comment="Agent名称")
    description: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Agent描述",
    )
    system_prompt: Mapped[str] = mapped_column(Text, comment="系统提示词")
    model_name: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="模型名称，空表示使用系统默认模型",
    )
    model_provider_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "agent.model_providers.provider_id",
            name="fk_agents_model_provider",
            ondelete="RESTRICT",
        ),
        index=True,
        comment="指定的工作区模型ID（关联 model_providers.provider_id 主键）",
    )
    is_enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        index=True,
        comment="是否启用",
    )
    created_by_user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        index=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )

    workspace: Mapped[WorkspaceRecord] = relationship()
    created_by_user: Mapped[UserRecord] = relationship(foreign_keys=[created_by_user_id])
    tool_bindings: Mapped[list[AgentToolRecord]] = relationship(
        back_populates="agent",
        cascade="all, delete-orphan",
    )
    skill_bindings: Mapped[list[AgentSkillRecord]] = relationship(
        back_populates="agent",
        cascade="all, delete-orphan",
    )
    mcp_bindings: Mapped[list[AgentMcpServerRecord]] = relationship(
        back_populates="agent",
        cascade="all, delete-orphan",
    )


class AgentToolRecord(Base):
    """Agent 与工具目录条目的绑定。"""

    __tablename__ = "agent_tools"
    __table_args__ = (
        UniqueConstraint("agent_id", "tool_id", name="uq_agent_tools_agent_tool"),
        {"schema": "agent", "comment": "Agent工具绑定表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="绑定ID")
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="CASCADE"),
        index=True,
        comment="Agent ID（关联 agents.id 主键）",
    )
    tool_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.tools.id", ondelete="RESTRICT"),
        index=True,
        comment="工具定义ID（关联 tools.id 主键）",
    )

    agent: Mapped[AgentRecord] = relationship(back_populates="tool_bindings")
    tool: Mapped[ToolRecord] = relationship()


class AgentSkillRecord(Base):
    """Agent 与 Skill 的绑定。"""

    __tablename__ = "agent_skills"
    __table_args__ = (
        UniqueConstraint("agent_id", "skill_id", name="uq_agent_skills_agent_skill"),
        {"schema": "agent", "comment": "Agent Skill绑定表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="绑定ID")
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="CASCADE"),
        index=True,
        comment="Agent ID（关联 agents.id 主键）",
    )
    skill_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.skills.id", ondelete="RESTRICT"),
        index=True,
        comment="Skill ID（关联 skills.id 主键）",
    )

    agent: Mapped[AgentRecord] = relationship(back_populates="skill_bindings")
    skill: Mapped[SkillRecord] = relationship()


class AgentMcpServerRecord(Base):
    """Agent 与 MCP server 的绑定，只能绑定本工作区已启用的共享 server。

    tool_names 是 MCP 原名白名单，NULL 表示该 server 的全部工具；空列表在 Service 层报错，
    库里再用 CHECK 兜底，避免「空等于全部」这种放权方向的歧义。
    """

    __tablename__ = "agent_mcp_servers"
    __table_args__ = (
        # 解除绑定是软删，重新绑定插新行，所以唯一性只约束有效行。
        Index(
            "uq_agent_mcp_servers_active_agent_server",
            "agent_id",
            "server_id",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        CheckConstraint(
            "tool_names IS NULL OR tool_names <> '[]'::jsonb",
            name="ck_agent_mcp_servers_tool_names",
        ),
        {"schema": "agent", "comment": "Agent MCP server绑定表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="绑定ID")
    agent_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="CASCADE"),
        index=True,
        comment="Agent ID（关联 agents.id 主键）",
    )
    server_id: Mapped[UUID] = mapped_column(
        ForeignKey("agent.mcp_servers.id", ondelete="CASCADE"),
        index=True,
        comment="MCP server ID（关联 mcp_servers.id 主键）",
    )
    tool_names: Mapped[list[str] | None] = mapped_column(
        MutableList.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="MCP 原名白名单，NULL 表示该 server 的全部工具，不允许空列表",
    )

    agent: Mapped[AgentRecord] = relationship(back_populates="mcp_bindings")
