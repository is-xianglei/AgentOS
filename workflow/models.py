from __future__ import annotations

from enum import Enum
from typing import TYPE_CHECKING

from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    BigInteger,
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database.base import Base, json_type, sql_in

if TYPE_CHECKING:
    from agent.models import AgentRecord
    from user.models import UserRecord
    from workspace.models import WorkspaceRecord


class WorkflowMode(str, Enum):
    """内置编排模式；差异全部落在运行时编排器，关联表不区分成员角色。"""

    SEQUENTIAL = "sequential"
    PARALLEL = "parallel"
    LLM_ROUTING = "llm_routing"


class WorkflowRecord(Base):
    """工作区内可复用的 Workflow 定义。"""

    __tablename__ = "workflows"
    __table_args__ = (
        Index(
            "uq_workflows_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index("ix_workflows_workspace_enabled", "workspace_id", "is_enabled"),
        {"schema": "agent", "comment": "Workflow编排定义表"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="Workflow ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(128), comment="Workflow名称")
    description: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="Workflow用途说明",
    )
    mode: Mapped[str] = mapped_column(
        String(32),
        comment="编排模式: sequential/parallel/llm_routing",
    )
    is_enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        index=True,
        comment="是否启用，停用后拒绝运行",
    )
    created_by_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        index=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )

    workspace: Mapped[WorkspaceRecord] = relationship()
    created_by_user: Mapped[UserRecord] = relationship(foreign_keys=[created_by_user_id])
    # 成员按 (sort_order, agent_id) 复合升序，sort_order 相同时次序仍稳定。
    agents: Mapped[list[WorkflowAgentRecord]] = relationship(
        back_populates="workflow",
        cascade="all, delete-orphan",
        order_by=lambda: (WorkflowAgentRecord.sort_order, WorkflowAgentRecord.agent_id),
    )


class WorkflowAgentRecord(Base):
    """Workflow 与成员 Agent 的绑定，仅携带执行/展示序。"""

    __tablename__ = "workflow_agents"
    __table_args__ = (
        UniqueConstraint("workflow_id", "agent_id", name="uq_workflow_agents_workflow_agent"),
        {"schema": "agent", "comment": "Workflow成员Agent绑定表"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="绑定ID")
    workflow_id: Mapped[int] = mapped_column(
        ForeignKey("agent.workflows.id", ondelete="CASCADE"),
        index=True,
        comment="Workflow ID（关联 workflows.id 主键）",
    )
    agent_id: Mapped[int] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="RESTRICT"),
        index=True,
        comment="成员Agent ID（关联 agents.id 主键）",
    )
    sort_order: Mapped[int] = mapped_column(
        Integer,
        default=0,
        comment="执行/展示顺序，越小越靠前",
    )

    workflow: Mapped[WorkflowRecord] = relationship(back_populates="agents")
    agent: Mapped[AgentRecord] = relationship()


class WorkflowTurnRecord(Base):
    """Workflow 回合的编排状态：冻结的成员计划、已落库的路由决策与汇总输入。

    一个回合一行，在执行体开头冻结计划时建出；成员的结果在 subagent_runs（父调用是本回合的成员步骤），
    这里不重复存。续跑按冻结的计划与已落库的决策继续，不重新读 Workflow 定义、不重新路由。
    """

    __tablename__ = "workflow_turns"
    __table_args__ = (
        CheckConstraint(
            sql_in("mode", tuple(mode.value for mode in WorkflowMode)),
            name="ck_workflow_turns_mode",
        ),
        {"schema": "runtime", "comment": "Workflow回合的编排状态"},
    )

    turn_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("runtime.session_turns.id", ondelete="CASCADE"),
        primary_key=True,
        comment="所属Workflow回合ID（关联 session_turns.id 主键）",
    )
    session_id: Mapped[int] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    workflow_id: Mapped[int | None] = mapped_column(
        ForeignKey("agent.workflows.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="冻结计划时的 Workflow ID（关联 workflows.id 主键），Workflow 被物理删除后为空",
    )
    mode: Mapped[str] = mapped_column(
        String(32),
        comment="冻结的编排模式: sequential/parallel/llm_routing",
    )
    members: Mapped[list[Any]] = mapped_column(
        json_type(),
        comment="按执行顺序冻结的成员计划，成员的 agent_id 关联 agents.id 主键",
    )
    routed_agent_id: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="智能路由已选中的成员Agent ID（关联 agents.id 主键），空表示尚未决策或当前为其他模式",
    )
    merge_agent_ids: Mapped[list[Any] | None] = mapped_column(
        json_type(none_as_null=True),
        nullable=True,
        comment="参与并行汇总的成员Agent ID列表（关联 agents.id 主键），空表示尚未进入汇总",
    )
    stream_offset: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        comment="最近一次编排步骤落库时事件流已折叠到的offset（续跑水位）",
    )
