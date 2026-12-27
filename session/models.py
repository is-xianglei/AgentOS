from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column, relationship

from core.runs import RUN_END_REASONS, RUN_PHASES
from database.base import Base, UUIDPrimaryKey, WriteSequence, json_type, sql_in

if TYPE_CHECKING:
    from agent.models import AgentRecord
    from team_definition.models import TeamDefinitionRecord
    from user.models import UserRecord
    from workflow.models import WorkflowRecord
    from workspace.models import WorkspaceRecord

# 轮次状态：queued 待启动；
# needs_attention 是结果未知、需要人工处理的终态。
TURN_STATUSES = (
    "queued",
    "running",
    "awaiting_interaction",
    "completed",
    "failed",
    "interrupted",
    "needs_attention",
)
# 占写者槽的活跃状态：每会话至多一个，由部分唯一索引保证。
TURN_ACTIVE_STATUSES = ("queued", "running", "awaiting_interaction")
# 会话表只存生命周期；接口的运行态 status 由最近的回合派生。
SESSION_LIFECYCLES = ("active", "archived")
# 会话上下文的生命周期：同一会话同一时间只有一个 active，其余挂起或关闭。
CONTEXT_STATUSES = ("active", "suspended", "closed")
APPLICATION_TARGET_KIND = "application_version"
APPLICATION_DEVELOPMENT_KIND = "application_development"
APPLICATION_RUNTIME_KIND = "application_runtime"
DEFAULT_SESSION_TITLE = "新会话"


class SessionRecord(Base):
    __tablename__ = "sessions"
    __table_args__ = (
        Index("ix_sessions_shared_with_gin", "shared_with", postgresql_using="gin"),
        Index(
            "ix_sessions_shared_with_departments_gin",
            "shared_with_departments",
            postgresql_using="gin",
        ),
        Index(
            "ix_sessions_shared_with_groups_gin",
            "shared_with_groups",
            postgresql_using="gin",
        ),
        # 默认 Team 由系统主 Agent 带队，三个默认对象字段互斥。
        CheckConstraint(
            "team_definition_id IS NULL OR (agent_id IS NULL AND workflow_id IS NULL)",
            name="ck_sessions_team_definition_exclusive",
        ),
        CheckConstraint(sql_in("lifecycle", SESSION_LIFECYCLES), name="ck_sessions_lifecycle"),
        {"schema": "runtime", "comment": "会话主记录"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="会话ID")
    title: Mapped[str] = mapped_column(String(200), default=DEFAULT_SESSION_TITLE, comment="会话标题")
    lifecycle: Mapped[str] = mapped_column(
        String(16),
        default="active",
        server_default="active",
        comment="生命周期: active 使用中 / archived 已归档;运行态由最近的回合派生,不存",
    )
    model_name: Mapped[str | None] = mapped_column(String(120), nullable=True, comment="模型名称")
    model_provider_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("agent.model_providers.provider_id", ondelete="SET NULL"),
        nullable=True,
        comment="本会话指定的模型供应商ID（关联 model_providers.provider_id 主键）",
    )
    thinking_effort: Mapped[str] = mapped_column(String(20), default="fast", comment="思考强度")
    system_prompt: Mapped[str | None] = mapped_column(Text, nullable=True, comment="系统提示词")
    extra: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="扩展信息",
    )
    last_active_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        comment="最后活跃时间",
    )

    # 会话归属及当前默认执行对象。三个对象字段都为空时使用系统默认 Agent。
    user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
        comment="创建用户ID（关联 users.id 主键）",
    )
    workspace_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    agent_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="会话默认自建 Agent ID（关联 agents.id 主键）",
    )
    workflow_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("agent.workflows.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="会话默认 Workflow ID（关联 workflows.id 主键）",
    )
    team_definition_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "agent.team_definitions.id",
            ondelete="SET NULL",
            name="fk_sessions_team_definition_id_team_definitions",
        ),
        nullable=True,
        index=True,
        comment="会话默认 Team 定义ID（关联 team_definitions.id 主键），选用时保存成员名单快照",
    )

    # 共享范围：只授予读取权，写操作仍只允许创建者
    visibility: Mapped[str] = mapped_column(
        String(32),
        default="private",
        index=True,
        comment="可见性: private/workspace/public",
    )
    shared_with: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="共享用户ID列表（关联 users.id 主键）",
    )
    shared_with_departments: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="共享部门ID列表（关联 departments.id 主键，访问时动态包含子部门）",
    )
    shared_with_groups: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="共享群组ID列表（关联 groups.id 主键）",
    )

    messages: Mapped[list[SessionMessage]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
    )
    snapshots: Mapped[list[SessionSnapshot]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
    )
    turns: Mapped[list[SessionTurnRecord]] = relationship(
        back_populates="session",
        cascade="all, delete-orphan",
    )

    # 归属对象的 relationship，外键列见上方
    user: Mapped[UserRecord | None] = relationship(
        "UserRecord", foreign_keys=[user_id], back_populates="sessions"
    )
    workspace: Mapped[WorkspaceRecord | None] = relationship(
        "WorkspaceRecord", foreign_keys=[workspace_id], back_populates="sessions"
    )
    agent: Mapped[AgentRecord | None] = relationship(
        "AgentRecord",
        foreign_keys=[agent_id],
    )
    workflow: Mapped[WorkflowRecord | None] = relationship(
        "WorkflowRecord",
        foreign_keys=[workflow_id],
    )
    team_definition: Mapped[TeamDefinitionRecord | None] = relationship(
        "TeamDefinitionRecord",
        foreign_keys=[team_definition_id],
    )


class SessionContextRecord(Base):
    """会话上下文：会话当前在哪个领域、围绕哪个目标工作（docs/ontology-exploration-design.html）。

    同一会话同一时间只有一个 active，由部分唯一索引保证；旧的转 suspended 保留画布与未决问题。
    state 存该领域的小工作态（本体探索画布、canvas_version、目标摘要等），全员按 kind 注册表解释。
    """

    __tablename__ = "session_contexts"
    __table_args__ = (
        # 每会话一个活跃上下文：并行工作靠多会话，不靠一个会话塞多个上下文。
        Index(
            "uq_session_contexts_active_session",
            "session_id",
            unique=True,
            postgresql_where=text("status = 'active' AND is_deleted = false"),
        ),
        CheckConstraint(sql_in("status", CONTEXT_STATUSES), name="ck_session_contexts_status"),
        {"schema": "runtime", "comment": "会话上下文：会话当前在哪个领域、哪个目标上工作"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="上下文ID")
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    kind: Mapped[str] = mapped_column(
        String(64), comment="上下文类型，如 ontology_exploration / pipeline_steward"
    )
    target_kind: Mapped[str] = mapped_column(
        String(64), comment="目标类型，如 ontology_draft_version"
    )
    target_id: Mapped[UUID | None] = mapped_column(
        nullable=True,
        index=True,
        comment=(
            "目标ID，ontology_draft_version 关联 ontology_versions.id 主键，"
            "application_version 关联 application_versions.id 主键"
        ),
    )
    state: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="该领域的小工作态：画布、canvas_version、目标摘要等",
    )
    state_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default=text("1"), comment="state 的结构版本，用于迁移"
    )
    revision: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0"), comment="state 的乐观锁版本，每次写入加 1"
    )
    status: Mapped[str] = mapped_column(
        String(16),
        default="active",
        server_default="active",
        index=True,
        comment="状态: active 当前使用 / suspended 已挂起 / closed 已关闭",
    )
    created_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="创建该上下文的用户ID（关联 users.id 主键）",
    )


class SessionMessage(Base):
    __tablename__ = "session_messages"
    __table_args__ = (
        Index("ix_session_messages_session_sequence", "session_id", "sequence"),
        {"schema": "runtime", "comment": "会话上下文消息"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="消息ID")
    sequence: Mapped[WriteSequence] = mapped_column(comment="表内写入序号，用于按序回放")
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    turn_id: Mapped[UUID | None] = mapped_column(
        # 轮次也引用起止消息，沿用迁移中后建的反向外键，避免元数据排序成环。
        ForeignKey(
            "runtime.session_turns.id",
            ondelete="SET NULL",
            name="fk_session_messages_turn_id",
            use_alter=True,
        ),
        nullable=True,
        index=True,
        comment="所属交互轮次ID（关联 session_turns.id 主键），历史消息可为空",
    )
    role: Mapped[str] = mapped_column(String(32), index=True, comment="消息角色")
    content: Mapped[Any] = mapped_column(
        json_type(),
        comment="消息内容，附件块的 artifact_id 关联 artifacts.id 主键",
    )
    token_estimate: Mapped[int] = mapped_column(Integer, default=0, comment="预估token数")
    # 成本归因元数据：仅 LLM 产出的 assistant 消息填写，user/tool 消息必须留空。
    provider: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment="产出该消息的LLM提供商标识（anthropic/openai），非模型产出的消息为空",
    )
    model: Mapped[str | None] = mapped_column(
        String(120),
        nullable=True,
        comment="本次调用实际生效的模型ID，非模型产出的消息为空",
    )
    stream_offset: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        comment="写入时事件流已折叠到的offset（落库水位）",
    )
    session: Mapped[SessionRecord] = relationship(back_populates="messages")
    turn: Mapped[SessionTurnRecord | None] = relationship(
        back_populates="messages",
        foreign_keys=[turn_id],
    )


class SessionTurnRecord(Base):
    __tablename__ = "session_turns"
    __table_args__ = (
        UniqueConstraint("predecessor_id", name="uq_session_turns_predecessor"),
        UniqueConstraint(
            "memory_context_id",
            name="uq_session_turns_memory_context_id",
        ),
        CheckConstraint(sql_in("status", TURN_STATUSES), name="ck_session_turns_status"),
        CheckConstraint(
            f"phase IS NULL OR {sql_in('phase', RUN_PHASES)}",
            name="ck_session_turns_phase",
        ),
        CheckConstraint(
            f"end_reason IS NULL OR {sql_in('end_reason', RUN_END_REASONS)}",
            name="ck_session_turns_end_reason",
        ),
        CheckConstraint(
            "(status = 'completed' AND completed_message_id IS NOT NULL "
            "AND completed_at IS NOT NULL) OR "
            "(status <> 'completed' AND completed_message_id IS NULL "
            "AND completed_at IS NULL)",
            name="ck_session_turns_completion",
        ),
        CheckConstraint("origin IN ('user', 'team')", name="ck_session_turns_origin"),
        # 写者槽：每会话至多一个活跃轮次，单写者由约束保证而不是靠锁会话行（§6.1）。
        Index(
            "uq_session_turns_active_session",
            "session_id",
            unique=True,
            postgresql_where=text(
                f"{sql_in('status', TURN_ACTIVE_STATUSES)} AND is_deleted = false"
            ),
        ),
        # 轮次按数据库分配的顺序取最近一条，身份 ID 不承担顺序语义。
        Index("ix_session_turns_session_latest", "session_id", "sequence"),
        {"schema": "runtime", "comment": "Agent交互轮次记录"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="轮次ID")
    sequence: Mapped[WriteSequence] = mapped_column(comment="表内写入序号，用于按序回放")
    predecessor_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "runtime.session_turns.id",
            ondelete="SET NULL",
            name="fk_session_turns_predecessor",
        ),
        nullable=True,
        comment="前驱ID（关联 session_turns.id 主键），同一前驱至多创建一个后继",
    )
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        index=True,
        comment="发起用户ID（关联 users.id 主键）",
    )
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        index=True,
        comment="可信工作区ID（关联 workspaces.id 主键）",
    )
    context_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("runtime.session_contexts.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="运行时的会话上下文ID（关联 session_contexts.id 主键），历史回合在切换后仍指向旧上下文",
    )
    execution_target: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment=(
            "回合执行快照，空为系统默认。id 按 type 关联 agent 的 agents.id、"
            "team 的 team_definitions.id 或 workflow 的 workflows.id，"
            "团队 members 中的 agent_id 关联 agents.id"
        ),
    )
    collaboration: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment=(
            "本轮协作计划与交付回执，members.agent_id 关联 agents.id，"
            "members.assignment_id 为本轮任务标识，build_id 关联 application_builds.id"
        ),
    )
    status: Mapped[str] = mapped_column(
        String(32),
        default="running",
        index=True,
        comment="轮次状态",
    )
    origin: Mapped[str] = mapped_column(
        String(16),
        default="user",
        server_default="user",
        comment="轮次来源: user 用户发言 / team 队友消息自动触发",
    )
    started_message_id: Mapped[UUID] = mapped_column(
        ForeignKey(
            "runtime.session_messages.id",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        unique=True,
        comment="启动轮次的原始用户消息ID（关联 session_messages.id 主键）",
    )
    completed_message_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "runtime.session_messages.id",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        nullable=True,
        unique=True,
        comment="成功完成轮次的最终助手消息ID（关联 session_messages.id 主键）",
    )
    memory_context_id: Mapped[UUID | None] = mapped_column(
        # 先定义轮次及依赖它的记忆快照，再建立轮次到快照的反向引用。
        ForeignKey(
            "runtime.turn_memory_contexts.id",
            ondelete="SET NULL",
            name="fk_session_turns_memory_context_id",
            use_alter=True,
        ),
        nullable=True,
        comment="冻结的Memory上下文ID（关联 turn_memory_contexts.id 主键）",
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        comment="轮次开始处理时间",
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="轮次成功完成时间",
    )
    # 保存当前阶段，等待人工交互时用来区分新回合与已批准后的恢复。
    phase: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment=(
            "执行阶段: queued / preparing / model / tools / finalizing / awaiting_interaction,"
            "空表示阶段记录上线前的轮次"
        ),
    )
    end_reason: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment=(
            "终态原因: completed / user_cancelled / interaction_cancelled / failed / "
            "needs_attention,未结束或阶段记录上线前为空"
        ),
    )
    last_event_offset: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        comment="已分配的最大事件offset，跨多次执行连续递增、不复用",
    )
    context_usage: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="主 Agent 最近一次成功调用的窗口用量或手动压缩后的预览及压缩标记",
    )

    session: Mapped[SessionRecord] = relationship(back_populates="turns")
    messages: Mapped[list[SessionMessage]] = relationship(
        back_populates="turn",
        foreign_keys=[SessionMessage.turn_id],
    )


class SessionSnapshot(Base):
    __tablename__ = "session_snapshots"
    __table_args__ = (
        Index("ix_session_snapshots_session_sequence", "session_id", "sequence"),
        {"schema": "runtime", "comment": "会话压缩快照"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="快照ID")
    sequence: Mapped[WriteSequence] = mapped_column(comment="表内写入序号，用于按序回放")
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    through_message_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "runtime.session_messages.id",
            ondelete="RESTRICT",
            deferrable=True,
            initially="DEFERRED",
        ),
        nullable=True,
        index=True,
        comment="快照覆盖到的消息ID（关联 session_messages.id 主键），旧快照为空时视为无效",
    )
    snapshot_type: Mapped[str] = mapped_column(String(64), default="compact", comment="快照类型")
    messages: Mapped[list[Any]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="压缩后消息，附件块的 artifact_id 关联 artifacts.id 主键",
    )
    summary: Mapped[str] = mapped_column(Text, comment="压缩摘要")

    session: Mapped[SessionRecord] = relationship(back_populates="snapshots")


# 客户端发言ID的唯一索引：撞上它的插入是同一条发言的重复提交（session/service.py 按约束名识别）。
CLIENT_INPUT_INDEX = "uq_session_inputs_client_input"
CLIENT_INPUT_ID_MAX_LENGTH = 64


class SessionInputRecord(Base):
    """运行中追加给 lead 的用户发言：在轮次边界认领即入史，认领后记下入史的轮次与消息（§8.1、§8.2）。"""

    __tablename__ = "session_inputs"
    __table_args__ = (
        # 认领只扫未消费的输入，部分索引不随已入史的输入增长。
        Index(
            "ix_session_inputs_pending",
            "session_id",
            "sequence",
            postgresql_where=text("consumed_at IS NULL"),
        ),
        # 客户端发言ID是幂等键，范围是发起用户（新会话的请求还没有会话ID）；已软删除的行仍占着它，重复提交不会重新执行。
        Index(
            CLIENT_INPUT_INDEX,
            "user_id",
            "client_input_id",
            unique=True,
            postgresql_where=text("client_input_id IS NOT NULL"),
        ),
        {"schema": "runtime", "comment": "会话待消费输入"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="输入ID")
    sequence: Mapped[WriteSequence] = mapped_column(comment="表内写入序号，用于按序回放")
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"),
        index=True,
        comment="发言用户ID（关联 users.id 主键）",
    )
    content: Mapped[str] = mapped_column(Text, comment="发言原文")
    execution_target: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment=(
            "发言执行快照，空为系统默认。id 和 default.id 按 type 关联 agent 的 agents.id、"
            "team 的 team_definitions.id 或 workflow 的 workflows.id，"
            "团队 members 中的 agent_id 关联 agents.id"
        ),
    )
    application_context: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment=(
            "发言时的应用页面快照，application_version_id 关联 application_versions.id 主键，"
            "build_id 关联 application_builds.id 主键，selected 中 ontology_id 关联 ontologies.id 主键"
        ),
    )
    artifact_ids: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="随发言提交的附件ID列表（关联 artifacts.id 主键）",
    )
    client_input_id: Mapped[str | None] = mapped_column(
        String(CLIENT_INPUT_ID_MAX_LENGTH),
        nullable=True,
        comment="客户端生成的发言ID(幂等键,同一发起用户内唯一),空表示客户端没有提供",
    )
    # 提交发言时 UserPromptSubmit hook 执行一次的结果（§8.1）：组装模型请求时追加在入史的消息之后，不改写原文。
    additional_context: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="UserPromptSubmit hook 给出的附加上下文,只进模型请求不改写原文,空表示没有",
    )
    consumed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="认领入史时间,空表示待消费",
    )
    consumed_turn_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("runtime.session_turns.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="认领该输入的轮次ID（关联 session_turns.id 主键）",
    )
    consumed_message_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("runtime.session_messages.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="认领后写入历史的消息ID（关联 session_messages.id 主键）",
    )
