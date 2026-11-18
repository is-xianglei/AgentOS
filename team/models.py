from datetime import datetime
from typing import Any, ClassVar
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from core.runs import RUN_END_REASONS, RUN_PHASES
from database.base import Base, json_type, sql_in

# 成员状态：working 有待处理的工作（正在激活或等待认领），idle 空闲等消息，shutdown 已关停。
MEMBER_STATUSES = ("working", "idle", "shutdown")
# 激活状态：queued 待认领；running 执行中（租约过期的由调度器续跑）；completed 正常转空闲、关停或交给后继激活；
# failed 出错或执行尝试到上限；interrupted 第 5 步之前被中断的旧激活（此后不再产生）；needs_attention 结果未知、
# 需要人工处理（§6.1、§6.3）。
ACTIVATION_STATUSES = ("queued", "running", "completed", "failed", "interrupted", "needs_attention")
# 占写者槽的活跃状态：每成员至多一个，由部分唯一索引保证。
ACTIVATION_ACTIVE_STATUSES = ("queued", "running")
# lead 是主 Agent 在团队里的固定名字，没有成员记录。
LEAD_NAME = "lead"
# 子代理运行状态：running 执行中；succeeded / failed 已结束；interrupted 被根运行的终态或同一父调用的重新执行打断。
SUBAGENT_RUN_STATUSES = ("running", "succeeded", "failed", "interrupted")
SUBAGENT_RUN_STATUS_COMMENT = "运行状态: running / succeeded / failed / interrupted"


class TeamRecord(Base):
    __tablename__ = "teams"
    __table_args__: ClassVar[dict[str, str]] = {"comment": "会话团队"}

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="团队ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        unique=True,
        index=True,
        comment="所属会话ID(会话与团队 1:1)",
    )
    team_name: Mapped[str] = mapped_column(String(120), default="default", comment="团队名称")
    creator_type: Mapped[str] = mapped_column(
        String(16),
        comment="团队创建者类型: user 用户手动组建 / agent 大模型自行组建",
    )
    creator_id: Mapped[str | None] = mapped_column(
        String(120),
        nullable=True,
        comment="触发团队功能的人的唯一标识,仅用于展示不参与过滤",
    )


class TeamMemberRecord(Base):
    __tablename__ = "team_members"
    __table_args__ = (
        CheckConstraint(
            "status IN ('working', 'idle', 'shutdown')",
            name="ck_team_members_status",
        ),
        # 成员要么是内置类型队友（agent_type），要么是 Team 名单里的自建 Agent（agent_id），不能两者都有。
        CheckConstraint(
            "agent_id IS NULL OR agent_type IS NULL",
            name="ck_team_members_agent_source",
        ),
        {"comment": "会话团队成员"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="成员ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    team_id: Mapped[int | None] = mapped_column(
        ForeignKey("teams.id", ondelete="CASCADE"),
        nullable=True,
        index=True,
        comment="所属团队ID",
    )
    name: Mapped[str] = mapped_column(String(120), index=True, comment="成员名称")
    role: Mapped[str] = mapped_column(String(120), comment="成员角色")
    status: Mapped[str] = mapped_column(
        String(32),
        default="idle",
        index=True,
        comment="成员状态: working 有待处理的工作 / idle 空闲等消息 / shutdown 已关停",
    )
    agent_type: Mapped[str | None] = mapped_column(
        String(120),
        nullable=True,
        comment="成员对应的子代理类型",
    )
    agent_id: Mapped[int | None] = mapped_column(
        ForeignKey("agents.id", ondelete="SET NULL", name="fk_team_members_agent_id_agents"),
        nullable=True,
        index=True,
        comment="Team名单成员对应的自建Agent ID，内置类型队友为空",
    )
    prompt: Mapped[str | None] = mapped_column(Text, nullable=True, comment="成员初始任务提示")
    # 第 5 步起不再读写：历史在 team_member_messages（§10.1），本列在第 12 步删除。
    history: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="成员对话历史 JSON,用于跨请求恢复",
    )
    activation_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        # 与 team_activations.member_id 互相引用，建表时外键须延后创建。
        ForeignKey(
            "team_activations.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_team_members_activation_id_team_activations",
        ),
        nullable=True,
        comment="最近一次激活ID,该激活 running 且租约有效时成员不能再被认领",
    )
    # 只为团队接口展示最近一次激活；当前激活由写者槽唯一确定，本列在第 12 步删除（§6.1）。
    autonomous_cycles: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        comment="自上次收到 lead 消息以来完成的工作周期数,达到上限后只转空闲不再续跑",
    )


class TeamMessageRecord(Base):
    __tablename__ = "team_messages"
    __table_args__ = (
        # 收件只扫未读，部分索引不随已读历史增长。
        Index(
            "ix_team_messages_unread",
            "session_id",
            "recipient",
            postgresql_where=text("read_at IS NULL"),
        ),
        {"comment": "会话团队消息"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="消息ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    sender: Mapped[str] = mapped_column(String(120), index=True, comment="发送方")
    recipient: Mapped[str] = mapped_column(String(120), index=True, comment="接收方")
    message_type: Mapped[str] = mapped_column(
        String(64),
        default="message",
        comment=(
            "消息类型: message / broadcast / shutdown_request / shutdown_response / "
            "plan_approval_response / idle_notification"
        ),
    )
    content: Mapped[str] = mapped_column(Text, comment="消息内容")
    request_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey(
            "team_requests.id",
            ondelete="SET NULL",
            name="fk_team_messages_request_id_team_requests",
        ),
        nullable=True,
        comment="关联的协议请求ID,仅关停请求与回应填写",
    )
    read_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="读取时间",
    )


class TeamActivationRecord(Base):
    """队友的一次激活：相当于队友的回合，租约、事件流与收尾复用后台执行包装层。"""

    __tablename__ = "team_activations"
    __table_args__ = (
        CheckConstraint(sql_in("status", ACTIVATION_STATUSES), name="ck_team_activations_status"),
        CheckConstraint(
            f"phase IS NULL OR {sql_in('phase', RUN_PHASES)}",
            name="ck_team_activations_phase",
        ),
        CheckConstraint(
            f"end_reason IS NULL OR {sql_in('end_reason', RUN_END_REASONS)}",
            name="ck_team_activations_end_reason",
        ),
        # 孤儿回收只扫持有租约的行。
        Index(
            "ix_team_activations_lease_expires_at",
            "lease_expires_at",
            postgresql_where=text("lease_owner IS NOT NULL"),
        ),
        # 写者槽：每成员至多一个活跃激活（§6.1）。
        Index(
            "uq_team_activations_active_member",
            "member_id",
            unique=True,
            postgresql_where=text(
                f"{sql_in('status', ACTIVATION_ACTIVE_STATUSES)} AND is_deleted = false"
            ),
        ),
        # 调度器按创建先后认领待执行的激活（§9）。
        Index(
            "ix_team_activations_queued",
            "created_at",
            postgresql_where=text("status = 'queued'"),
        ),
        {"comment": "团队成员激活记录"},
    )

    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, default=uuid4, comment="激活ID"
    )
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    member_id: Mapped[int] = mapped_column(
        ForeignKey("team_members.id", ondelete="CASCADE"),
        index=True,
        comment="被激活的成员ID",
    )
    status: Mapped[str] = mapped_column(
        String(32),
        default="running",
        comment="激活状态: queued / running / completed / failed / interrupted / needs_attention",
    )
    lease_owner: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        comment="执行租约持有者(进程实例ID加执行ID),为空表示没有执行中的任务",
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="执行租约到期时间,心跳续约,过期后可被回收",
    )
    last_event_offset: Mapped[int] = mapped_column(
        BigInteger,
        default=0,
        server_default=text("0"),
        comment="已分配的最大事件offset",
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="激活结束时间",
    )
    error_message: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="激活失败原因",
    )
    # 执行阶段、尝试次数与终态原因，与 session_turns 同形（§6.1、§6.2）。
    phase: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment=(
            "执行阶段: queued / preparing / model / tools / finalizing / awaiting_interaction,"
            "空表示阶段记录上线前的激活"
        ),
    )
    attempt: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        comment="执行尝试次数,每次认领执行加一,到上限转 failed",
    )
    end_reason: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment=(
            "终态原因: completed / user_cancelled / interaction_cancelled / failed / crash_loop / "
            "needs_attention,未结束或阶段记录上线前为空"
        ),
    )


class TeamMemberMessageRecord(Base):
    """队友对话历史的一条消息，与 session_messages 同构（§10.1）；按 (member_id, id) 顺序读出即历史。

    第 5 步起是队友历史的唯一来源：激活的每一步追加一行（轮次边界的收件与任务、assistant、工具结果）。
    """

    __tablename__ = "team_member_messages"
    __table_args__ = (
        Index("ix_team_member_messages_member_id_id", "member_id", "id"),
        {"comment": "团队成员对话历史消息"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="消息ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    member_id: Mapped[int] = mapped_column(
        ForeignKey("team_members.id", ondelete="CASCADE"),
        comment="所属成员ID",
    )
    activation_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        ForeignKey("team_activations.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="写入该消息的激活ID,迁移回填的历史为空",
    )
    role: Mapped[str] = mapped_column(String(32), comment="消息角色")
    content: Mapped[Any] = mapped_column(
        json_type(),
        comment="消息内容,中立形状,与 session_messages.content 同构",
    )
    stream_offset: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        comment="写入时事件流已折叠到的offset(落库水位),空表示写入时未记录",
    )
    token_estimate: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        comment="预估token数",
    )
    # 成本归因元数据：仅 LLM 产出的 assistant 消息填写，与 session_messages 一致。
    provider: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment="产出该消息的LLM提供商标识（anthropic/openai），非模型产出或未记录时为空",
    )
    model: Mapped[str | None] = mapped_column(
        String(120),
        nullable=True,
        comment="本次调用实际生效的模型ID，非模型产出或未记录时为空",
    )


class TeamRequestRecord(Base):
    """团队协议请求：关停握手，状态持久化，回应按 request_id 关联。"""

    __tablename__ = "team_requests"
    __table_args__ = (
        CheckConstraint("kind IN ('shutdown')", name="ck_team_requests_kind"),
        CheckConstraint(
            "status IN ('pending', 'approved', 'rejected')",
            name="ck_team_requests_status",
        ),
        {"comment": "团队协议请求"},
    )

    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, default=uuid4, comment="请求ID"
    )
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    kind: Mapped[str] = mapped_column(String(32), comment="请求类型: shutdown")
    requester: Mapped[str] = mapped_column(String(120), comment="发起方")
    target: Mapped[str] = mapped_column(String(120), index=True, comment="目标成员")
    status: Mapped[str] = mapped_column(
        String(16),
        default="pending",
        comment="请求状态: pending / approved / rejected",
    )
    reason: Mapped[str | None] = mapped_column(Text, nullable=True, comment="请求附言")
    response: Mapped[str | None] = mapped_column(Text, nullable=True, comment="回应附言")
    responded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="回应时间",
    )


class SubAgentRunRecord(Base):
    """一次性子代理与 Workflow 成员的运行记录（docs/short-transaction-design.md §13.1）。

    run_id、caller_key、tool_use_id 指回父调用：Agent 工具是父回合账本里的那次调用，Workflow 成员是回合编排的
    成员步骤（caller_key=workflow，tool_use_id=member:{agent_id}）；续跑时据此对账（§7.2）。同一父调用至多一条
    running 记录：重新执行先把上一次尝试留下的 running 改 interrupted 再建新记录。
    """

    __tablename__ = "subagent_runs"
    __table_args__ = (
        CheckConstraint(sql_in("status", SUBAGENT_RUN_STATUSES), name="ck_subagent_runs_status"),
        CheckConstraint(
            "(run_id IS NULL AND caller_key IS NULL AND tool_use_id IS NULL) OR "
            "(run_id IS NOT NULL AND caller_key IS NOT NULL AND tool_use_id IS NOT NULL)",
            name="ck_subagent_runs_parent_key",
        ),
        Index("ix_subagent_runs_parent", "run_id", "caller_key", "tool_use_id"),
        Index(
            "uq_subagent_runs_parent_running",
            "run_id",
            "caller_key",
            "tool_use_id",
            unique=True,
            postgresql_where=text(
                "status = 'running' AND run_id IS NOT NULL AND is_deleted = false"
            ),
        ),
        {"comment": "子代理运行记录"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="运行ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID",
    )
    member_name: Mapped[str] = mapped_column(String(120), index=True, comment="成员名称")
    agent_id: Mapped[int | None] = mapped_column(
        ForeignKey("agents.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="成员对应的Agent ID，仅Workflow成员填写，内置子代理与团队成员为空",
    )
    status: Mapped[str] = mapped_column(
        String(32), default="running", index=True, comment=SUBAGENT_RUN_STATUS_COMMENT
    )
    prompt: Mapped[str] = mapped_column(Text, comment="任务提示")
    report: Mapped[str | None] = mapped_column(Text, nullable=True, comment="运行报告")
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True, comment="错误信息")
    run_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
        comment="根运行ID(lead / Workflow 回合),子运行沿用它的围栏;空表示第 9 步之前的记录",
    )
    caller_key: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        comment="父调用的发起方: lead / workflow 等,与 tool_calls.caller_key 同义",
    )
    tool_use_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="父调用ID: Agent 工具的 tool_use id,Workflow 成员为 member:{agent_id}",
    )
    stream_offset: Mapped[int | None] = mapped_column(
        BigInteger,
        nullable=True,
        comment="结束时事件流已折叠到的offset(续跑水位),空表示未结束或未记录",
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        comment="开始时间",
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
        comment="结束时间",
    )
