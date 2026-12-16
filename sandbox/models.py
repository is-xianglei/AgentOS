"""会话沙箱的 ORM：沙箱绑定、命令账本与销毁 outbox（docs/sandbox-design.md 7.1 节）。"""

from datetime import datetime
from typing import Any, ClassVar
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Boolean,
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

from database.base import Base, sql_in

# 沙箱状态：同一行只在前四个之间流转，后三个是终态，之后再用时建新行。
SANDBOX_LIVE_STATES = ("creating", "active", "archiving", "archived")
SANDBOX_STATES = (*SANDBOX_LIVE_STATES, "lost", "failed", "released")
# 命令状态（harness.domain.sandbox.CommandState 的值）。
COMMAND_RUNNING_STATES = ("launching", "running")
COMMAND_STATES = (*COMMAND_RUNNING_STATES, "exited", "killed", "timed_out", "lost")
NOTICE_STATES = ("none", "pending", "consumed")
RELEASE_KINDS = ("destroy_sandbox", "delete_snapshot")


class SandboxRecord(Base):
    """一行对应一台沙箱的一生；一个会话同一时刻最多一行处于存活状态（部分唯一索引）。"""

    __tablename__ = "sandboxes"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        CheckConstraint(sql_in("state", SANDBOX_STATES), name="ck_sandboxes_state"),
        CheckConstraint(
            "(creation_token IS NULL) = (creation_deadline IS NULL)",
            name="ck_sandboxes_creation_claim",
        ),
        Index(
            "uq_sandboxes_live_session",
            "session_id",
            unique=True,
            postgresql_where=text(sql_in("state", SANDBOX_LIVE_STATES)),
        ),
        Index("ix_sandboxes_state_last_used", "state", "last_used_at"),
        {"schema": "runtime", "comment": "会话沙箱"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="沙箱记录ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="RESTRICT"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="RESTRICT"),
        index=True,
        comment="所属工作区ID（关联 workspaces.id 主键），配额按工作区统计",
    )
    user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="触发创建的用户ID（关联 users.id 主键）",
    )
    driver: Mapped[str] = mapped_column(String(32), comment="沙箱驱动: cube / host")
    state: Mapped[str] = mapped_column(
        String(16),
        comment="状态: creating / active / archiving / archived / lost / failed / released",
    )
    external_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, index=True, comment="驱动侧沙箱ID"
    )
    access_token: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        comment="数据面访问令牌: 限制公网访问时由沙箱平台在创建时签发,只在创建响应里出现",
    )
    snapshot_ref: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="归档快照ID"
    )
    template_ref: Mapped[str] = mapped_column(String(128), comment="所用模板")
    spec_hash: Mapped[str] = mapped_column(String(64), comment="规格指纹: 模板与出口策略的sha256")
    creation_token: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True), nullable=True, comment="当前创建者的令牌"
    )
    creation_deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="创建期限,过期后可被接管"
    )
    last_used_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="最近使用时间"
    )
    error: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="失败原因,不含敏感信息"
    )


class SandboxCommandRecord(Base):
    """沙箱里的一条命令；工具调用发起的命令 ID 由账本键推导（command_id_for）。"""

    __tablename__ = "sandbox_commands"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        CheckConstraint(sql_in("state", COMMAND_STATES), name="ck_sandbox_commands_state"),
        CheckConstraint(
            sql_in("notice_state", NOTICE_STATES), name="ck_sandbox_commands_notice_state"
        ),
        CheckConstraint(
            "(run_id IS NULL) = (caller_key IS NULL) AND (run_id IS NULL) = (tool_use_id IS NULL)",
            name="ck_sandbox_commands_ledger_key",
        ),
        Index(
            "ix_sandbox_commands_running_session",
            "session_id",
            postgresql_where=text(sql_in("state", COMMAND_RUNNING_STATES)),
        ),
        Index(
            "ix_sandbox_commands_watch",
            "watch_until",
            postgresql_where=text(sql_in("state", COMMAND_RUNNING_STATES)),
        ),
        Index(
            "ix_sandbox_commands_pending_notice",
            "session_id",
            "recipient",
            postgresql_where=text("notice_state = 'pending'"),
        ),
        {"schema": "runtime", "comment": "沙箱命令账本"},
    )

    id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True, comment="命令ID")
    sandbox_id: Mapped[int] = mapped_column(
        ForeignKey("runtime.sandboxes.id", ondelete="RESTRICT"),
        index=True,
        comment="所在沙箱记录ID（关联 sandboxes.id 主键）",
    )
    session_id: Mapped[int] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="RESTRICT"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="发起用户ID（关联 users.id 主键）",
    )
    run_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True), nullable=True,
        comment="发起调用的根运行ID（关联 session_turns.id 或 team_activations.id 主键）",
    )
    caller_key: Mapped[str | None] = mapped_column(
        String(160), nullable=True,
        comment="发起方标识 lead / subagent:<id> / teammate:<成员名>，其中 <id> 关联 subagent_runs.id 主键",
    )
    tool_use_id: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="模型侧工具调用ID"
    )
    command: Mapped[str] = mapped_column(Text, comment="命令文本(审计)")
    cwd: Mapped[str] = mapped_column(Text, comment="工作目录")
    run_as: Mapped[str] = mapped_column(String(32), comment="沙箱内运行身份")
    timeout_seconds: Mapped[int] = mapped_column(Integer, comment="执行期限(秒)")
    state: Mapped[str] = mapped_column(
        String(16),
        comment="状态: launching / running / exited / killed / timed_out / lost",
    )
    exit_code: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="退出码")
    stop_reason: Mapped[str | None] = mapped_column(
        String(32),
        nullable=True,
        comment="停止原因: output_limit / timeout / requested / turn_cancelled / sandbox_lost",
    )
    background: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="是否已转后台"
    )
    recipient: Mapped[str | None] = mapped_column(
        String(160), nullable=True, comment="完成通知的接收方: lead / teammate:{成员名},空表示不通知"
    )
    notice_state: Mapped[str] = mapped_column(
        String(16),
        default="none",
        server_default="none",
        comment="通知状态: none 无需通知 / pending 待认领 / consumed 已入史",
    )
    notice_turn_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True), nullable=True, comment="认领通知的回合ID（关联 session_turns.id 主键）"
    )
    stdout_tail: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="标准输出的有界尾部"
    )
    stderr_tail: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="标准错误的有界尾部"
    )
    omitted_bytes: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0"), comment="尾部之前省略的字节数"
    )
    stdout_offset: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0"), comment="标准输出已读到的字节游标"
    )
    stderr_offset: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default=text("0"), comment="标准错误已读到的字节游标"
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="开始时间"
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="结束时间"
    )
    watch_after: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        comment="看护进程最早接手的时间: 前台命令为等待窗口加宽限,转后台后为当下",
    )
    watch_owner: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="看护租约持有者"
    )
    watch_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="看护租约到期时间"
    )


class SandboxReleaseRecord(Base):
    """销毁 outbox：退避重试，直到驱动确认成功（不存在也算成功）。"""

    __tablename__ = "sandbox_releases"
    __table_args__: ClassVar[tuple[Any, ...]] = (
        CheckConstraint(sql_in("kind", RELEASE_KINDS), name="ck_sandbox_releases_kind"),
        Index(
            "ix_sandbox_releases_due",
            "next_attempt_at",
            postgresql_where=text("done_at IS NULL"),
        ),
        {"schema": "runtime", "comment": "沙箱销毁outbox"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="outbox记录ID")
    kind: Mapped[str] = mapped_column(
        String(32), comment="动作: destroy_sandbox 销毁沙箱 / delete_snapshot 删除快照"
    )
    sandbox_id: Mapped[int | None] = mapped_column(
        ForeignKey("runtime.sandboxes.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="来源沙箱记录ID（关联 sandboxes.id 主键）",
    )
    driver: Mapped[str] = mapped_column(String(32), comment="沙箱驱动")
    external_id: Mapped[str] = mapped_column(String(128), comment="驱动侧沙箱ID或快照ID")
    attempts: Mapped[int] = mapped_column(
        Integer, default=0, server_default=text("0"), comment="已尝试次数"
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="下次尝试时间"
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="最近一次失败原因")
    done_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="驱动确认完成的时间"
    )
