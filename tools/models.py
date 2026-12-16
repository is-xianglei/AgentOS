from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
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
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, json_type


class ToolRecord(Base):
    __tablename__ = "tools"
    __table_args__ = {"schema": "agent", "comment": "内置工具目录"}

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="工具ID")
    tool_key: Mapped[str] = mapped_column(
        String(120),
        unique=True,
        index=True,
        comment="工具稳定标识",
    )
    name: Mapped[str] = mapped_column(String(120), comment="工具名称")
    description: Mapped[str] = mapped_column(Text, comment="工具描述")
    tool_type: Mapped[str] = mapped_column(
        String(32),
        default="builtin",
        index=True,
        comment="工具类型，MVP仅支持builtin",
    )
    runtime_name: Mapped[str] = mapped_column(
        String(120),
        unique=True,
        index=True,
        comment="代码注册表名称",
    )
    input_schema: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="工具输入JSON Schema",
    )
    implementation_config: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="工具实现配置，内置工具为空",
    )
    is_system: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        comment="是否系统内置工具",
    )
    is_enabled: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        index=True,
        comment="是否启用",
    )


class ToolCallRecord(Base):
    """工具调用记录，兼作工具效果账本。

    账本键 (run_id, caller_key, tool_use_id) 三者同时有值或同时为空；有值时唯一，同一 tool_use 至多一条记录。
    """

    __tablename__ = "tool_calls"
    __table_args__ = (
        CheckConstraint(
            "(run_id IS NULL) = (caller_key IS NULL) AND (run_id IS NULL) = (tool_use_id IS NULL)",
            name="ck_tool_calls_ledger_key",
        ),
        CheckConstraint(
            "replay IS NULL OR replay IN ('safe', 'reconcile', 'never')",
            name="ck_tool_calls_replay",
        ),
        Index(
            "uq_tool_calls_run_caller_tool_use",
            "run_id",
            "caller_key",
            "tool_use_id",
            unique=True,
            postgresql_where=text(
                "run_id IS NOT NULL AND caller_key IS NOT NULL AND tool_use_id IS NOT NULL"
            ),
        ),
        {"schema": "runtime", "comment": "工具调用记录"},
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, comment="工具调用ID")
    session_id: Mapped[int] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话ID（关联 sessions.id 主键）",
    )
    message_id: Mapped[int | None] = mapped_column(
        ForeignKey("runtime.session_messages.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="关联消息ID（关联 session_messages.id 主键）",
    )
    tool_id: Mapped[int | None] = mapped_column(
        ForeignKey("agent.tools.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="调用的工具ID（关联 tools.id 主键）",
    )
    agent_id: Mapped[int | None] = mapped_column(
        ForeignKey("agent.agents.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="发起调用的Agent ID（关联 agents.id 主键）",
    )
    tool_name: Mapped[str] = mapped_column(String(120), index=True, comment="工具名称")
    source: Mapped[str | None] = mapped_column(
        String(64),
        nullable=True,
        index=True,
        comment="工具来源，NULL为内置工具，MCP工具为mcp:{server_key}",
    )
    input_args: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="输入参数",
    )
    output_data: Mapped[Any | None] = mapped_column(json_type(), nullable=True, comment="输出结果")
    status: Mapped[str] = mapped_column(
        String(32),
        default="running",
        index=True,
        comment="调用状态: awaiting_interaction / running / succeeded / failed / rejected / unknown",
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True, comment="错误信息")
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
    # 工具效果账本（§7.1）：run_id 在两张运行表之间多态，不建外键，由围栏保证只写自己的运行。
    run_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
        index=True,
        comment=(
            "根运行ID（lead 和 Workflow 关联 session_turns.id 主键，队友关联 team_activations.id 主键），子代理与 "
            "Workflow 成员取根运行"
        ),
    )
    caller_key: Mapped[str | None] = mapped_column(
        String(160),
        nullable=True,
        comment="发起方标识 lead / subagent:<id> / teammate:<成员名>，其中 <id> 关联 subagent_runs.id 主键",
    )
    tool_use_id: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="模型侧工具调用ID",
    )
    replay: Mapped[str | None] = mapped_column(
        String(16),
        nullable=True,
        comment="记意图时的重放策略快照: safe / reconcile / never,空表示账本上线前的记录",
    )
    attempt: Mapped[int] = mapped_column(
        Integer,
        default=0,
        server_default=text("0"),
        comment="执行次数,开始执行时加一(含审批后执行与 safe 重放)",
    )
