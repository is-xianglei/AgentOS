"""持久化执行的结构（加法）：运行阶段与写者槽、工具效果账本、输入队列、队友历史追加表、落库水位、OAuth 刷新租约。

docs/short-transaction-design.md §18 第 3 步，只加不删（旧结构在第 12 步删除）：
- session_turns、team_activations：新增 phase、attempt、end_reason；状态加 queued、needs_attention；
  写者槽部分唯一索引（每会话至多一个活跃轮次、每成员至多一个活跃激活）与 queued 部分索引。
  建写者槽索引前先查违反行，有则失败并列出，不改数据；
- tool_calls：新增 run_id、caller_key、tool_use_id、replay、attempt，账本键部分唯一索引；
- session_inputs：运行中追加给 lead 的用户发言；
- team_member_messages：队友历史追加表，从 team_members.history 回填；
- session_messages：新增 stream_offset（落库水位）；
- mcp_oauth_tokens：新增 refresh_lease_owner、refresh_lease_expires_at、version。

Revision ID: 0037_durable_execution
Revises: 0036_team_definitions
"""

import json
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0037_durable_execution"
down_revision = "0036_team_definitions"
branch_labels = None
depends_on = None

_TURN_STATUSES_OLD = ("running", "awaiting_interaction", "completed", "failed", "interrupted")
_TURN_STATUSES = (*_TURN_STATUSES_OLD, "queued", "needs_attention")
_TURN_ACTIVE = ("queued", "running", "awaiting_interaction")
_ACTIVATION_STATUSES_OLD = ("running", "completed", "failed", "interrupted")
_ACTIVATION_STATUSES = (*_ACTIVATION_STATUSES_OLD, "queued", "needs_attention")
_ACTIVATION_ACTIVE = ("queued", "running")
_PHASES = ("queued", "preparing", "model", "tools", "finalizing", "awaiting_interaction")
_END_REASONS = (
    "completed",
    "user_cancelled",
    "interaction_cancelled",
    "failed",
    "crash_loop",
    "needs_attention",
)
_PHASE_COMMENT = (
    "执行阶段: queued / preparing / model / tools / finalizing / awaiting_interaction,"
    "空表示阶段记录上线前的{noun}"
)
_END_REASON_COMMENT = (
    "终态原因: completed / user_cancelled / interaction_cancelled / failed / crash_loop / "
    "needs_attention,未结束或阶段记录上线前为空"
)
_ACTIVATION_STATUS_COMMENT_OLD = "激活状态: running / completed / failed / interrupted"
_ACTIVATION_STATUS_COMMENT = (
    "激活状态: queued / running / completed / failed / interrupted / needs_attention"
)
_TOOL_CALL_STATUS_COMMENT = (
    "调用状态: awaiting_interaction / running / succeeded / failed / rejected / unknown"
)
_MESSAGE_OFFSET_COMMENT = "写入时事件流已折叠到的offset(落库水位),空表示写入时未记录"
_SESSION_INPUT_INDEXED = (
    "session_id",
    "user_id",
    "consumed_turn_id",
    "consumed_message_id",
    "is_deleted",
)


def _in(column: str, values: tuple[str, ...]) -> str:
    quoted = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({quoted})"


def _audit_columns() -> list[sa.Column]:
    # 注释与 database/base.py 中 Base 的审计字段保持一致，避免 autogenerate 报出注释差异。
    return [
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
    ]


def _fail_on_rows(query: str, message: str) -> None:
    """查出违反行则失败并逐行列出；迁移不替人修数据，人工处理后再迁。"""
    rows = op.get_bind().execute(sa.text(query)).all()
    if rows:
        listed = "\n".join(f"  {tuple(row)}" for row in rows)
        raise RuntimeError(f"{message}，共 {len(rows)} 组：\n{listed}")


def _add_run_columns(table: str, noun: str) -> None:
    """运行表同形的执行列：阶段、尝试次数、终态原因（§6.1、§6.2）。"""
    op.add_column(
        table,
        sa.Column(
            "phase", sa.String(32), nullable=True, comment=_PHASE_COMMENT.format(noun=noun)
        ),
    )
    op.add_column(
        table,
        sa.Column(
            "attempt",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="执行尝试次数,每次认领执行加一,到上限转 failed",
        ),
    )
    op.add_column(
        table,
        sa.Column("end_reason", sa.String(32), nullable=True, comment=_END_REASON_COMMENT),
    )
    op.create_check_constraint(
        f"ck_{table}_phase", table, f"phase IS NULL OR {_in('phase', _PHASES)}"
    )
    op.create_check_constraint(
        f"ck_{table}_end_reason",
        table,
        f"end_reason IS NULL OR {_in('end_reason', _END_REASONS)}",
    )


def _drop_run_columns(table: str) -> None:
    op.drop_constraint(f"ck_{table}_end_reason", table, type_="check")
    op.drop_constraint(f"ck_{table}_phase", table, type_="check")
    op.drop_column(table, "end_reason")
    op.drop_column(table, "attempt")
    op.drop_column(table, "phase")


def _has_nul(value: Any) -> bool:
    """JSON 值的字符串（含对象键）里是否有 NUL。"""
    if isinstance(value, str):
        return "\x00" in value
    if isinstance(value, list):
        return any(_has_nul(item) for item in value)
    if isinstance(value, dict):
        return any(_has_nul(key) or _has_nul(item) for key, item in value.items())
    return False


def _history_rows(
    member_id: int, session_id: int, raw: str | None, problems: list[str]
) -> list[dict[str, Any]]:
    """把一个成员的 history JSON 展开成追加表的行；判断口径与运行时读历史一致。

    空串或非数组（运行时回落为初始任务提示）不产生行，下个周期写回时由双写补齐；
    无法解析、元素不是带 role 的对象、含 NUL（JSONB 不收 \\u0000）的记进 problems，由调用方统一报错。
    """
    text = (raw or "").strip()
    if not text:
        return []
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        problems.append(f"成员 {member_id}：history 不是合法 JSON（{exc.msg}）")
        return []
    if not isinstance(data, list):
        return []
    if _has_nul(data):
        problems.append(f"成员 {member_id}：history 含 NUL 字符，JSONB 无法存放")
        return []
    rows: list[dict[str, Any]] = []
    for index, item in enumerate(data):
        if not isinstance(item, dict) or not isinstance(item.get("role"), str):
            problems.append(f"成员 {member_id}：history 第 {index} 项不是带 role 的消息对象")
            return []
        content = item.get("content")
        rows.append(
            {
                "session_id": session_id,
                "member_id": member_id,
                "role": item["role"],
                "content": content,
                # 与 SessionService.add_message 的估算口径一致。
                "token_estimate": len(str(content)) // 4,
            }
        )
    return rows


def backfill_team_member_messages(connection: sa.Connection) -> int:
    """从 team_members.history 回填 team_member_messages，按成员、历史顺序插入，id 顺序即历史顺序。

    有无法回填的成员时整体失败并列出，不跳过、不改写 history。返回插入的行数。
    """
    members = connection.execute(
        sa.text("SELECT id, session_id, history FROM team_members ORDER BY id")
    ).all()
    problems: list[str] = []
    rows: list[dict[str, Any]] = []
    for member_id, session_id, history in members:
        rows.extend(_history_rows(member_id, session_id, history, problems))
    if problems:
        listed = "\n".join(f"  {item}" for item in problems)
        raise RuntimeError(f"team_members.history 无法回填，共 {len(problems)} 个成员：\n{listed}")
    if rows:
        table = sa.table(
            "team_member_messages",
            sa.column("session_id", sa.Integer()),
            sa.column("member_id", sa.Integer()),
            sa.column("role", sa.String()),
            sa.column("content", postgresql.JSONB(none_as_null=False)),
            sa.column("token_estimate", sa.Integer()),
        )
        # executemany 按列表顺序逐行插入，自增 id 与历史顺序一致。
        connection.execute(table.insert(), rows)
    return len(rows)


def _upgrade_run_table(
    table: str,
    noun: str,
    *,
    slot_column: str,
    statuses: tuple[str, ...],
    active: tuple[str, ...],
) -> None:
    """运行表：执行列、新状态取值、写者槽与 queued 部分索引。

    先加列（拿到表锁，之后不会有并发插入），再查违反写者槽的行，有则失败，最后建唯一索引。
    """
    _add_run_columns(table, noun)
    op.drop_constraint(f"ck_{table}_status", table, type_="check")
    op.create_check_constraint(f"ck_{table}_status", table, _in("status", statuses))
    slot = f"{_in('status', active)} AND is_deleted = false"
    _fail_on_rows(
        f"SELECT {slot_column}, array_agg(id::text ORDER BY created_at), "
        f"array_agg(status ORDER BY created_at) FROM {table} WHERE {slot} "
        f"GROUP BY {slot_column} HAVING count(*) > 1 ORDER BY {slot_column}",
        f"{table} 有违反写者槽（每个 {slot_column} 至多一个活跃{noun}）的行，请人工处理后再迁移；"
        f"每组为 ({slot_column}, 轮次或激活 ID, 状态)",
    )
    op.create_index(
        f"uq_{table}_active_{slot_column.removesuffix('_id')}",
        table,
        [slot_column],
        unique=True,
        postgresql_where=sa.text(slot),
    )
    op.create_index(
        f"ix_{table}_queued",
        table,
        ["created_at"],
        postgresql_where=sa.text("status = 'queued'"),
    )


def _downgrade_run_table(
    table: str,
    *,
    slot_column: str,
    statuses_old: tuple[str, ...],
) -> None:
    """撤掉运行表的新结构；还有新状态取值的行时失败并列出，不改数据。"""
    _fail_on_rows(
        f"SELECT id::text, status FROM {table} WHERE NOT ({_in('status', statuses_old)}) "
        "ORDER BY created_at",
        f"{table} 有降级后不再允许的状态取值（queued / needs_attention），请人工处理后再降级",
    )
    op.drop_index(f"ix_{table}_queued", table_name=table)
    op.drop_index(f"uq_{table}_active_{slot_column.removesuffix('_id')}", table_name=table)
    op.drop_constraint(f"ck_{table}_status", table, type_="check")
    op.create_check_constraint(f"ck_{table}_status", table, _in("status", statuses_old))
    _drop_run_columns(table)


def upgrade() -> None:
    _upgrade_run_table(
        "session_turns",
        "轮次",
        slot_column="session_id",
        statuses=_TURN_STATUSES,
        active=_TURN_ACTIVE,
    )
    _upgrade_run_table(
        "team_activations",
        "激活",
        slot_column="member_id",
        statuses=_ACTIVATION_STATUSES,
        active=_ACTIVATION_ACTIVE,
    )
    op.alter_column(
        "team_activations",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment=_ACTIVATION_STATUS_COMMENT,
        existing_comment=_ACTIVATION_STATUS_COMMENT_OLD,
    )

    # 工具效果账本（§7.1）：run_id 在两张运行表之间多态，不建外键。
    op.add_column(
        "tool_calls",
        sa.Column(
            "run_id",
            postgresql.UUID(as_uuid=True),
            nullable=True,
            comment="根运行ID: lead / Workflow 回合ID或队友激活ID,子代理与Workflow成员取根运行",
        ),
    )
    op.add_column(
        "tool_calls",
        sa.Column(
            "caller_key",
            sa.String(160),
            nullable=True,
            comment="发起方: lead / subagent:{子代理运行ID} / teammate:{成员名}",
        ),
    )
    op.add_column(
        "tool_calls",
        sa.Column("tool_use_id", sa.String(128), nullable=True, comment="模型侧工具调用ID"),
    )
    op.add_column(
        "tool_calls",
        sa.Column(
            "replay",
            sa.String(16),
            nullable=True,
            comment="记意图时的重放策略快照: safe / reconcile / never,空表示账本上线前的记录",
        ),
    )
    op.add_column(
        "tool_calls",
        sa.Column(
            "attempt",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="执行次数,开始执行时加一(含审批后执行与 safe 重放)",
        ),
    )
    op.alter_column(
        "tool_calls",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment=_TOOL_CALL_STATUS_COMMENT,
        existing_comment="调用状态",
    )
    op.create_check_constraint(
        "ck_tool_calls_ledger_key",
        "tool_calls",
        "(run_id IS NULL) = (caller_key IS NULL) AND (run_id IS NULL) = (tool_use_id IS NULL)",
    )
    op.create_check_constraint(
        "ck_tool_calls_replay",
        "tool_calls",
        "replay IS NULL OR replay IN ('safe', 'reconcile', 'never')",
    )
    op.create_index("ix_tool_calls_run_id", "tool_calls", ["run_id"])
    op.create_index(
        "uq_tool_calls_run_caller_tool_use",
        "tool_calls",
        ["run_id", "caller_key", "tool_use_id"],
        unique=True,
        postgresql_where=sa.text(
            "run_id IS NOT NULL AND caller_key IS NOT NULL AND tool_use_id IS NOT NULL"
        ),
    )

    op.add_column(
        "session_messages",
        sa.Column("stream_offset", sa.BigInteger(), nullable=True, comment=_MESSAGE_OFFSET_COMMENT),
    )

    op.create_table(
        "session_inputs",
        sa.Column("id", sa.Integer(), primary_key=True, comment="输入ID"),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column(
            "user_id",
            sa.Integer(),
            sa.ForeignKey("users.id", ondelete="CASCADE"),
            nullable=False,
            comment="发言用户ID",
        ),
        sa.Column("content", sa.Text(), nullable=False, comment="发言原文"),
        sa.Column(
            "consumed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="认领入史时间,空表示待消费",
        ),
        sa.Column(
            "consumed_turn_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("session_turns.id", ondelete="SET NULL"),
            nullable=True,
            comment="认领该输入的轮次ID",
        ),
        sa.Column(
            "consumed_message_id",
            sa.Integer(),
            sa.ForeignKey("session_messages.id", ondelete="SET NULL"),
            nullable=True,
            comment="认领后写入历史的消息ID",
        ),
        *_audit_columns(),
        comment="会话待消费输入",
    )
    for column in _SESSION_INPUT_INDEXED:
        op.create_index(f"ix_session_inputs_{column}", "session_inputs", [column])
    op.create_index(
        "ix_session_inputs_pending",
        "session_inputs",
        ["session_id"],
        postgresql_where=sa.text("consumed_at IS NULL"),
    )

    op.create_table(
        "team_member_messages",
        sa.Column("id", sa.Integer(), primary_key=True, comment="消息ID"),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column(
            "member_id",
            sa.Integer(),
            sa.ForeignKey("team_members.id", ondelete="CASCADE"),
            nullable=False,
            comment="所属成员ID",
        ),
        sa.Column(
            "activation_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("team_activations.id", ondelete="SET NULL"),
            nullable=True,
            comment="写入该消息的激活ID,迁移回填的历史为空",
        ),
        sa.Column("role", sa.String(32), nullable=False, comment="消息角色"),
        sa.Column(
            "content",
            postgresql.JSONB(),
            nullable=False,
            comment="消息内容,中立形状,与 session_messages.content 同构",
        ),
        sa.Column("stream_offset", sa.BigInteger(), nullable=True, comment=_MESSAGE_OFFSET_COMMENT),
        sa.Column(
            "token_estimate",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="预估token数",
        ),
        sa.Column(
            "provider",
            sa.String(32),
            nullable=True,
            comment="产出该消息的LLM提供商标识（anthropic/openai），非模型产出或未记录时为空",
        ),
        sa.Column(
            "model",
            sa.String(120),
            nullable=True,
            comment="本次调用实际生效的模型ID，非模型产出或未记录时为空",
        ),
        *_audit_columns(),
        comment="团队成员对话历史消息",
    )
    for column in ("session_id", "activation_id", "is_deleted"):
        op.create_index(f"ix_team_member_messages_{column}", "team_member_messages", [column])
    op.create_index(
        "ix_team_member_messages_member_id_id", "team_member_messages", ["member_id", "id"]
    )
    backfill_team_member_messages(op.get_bind())

    # MCP OAuth 刷新租约（§12.1）：串行刷新从持行锁跨 HTTP 换成持租约，第 4 步启用。
    op.add_column(
        "mcp_oauth_tokens",
        sa.Column(
            "refresh_lease_owner",
            sa.String(160),
            nullable=True,
            comment="刷新租约持有者，空表示没有进行中的刷新",
        ),
    )
    op.add_column(
        "mcp_oauth_tokens",
        sa.Column(
            "refresh_lease_expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="刷新租约到期时间，过期后其他进程可接手刷新",
        ),
    )
    op.add_column(
        "mcp_oauth_tokens",
        sa.Column(
            "version",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
            comment="token 版本，每次写回新 token 加一，刷新写回以它为条件",
        ),
    )


def downgrade() -> None:
    op.drop_column("mcp_oauth_tokens", "version")
    op.drop_column("mcp_oauth_tokens", "refresh_lease_expires_at")
    op.drop_column("mcp_oauth_tokens", "refresh_lease_owner")

    # 回填与双写的内容都还在 team_members.history 里，删表不丢历史。
    op.drop_index("ix_team_member_messages_member_id_id", table_name="team_member_messages")
    for column in ("is_deleted", "activation_id", "session_id"):
        op.drop_index(f"ix_team_member_messages_{column}", table_name="team_member_messages")
    op.drop_table("team_member_messages")

    op.drop_index("ix_session_inputs_pending", table_name="session_inputs")
    for column in reversed(_SESSION_INPUT_INDEXED):
        op.drop_index(f"ix_session_inputs_{column}", table_name="session_inputs")
    op.drop_table("session_inputs")

    op.drop_column("session_messages", "stream_offset")

    op.drop_index("uq_tool_calls_run_caller_tool_use", table_name="tool_calls")
    op.drop_index("ix_tool_calls_run_id", table_name="tool_calls")
    op.drop_constraint("ck_tool_calls_replay", "tool_calls", type_="check")
    op.drop_constraint("ck_tool_calls_ledger_key", "tool_calls", type_="check")
    op.alter_column(
        "tool_calls",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment="调用状态",
        existing_comment=_TOOL_CALL_STATUS_COMMENT,
    )
    for column in ("attempt", "replay", "tool_use_id", "caller_key", "run_id"):
        op.drop_column("tool_calls", column)

    op.alter_column(
        "team_activations",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment=_ACTIVATION_STATUS_COMMENT_OLD,
        existing_comment=_ACTIVATION_STATUS_COMMENT,
    )
    _downgrade_run_table(
        "team_activations", slot_column="member_id", statuses_old=_ACTIVATION_STATUSES_OLD
    )
    _downgrade_run_table(
        "session_turns", slot_column="session_id", statuses_old=_TURN_STATUSES_OLD
    )
