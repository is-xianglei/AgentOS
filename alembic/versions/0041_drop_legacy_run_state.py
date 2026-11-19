"""删除旧结构：会话与成员只存生命周期，运行态由回合与激活派生（docs/short-transaction-design.md §6.1，§18 第 12 步）。

- sessions：新增 lifecycle（active / archived），删除 status（运行态由最近一轮派生）与 auto_turns_since_user
  （自动回合数第 7 步起派生，§8.4）；
- session_turns：按 (session_id, started_message_id) 建索引取会话最近一轮，替换只按 session_id 的索引；
- team_members：新增 lifecycle（active / shutdown），删除 status（工作中或空闲由最近一次激活派生）、activation_id
  （当前激活由写者槽唯一确定，接口取最近一次激活）与 history（第 5 步起历史在 team_member_messages，§10.1）；
- team_activations：按 (member_id, created_at) 建索引取成员最近一次激活，替换只按 member_id 的索引。
只加列（常量默认值不重写表）、删列、建索引，回填只改归档会话、关停成员与「阶段记录上线前因失败中断」的最近一轮。

Revision ID: 0041_drop_legacy_run_state
Revises: 0040_subagent_workflow_turns
"""

import json
import logging
from collections import defaultdict
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0041_drop_legacy_run_state"
down_revision = "0040_subagent_workflow_turns"
branch_labels = None
depends_on = None

logger = logging.getLogger("alembic.runtime.migration")

# 只删列、加带常量默认值的列与建索引，不重写表；等锁有上界，撞上运行中的后端时失败重试而不是挡住其他读写。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"

_SESSION_LIFECYCLES = ("active", "archived")
_MEMBER_LIFECYCLES = ("active", "shutdown")
_SESSION_LIFECYCLE_COMMENT = "生命周期: active 使用中 / archived 已归档;运行态由最近的回合派生,不存"
_MEMBER_LIFECYCLE_COMMENT = "生命周期: active 在团队里 / shutdown 已关停;工作中或空闲由激活派生,不存"
# 删除前的列注释（downgrade 原样恢复）。
_SESSION_STATUS_COMMENT = "会话状态"
_AUTO_TURNS_COMMENT = "自上次用户发言以来由队友消息自动触发的 lead 回合数,用户发言时清零"
_MEMBER_STATUS_COMMENT = "成员状态: working 有待处理的工作 / idle 空闲等消息 / shutdown 已关停"
_MEMBER_HISTORY_COMMENT = "成员对话历史 JSON,用于跨请求恢复"
_MEMBER_ACTIVATION_COMMENT = "最近一次激活ID,该激活 running 且租约有效时成员不能再被认领"
_MEMBER_ACTIVATION_FK = "fk_team_members_activation_id_team_activations"

# 会话的最近一轮：按起始消息倒序（与 session/repository.py 的派生口径一致）。
_LATEST_TURN = """
    SELECT DISTINCT ON (session_id) session_id, id, status, end_reason
    FROM session_turns
    WHERE is_deleted = false
    ORDER BY session_id, started_message_id DESC
"""
# 派生的会话运行态，与 session/service.py 的 derive_session_status 同一口径（迁移自带一份，不随代码变化）。
_DERIVED_SESSION_STATUS = """
    CASE
        WHEN s.lifecycle = 'archived' THEN 'archived'
        WHEN l.status IN ('queued', 'running') THEN 'running'
        WHEN l.status = 'awaiting_interaction' THEN 'awaiting_interaction'
        WHEN l.end_reason IN ('failed', 'crash_loop', 'needs_attention') THEN 'failed'
        WHEN l.end_reason IS NULL AND l.status IN ('failed', 'needs_attention') THEN 'failed'
        ELSE 'idle'
    END
"""
# 派生的成员状态：已关停；有活跃激活（写者槽）即工作中；否则空闲。
_DERIVED_MEMBER_STATUS = """
    CASE
        WHEN m.lifecycle = 'shutdown' THEN 'shutdown'
        WHEN EXISTS (
            SELECT 1 FROM team_activations a
            WHERE a.member_id = m.id AND a.status IN ('queued', 'running') AND a.is_deleted = false
        ) THEN 'working'
        ELSE 'idle'
    END
"""


def _in(column: str, values: tuple[str, ...]) -> str:
    quoted = ", ".join(f"'{value}'" for value in values)
    return f"{column} IN ({quoted})"


def _warn_mismatches(query: str, subject: str) -> None:
    """派生值与删除前存的值不一致的行记告警：派生以回合与激活为准，旧列是第二份副本，不一致说明它已过时。"""
    rows = op.get_bind().execute(sa.text(query)).all()
    if rows:
        listed = "\n".join(f"  {tuple(row)}" for row in rows)
        logger.warning("%s：派生值与旧列不一致，共 %d 行（以派生为准）：\n%s", subject, len(rows), listed)


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)

    # 会话：只存生命周期。阶段记录上线前（迁移 0037 之前）结束的轮次没有终态原因；其中最近一轮是中断、
    # 当时会话记为 failed 的（进程关闭等非用户取消的中断），补终态原因 failed，派生结果与当时一致。
    op.add_column(
        "sessions",
        sa.Column(
            "lifecycle",
            sa.String(16),
            nullable=False,
            server_default="active",
            comment=_SESSION_LIFECYCLE_COMMENT,
        ),
    )
    op.execute("UPDATE sessions SET lifecycle = 'archived' WHERE status = 'archived'")
    op.execute(
        f"""
        UPDATE session_turns t SET end_reason = 'failed'
        FROM ({_LATEST_TURN}) l JOIN sessions s ON s.id = l.session_id
        WHERE t.id = l.id AND s.status = 'failed'
          AND t.status = 'interrupted' AND t.end_reason IS NULL
        """
    )
    _warn_mismatches(
        f"""
        SELECT s.id, s.status, {_DERIVED_SESSION_STATUS} AS derived
        FROM sessions s LEFT JOIN ({_LATEST_TURN}) l ON l.session_id = s.id
        WHERE s.is_deleted = false AND s.status <> {_DERIVED_SESSION_STATUS}
        ORDER BY s.id
        """,
        "sessions.status",
    )
    op.create_check_constraint(
        "ck_sessions_lifecycle", "sessions", _in("lifecycle", _SESSION_LIFECYCLES)
    )
    op.drop_index("ix_sessions_status", table_name="sessions")
    op.drop_column("sessions", "status")
    op.drop_column("sessions", "auto_turns_since_user")

    # 轮次：会话最近一轮的索引同时承担按会话查轮次。
    op.create_index(
        "ix_session_turns_session_latest", "session_turns", ["session_id", "started_message_id"]
    )
    op.drop_index("ix_session_turns_session_id", table_name="session_turns")

    # 成员：只存生命周期；当前激活由写者槽唯一确定，历史在追加表。
    op.add_column(
        "team_members",
        sa.Column(
            "lifecycle",
            sa.String(16),
            nullable=False,
            server_default="active",
            comment=_MEMBER_LIFECYCLE_COMMENT,
        ),
    )
    op.execute("UPDATE team_members SET lifecycle = 'shutdown' WHERE status = 'shutdown'")
    _warn_mismatches(
        f"""
        SELECT m.id, m.status, {_DERIVED_MEMBER_STATUS} AS derived
        FROM team_members m
        WHERE m.is_deleted = false AND m.status <> {_DERIVED_MEMBER_STATUS}
        ORDER BY m.id
        """,
        "team_members.status",
    )
    op.create_check_constraint(
        "ck_team_members_lifecycle", "team_members", _in("lifecycle", _MEMBER_LIFECYCLES)
    )
    op.drop_constraint("ck_team_members_status", "team_members", type_="check")
    op.drop_index("ix_team_members_status", table_name="team_members")
    op.drop_constraint(_MEMBER_ACTIVATION_FK, "team_members", type_="foreignkey")
    op.drop_column("team_members", "status")
    op.drop_column("team_members", "activation_id")
    op.drop_column("team_members", "history")

    # 激活：成员最近一次激活的索引同时承担按成员查激活。
    op.create_index(
        "ix_team_activations_member_latest", "team_activations", ["member_id", "created_at"]
    )
    op.drop_index("ix_team_activations_member_id", table_name="team_activations")


def _member_histories() -> dict[int, str]:
    """由追加表重建成员的 history JSON（与删除前的写法一致：按写入顺序的 role / content，ensure_ascii=False）。"""
    rows = op.get_bind().execute(
        sa.text(
            "SELECT member_id, role, content FROM team_member_messages "
            "WHERE is_deleted = false ORDER BY member_id, id"
        )
    )
    histories: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for member_id, role, content in rows:
        histories[member_id].append({"role": role, "content": content})
    return {
        member_id: json.dumps(messages, ensure_ascii=False)
        for member_id, messages in histories.items()
    }


def downgrade() -> None:
    """按派生口径恢复删除的列：会话与成员的状态、成员最近一次激活、成员历史（由追加表重建）。

    不可恢复的：sessions.auto_turns_since_user 第 7 步起就不再读写，恢复为 0；升级时给旧中断轮次补的
    终态原因 failed 保留（与当时的会话状态一致，0040 的代码同样读它）。
    """
    op.execute(_LOCK_TIMEOUT)

    op.create_index("ix_team_activations_member_id", "team_activations", ["member_id"])
    op.drop_index("ix_team_activations_member_latest", table_name="team_activations")

    op.add_column(
        "team_members",
        sa.Column("status", sa.String(32), nullable=True, comment=_MEMBER_STATUS_COMMENT),
    )
    op.add_column(
        "team_members",
        sa.Column("history", sa.Text(), nullable=True, comment=_MEMBER_HISTORY_COMMENT),
    )
    op.add_column(
        "team_members",
        sa.Column(
            "activation_id",
            postgresql.UUID(as_uuid=True),
            nullable=True,
            comment=_MEMBER_ACTIVATION_COMMENT,
        ),
    )
    op.execute(f"UPDATE team_members m SET status = {_DERIVED_MEMBER_STATUS}")
    op.execute(
        """
        UPDATE team_members m SET activation_id = (
            SELECT a.id FROM team_activations a
            WHERE a.member_id = m.id AND a.is_deleted = false
            ORDER BY a.created_at DESC, a.status IN ('queued', 'running') DESC LIMIT 1
        )
        """
    )
    histories = _member_histories()
    if histories:
        op.get_bind().execute(
            sa.text("UPDATE team_members SET history = :history WHERE id = :id"),
            [{"id": member_id, "history": text} for member_id, text in histories.items()],
        )
    op.alter_column("team_members", "status", nullable=False)
    op.create_foreign_key(
        _MEMBER_ACTIVATION_FK,
        "team_members",
        "team_activations",
        ["activation_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_team_members_status", "team_members", ["status"])
    op.create_check_constraint(
        "ck_team_members_status", "team_members", _in("status", ("working", "idle", "shutdown"))
    )
    op.drop_constraint("ck_team_members_lifecycle", "team_members", type_="check")
    op.drop_column("team_members", "lifecycle")

    op.create_index("ix_session_turns_session_id", "session_turns", ["session_id"])
    op.drop_index("ix_session_turns_session_latest", table_name="session_turns")

    op.add_column(
        "sessions",
        sa.Column(
            "auto_turns_since_user",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment=_AUTO_TURNS_COMMENT,
        ),
    )
    op.add_column(
        "sessions",
        sa.Column("status", sa.String(32), nullable=True, comment=_SESSION_STATUS_COMMENT),
    )
    op.execute(
        f"""
        UPDATE sessions s SET status = {_DERIVED_SESSION_STATUS}
        FROM sessions s2 LEFT JOIN ({_LATEST_TURN}) l ON l.session_id = s2.id
        WHERE s2.id = s.id
        """
    )
    op.alter_column("sessions", "status", nullable=False)
    op.create_index("ix_sessions_status", "sessions", ["status"])
    op.drop_constraint("ck_sessions_lifecycle", "sessions", type_="check")
    op.drop_column("sessions", "lifecycle")
