"""在原团队邮箱上隔离协作回合、交付及临时成员。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0018_team_mailbox"
down_revision = "0017_turn_collaboration"
branch_labels = None
depends_on = None

_SCHEMA = "runtime"
_PREVIOUS_TYPES = (
    "消息类型: message / broadcast / shutdown_request / shutdown_response / "
    "plan_approval_response / idle_notification"
)
_ASSIGNMENT = "本轮分工ID，对应 session_turns.collaboration.members[].assignment_id"
_UUID_COLUMNS = {
    "team_members": {
        "scope_turn_id": "临时成员所属回合ID（关联 session_turns.id 主键），常驻成员为空",
    },
    "team_messages": {
        "turn_id": "协作回合ID（关联 session_turns.id 主键），普通邮箱为空",
        "assignment_id": _ASSIGNMENT,
        "sender_member_id": "发送成员ID（关联 team_members.id 主键），负责人或历史邮件为空",
        "recipient_member_id": "接收成员ID（关联 team_members.id 主键），负责人或历史邮件为空",
        "activation_id": "收件激活ID（关联 team_activations.id 主键），发给负责人时为发件激活ID",
    },
    "team_activations": {
        "turn_id": "协作回合ID（关联 session_turns.id 主键），普通激活为空",
        "assignment_id": _ASSIGNMENT,
    },
}


def upgrade() -> None:
    # 协作身份由持锁的运行校验，投递和汇报过程中不反向获取父回合或对端成员的外键锁。
    for table, columns in _UUID_COLUMNS.items():
        for name, comment in columns.items():
            column = sa.Column(name, sa.Uuid(), nullable=True, comment=comment)
            op.add_column(table, column, schema=_SCHEMA)
    payload = sa.Column(
        "private_payload",
        JSONB(none_as_null=True),
        nullable=True,
        comment="内部任务上下文或交付全文，content[].artifact_id 关联 artifacts.id 主键",
    )
    op.add_column("team_messages", payload, schema=_SCHEMA)
    op.alter_column(
        "team_messages",
        "message_type",
        schema=_SCHEMA,
        comment=_PREVIOUS_TYPES + " / assignment / assignment_failed",
    )
    read_only = sa.Column(
        "read_only",
        sa.Boolean(),
        nullable=False,
        server_default=sa.false(),
        comment="本次激活是否仅允许只读工具，恢复时沿用",
    )
    op.add_column("team_activations", read_only, schema=_SCHEMA)
    op.create_index(
        "uq_team_members_turn_name",
        "team_members",
        ["scope_turn_id", "name"],
        unique=True,
        schema=_SCHEMA,
        postgresql_where=sa.text("scope_turn_id IS NOT NULL AND is_deleted = false"),
    )
    for table in ("team_messages", "team_activations"):
        op.create_index(
            f"ix_{table}_turn_sequence",
            table,
            ["turn_id", "sequence"],
            schema=_SCHEMA,
            postgresql_where=sa.text("turn_id IS NOT NULL"),
        )


def downgrade() -> None:
    # 在同一事务里阻止新投递，避免去掉隔离标识后旧版按名称误领协作任务和历史。
    op.execute(
        f"LOCK TABLE {_SCHEMA}.team_members, {_SCHEMA}.team_messages, "
        f"{_SCHEMA}.team_activations, {_SCHEMA}.team_member_messages "
        "IN ACCESS EXCLUSIVE MODE NOWAIT"
    )
    op.execute(
        f"""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM {_SCHEMA}.team_activations
                WHERE turn_id IS NOT NULL AND NOT is_deleted AND status IN ('queued', 'running')
            ) THEN
                RAISE EXCEPTION '存在未结束的团队协作激活，请先结束协作再降级';
            END IF;
        END $$;
        """
    )
    op.execute(
        f"""
        UPDATE {_SCHEMA}.team_member_messages AS m
        SET is_deleted = true, deleted_at = now(), updated_at = now()
        FROM {_SCHEMA}.team_activations AS a
        WHERE m.activation_id = a.id AND a.turn_id IS NOT NULL AND NOT m.is_deleted
        """
    )
    for table in ("team_members", "team_messages", "team_activations"):
        scope = "scope_turn_id" if table == "team_members" else "turn_id"
        op.execute(
            f"UPDATE {_SCHEMA}.{table} "
            "SET is_deleted = true, deleted_at = now(), updated_at = now() "
            f"WHERE {scope} IS NOT NULL AND NOT is_deleted"
        )
    for table in ("team_activations", "team_messages"):
        op.drop_index(f"ix_{table}_turn_sequence", table_name=table, schema=_SCHEMA)
    op.drop_index("uq_team_members_turn_name", table_name="team_members", schema=_SCHEMA)
    op.drop_column("team_activations", "read_only", schema=_SCHEMA)
    op.alter_column("team_messages", "message_type", schema=_SCHEMA, comment=_PREVIOUS_TYPES)
    op.drop_column("team_messages", "private_payload", schema=_SCHEMA)
    for table, columns in reversed(_UUID_COLUMNS.items()):
        for name in reversed(columns):
            op.drop_column(table, name, schema=_SCHEMA)
