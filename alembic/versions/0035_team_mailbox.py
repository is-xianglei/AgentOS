"""Team 改为邮箱机制：新增队友激活表 team_activations 与协议请求表 team_requests。

- team_members：新增 activation_id（最近一次激活）、autonomous_cycles；状态收敛为 working / idle / shutdown，
  历史上的 running 归入 working、failed 归入 idle；
- team_messages：删除 consumer_instance_id（实例隔离由成员激活的租约取代），新增 request_id 与未读部分索引；
  历史上的 direct 类型统一改为 message；
- session_turns：新增 origin（user / team），team 表示由队友消息自动触发的 lead 回合；
- sessions：新增 auto_turns_since_user，限制没有用户发言时连续自动回合的次数。

Revision ID: 0035_team_mailbox
Revises: 0034_mcp_oauth
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0035_team_mailbox"
down_revision = "0034_mcp_oauth"
branch_labels = None
depends_on = None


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


def upgrade() -> None:
    op.create_table(
        "team_activations",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, comment="激活ID"),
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
            comment="被激活的成员ID",
        ),
        sa.Column(
            "status",
            sa.String(32),
            nullable=False,
            comment="激活状态: running / completed / failed / interrupted",
        ),
        sa.Column(
            "lease_owner",
            sa.String(160),
            nullable=True,
            comment="执行租约持有者(进程实例ID加执行ID),为空表示没有执行中的任务",
        ),
        sa.Column(
            "lease_expires_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="执行租约到期时间,心跳续约,过期后可被回收",
        ),
        sa.Column(
            "last_event_offset",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
            comment="已分配的最大事件offset",
        ),
        sa.Column(
            "finished_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="激活结束时间",
        ),
        sa.Column("error_message", sa.Text(), nullable=True, comment="激活失败原因"),
        *_audit_columns(),
        sa.CheckConstraint(
            "status IN ('running', 'completed', 'failed', 'interrupted')",
            name="ck_team_activations_status",
        ),
        comment="团队成员激活记录",
    )
    for column in ("session_id", "member_id", "is_deleted"):
        op.create_index(f"ix_team_activations_{column}", "team_activations", [column])
    op.create_index(
        "ix_team_activations_lease_expires_at",
        "team_activations",
        ["lease_expires_at"],
        postgresql_where=sa.text("lease_owner IS NOT NULL"),
    )

    op.create_table(
        "team_requests",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True, comment="请求ID"),
        sa.Column(
            "session_id",
            sa.Integer(),
            sa.ForeignKey("sessions.id", ondelete="CASCADE"),
            nullable=False,
            comment="所属会话ID",
        ),
        sa.Column("kind", sa.String(32), nullable=False, comment="请求类型: shutdown"),
        sa.Column("requester", sa.String(120), nullable=False, comment="发起方"),
        sa.Column("target", sa.String(120), nullable=False, comment="目标成员"),
        sa.Column(
            "status",
            sa.String(16),
            nullable=False,
            comment="请求状态: pending / approved / rejected",
        ),
        sa.Column("reason", sa.Text(), nullable=True, comment="请求附言"),
        sa.Column("response", sa.Text(), nullable=True, comment="回应附言"),
        sa.Column(
            "responded_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="回应时间",
        ),
        *_audit_columns(),
        sa.CheckConstraint("kind IN ('shutdown')", name="ck_team_requests_kind"),
        sa.CheckConstraint(
            "status IN ('pending', 'approved', 'rejected')",
            name="ck_team_requests_status",
        ),
        comment="团队协议请求",
    )
    for column in ("session_id", "target", "is_deleted"):
        op.create_index(f"ix_team_requests_{column}", "team_requests", [column])

    # 成员：旧状态 running 归入 working、failed 归入 idle，再加状态约束。
    op.execute("UPDATE team_members SET status = 'working' WHERE status = 'running'")
    op.execute(
        "UPDATE team_members SET status = 'idle' "
        "WHERE status NOT IN ('working', 'idle', 'shutdown')"
    )
    op.add_column(
        "team_members",
        sa.Column(
            "activation_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey(
                "team_activations.id",
                ondelete="SET NULL",
                name="fk_team_members_activation_id_team_activations",
            ),
            nullable=True,
            comment="最近一次激活ID,该激活 running 且租约有效时成员不能再被认领",
        ),
    )
    op.add_column(
        "team_members",
        sa.Column(
            "autonomous_cycles",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="自上次收到 lead 消息以来完成的工作周期数,达到上限后只转空闲不再续跑",
        ),
    )
    op.alter_column(
        "team_members",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment="成员状态: working 有待处理的工作 / idle 空闲等消息 / shutdown 已关停",
    )
    op.create_check_constraint(
        "ck_team_members_status",
        "team_members",
        "status IN ('working', 'idle', 'shutdown')",
    )

    # 消息：实例隔离列删除，新增协议请求关联与未读部分索引；旧 direct 类型改为 message。
    op.drop_index("ix_team_messages_consumer_instance_id", table_name="team_messages")
    op.drop_column("team_messages", "consumer_instance_id")
    op.execute("UPDATE team_messages SET message_type = 'message' WHERE message_type = 'direct'")
    op.alter_column(
        "team_messages",
        "message_type",
        existing_type=sa.String(64),
        existing_nullable=False,
        comment=(
            "消息类型: message / broadcast / shutdown_request / shutdown_response / "
            "plan_approval_response / idle_notification"
        ),
    )
    op.add_column(
        "team_messages",
        sa.Column(
            "request_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey(
                "team_requests.id",
                ondelete="SET NULL",
                name="fk_team_messages_request_id_team_requests",
            ),
            nullable=True,
            comment="关联的协议请求ID,仅关停请求与回应填写",
        ),
    )
    op.create_index(
        "ix_team_messages_unread",
        "team_messages",
        ["session_id", "recipient"],
        postgresql_where=sa.text("read_at IS NULL"),
    )

    op.add_column(
        "session_turns",
        sa.Column(
            "origin",
            sa.String(16),
            nullable=False,
            server_default="user",
            comment="轮次来源: user 用户发言 / team 队友消息自动触发",
        ),
    )
    op.create_check_constraint(
        "ck_session_turns_origin",
        "session_turns",
        "origin IN ('user', 'team')",
    )
    op.add_column(
        "sessions",
        sa.Column(
            "auto_turns_since_user",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
            comment="自上次用户发言以来由队友消息自动触发的 lead 回合数,用户发言时清零",
        ),
    )


def downgrade() -> None:
    op.drop_column("sessions", "auto_turns_since_user")
    op.drop_constraint("ck_session_turns_origin", "session_turns", type_="check")
    op.drop_column("session_turns", "origin")

    op.drop_index("ix_team_messages_unread", table_name="team_messages")
    op.drop_column("team_messages", "request_id")
    op.alter_column(
        "team_messages",
        "message_type",
        existing_type=sa.String(64),
        existing_nullable=False,
        comment="消息类型",
    )
    op.add_column(
        "team_messages",
        sa.Column(
            "consumer_instance_id",
            sa.String(120),
            nullable=True,
            comment="限定消费实例ID",
        ),
    )
    op.create_index(
        "ix_team_messages_consumer_instance_id",
        "team_messages",
        ["consumer_instance_id"],
    )

    op.drop_constraint("ck_team_members_status", "team_members", type_="check")
    op.alter_column(
        "team_members",
        "status",
        existing_type=sa.String(32),
        existing_nullable=False,
        comment="成员状态",
    )
    op.drop_column("team_members", "autonomous_cycles")
    op.drop_column("team_members", "activation_id")

    op.drop_table("team_requests")
    op.drop_table("team_activations")
