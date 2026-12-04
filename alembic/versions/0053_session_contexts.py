"""通用 session_contexts 与业务澄清账本（docs/ontology-exploration-design.html E1）。

新建 session_contexts（会话当前在哪个领域、哪个目标上工作）与 ontology_exploration_questions（澄清账本），
并给 session_turns 加可空的 context_id，让每个回合能归属到执行时的上下文。

Revision ID: 0053_session_contexts
Revises: 0052_pipeline_tasks
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0053_session_contexts"
down_revision = "0052_pipeline_tasks"
branch_labels = None
depends_on = None

# 加可空列与外键要对 session_turns 取锁，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.create_table(
        "session_contexts",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="上下文ID"),
        sa.Column("session_id", sa.Integer(), nullable=False, comment="所属会话ID"),
        sa.Column(
            "kind",
            sa.String(length=64),
            nullable=False,
            comment="上下文类型，如 ontology_exploration / pipeline_steward",
        ),
        sa.Column(
            "target_kind",
            sa.String(length=64),
            nullable=False,
            comment="目标类型，如 ontology_draft_version",
        ),
        sa.Column(
            "target_id",
            sa.BigInteger(),
            nullable=True,
            comment="目标ID；目标删除后保留历史",
        ),
        sa.Column(
            "state",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="该领域的小工作态：画布、canvas_version、目标摘要等",
        ),
        sa.Column(
            "state_version",
            sa.Integer(),
            server_default=sa.text("1"),
            nullable=False,
            comment="state 的结构版本，用于迁移",
        ),
        sa.Column(
            "revision",
            sa.Integer(),
            server_default=sa.text("0"),
            nullable=False,
            comment="state 的乐观锁版本，每次写入加 1",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="active",
            nullable=False,
            comment="状态: active 当前使用 / suspended 已挂起 / closed 已关闭",
        ),
        sa.Column(
            "created_by",
            sa.Integer(),
            nullable=True,
            comment="创建该上下文的用户ID",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.CheckConstraint(
            "status IN ('active', 'suspended', 'closed')",
            name="ck_session_contexts_status",
        ),
        sa.ForeignKeyConstraint(["session_id"], ["sessions.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="会话上下文：会话当前在哪个领域、哪个目标上工作",
    )
    op.create_index(
        op.f("ix_session_contexts_session_id"), "session_contexts", ["session_id"]
    )
    op.create_index(
        op.f("ix_session_contexts_target_id"), "session_contexts", ["target_id"]
    )
    op.create_index(op.f("ix_session_contexts_status"), "session_contexts", ["status"])
    op.create_index(
        op.f("ix_session_contexts_created_by"), "session_contexts", ["created_by"]
    )
    op.create_index(
        op.f("ix_session_contexts_is_deleted"), "session_contexts", ["is_deleted"]
    )
    # 每会话至多一个 active 上下文：并行工作靠多会话。
    op.create_index(
        "uq_session_contexts_active_session",
        "session_contexts",
        ["session_id"],
        unique=True,
        postgresql_where=sa.text("status = 'active' AND is_deleted = false"),
    )

    op.create_table(
        "ontology_exploration_questions",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="问题ID"),
        sa.Column(
            "context_id", sa.BigInteger(), nullable=False, comment="所属会话上下文ID"
        ),
        sa.Column(
            "kind",
            sa.String(length=16),
            nullable=False,
            comment="级别: blocking 阻塞 / advisory 建议",
        ),
        sa.Column("question", sa.Text(), nullable=False, comment="问题原文"),
        sa.Column(
            "fingerprint",
            sa.String(length=64),
            nullable=False,
            comment="归一化问题文本的指纹，用于同题去重",
        ),
        sa.Column(
            "metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="问题指向的画布元素：kind / id / name",
        ),
        sa.Column(
            "options",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="候选答案，前端直接点选",
        ),
        sa.Column(
            "suggestion",
            sa.Text(),
            server_default="",
            nullable=False,
            comment="助手建议答案",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="open",
            nullable=False,
            comment="状态",
        ),
        sa.Column("answer", sa.Text(), nullable=True, comment="用户给出的答案"),
        sa.Column("resolved_by", sa.Integer(), nullable=True, comment="销账用户ID"),
        sa.Column(
            "resolved_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="销账时间",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.CheckConstraint(
            "kind IN ('blocking', 'advisory')",
            name="ck_exploration_questions_kind",
        ),
        sa.CheckConstraint(
            "status IN ('open', 'resolved', 'dismissed')",
            name="ck_exploration_questions_status",
        ),
        sa.ForeignKeyConstraint(
            ["context_id"], ["session_contexts.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["resolved_by"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="业务澄清账本：阻塞 / 建议两级问题",
    )
    op.create_index(
        op.f("ix_ontology_exploration_questions_context_id"),
        "ontology_exploration_questions",
        ["context_id"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_questions_status"),
        "ontology_exploration_questions",
        ["status"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_questions_is_deleted"),
        "ontology_exploration_questions",
        ["is_deleted"],
    )
    op.create_index(
        "uq_ontology_exploration_questions_fingerprint",
        "ontology_exploration_questions",
        ["context_id", "fingerprint"],
        unique=True,
    )

    op.add_column(
        "session_turns",
        sa.Column(
            "context_id",
            sa.BigInteger(),
            nullable=True,
            comment="执行该回合时所属的会话上下文ID；切换上下文后历史回合仍指向旧上下文",
        ),
    )
    op.create_foreign_key(
        "session_turns_context_id_fkey",
        "session_turns",
        "session_contexts",
        ["context_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index(
        op.f("ix_session_turns_context_id"), "session_turns", ["context_id"]
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_index(op.f("ix_session_turns_context_id"), table_name="session_turns")
    op.drop_constraint(
        "session_turns_context_id_fkey", "session_turns", type_="foreignkey"
    )
    op.drop_column("session_turns", "context_id")
    op.drop_table("ontology_exploration_questions")
    op.drop_table("session_contexts")
