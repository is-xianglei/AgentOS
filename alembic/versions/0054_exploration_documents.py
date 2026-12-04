"""业务澄清需求文档版本表（docs/ontology-exploration-design.html E2）。

同一个 session_context 内版本递增，只有最新一份 current，旧的转 superseded；canvas_fingerprint 用于
判断画布变化后文档是否过期。只建新表，不改已有数据。

Revision ID: 0054_exploration_documents
Revises: 0053_session_contexts
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0054_exploration_documents"
down_revision = "0053_session_contexts"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ontology_exploration_documents",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="文档ID"),
        sa.Column(
            "context_id", sa.BigInteger(), nullable=False, comment="所属会话上下文ID"
        ),
        sa.Column(
            "version", sa.Integer(), nullable=False, comment="同一上下文内的版本号，从 1 递增"
        ),
        sa.Column("title", sa.String(length=200), nullable=False, comment="文档标题"),
        sa.Column("markdown", sa.Text(), nullable=False, comment="Markdown 正文"),
        sa.Column(
            "canvas_fingerprint",
            sa.String(length=64),
            nullable=False,
            comment="生成时的画布指纹；与当前画布不同即已过期",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="current",
            nullable=False,
            comment="current 当前版本 / superseded 已被新版本取代",
        ),
        sa.Column(
            "forced",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="门禁未过时强制生成",
        ),
        sa.Column(
            "failed_gates",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="强制生成时未过门的快照",
        ),
        sa.Column("created_by", sa.Integer(), nullable=True, comment="生成者用户ID"),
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
            "status IN ('current', 'superseded')",
            name="ck_exploration_documents_status",
        ),
        sa.ForeignKeyConstraint(
            ["context_id"], ["session_contexts.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="业务澄清需求文档版本",
    )
    op.create_index(
        op.f("ix_ontology_exploration_documents_context_id"),
        "ontology_exploration_documents",
        ["context_id"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_documents_status"),
        "ontology_exploration_documents",
        ["status"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_documents_created_by"),
        "ontology_exploration_documents",
        ["created_by"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_documents_is_deleted"),
        "ontology_exploration_documents",
        ["is_deleted"],
    )
    op.create_index(
        "uq_ontology_exploration_documents_context_version",
        "ontology_exploration_documents",
        ["context_id", "version"],
        unique=True,
    )


def downgrade() -> None:
    op.drop_table("ontology_exploration_documents")
