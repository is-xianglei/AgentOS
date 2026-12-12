"""业务探索草稿转换结果留档表（docs/ontology-exploration-design.html E3）。

每次从画布生成草稿时新增一行，只有最新一份 pending；applied 后记录写入的版本 ID；
discarded 时只改状态，不删除记录。

Revision ID: 0055_exploration_drafts
Revises: 0054_exploration_documents
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0055_exploration_drafts"
down_revision = "0054_exploration_documents"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ontology_exploration_drafts",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="留档ID"),
        sa.Column("context_id", sa.BigInteger(), nullable=False, comment="所属会话上下文ID"),
        sa.Column("version", sa.Integer(), nullable=False, comment="同一上下文内的版本号，从 1 递增"),
        sa.Column(
            "document_id",
            sa.BigInteger(),
            nullable=True,
            comment="生成时所用的需求文档ID",
        ),
        sa.Column(
            "canvas_fingerprint",
            sa.String(length=64),
            nullable=False,
            comment="生成时的画布指纹",
        ),
        sa.Column(
            "document_fingerprint",
            sa.String(length=64),
            nullable=False,
            comment="生成时的需求文档指纹",
        ),
        sa.Column(
            "snapshot",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="转换得到的快照元素（object_types / link_types / actions / functions / sentinels）",
        ),
        sa.Column(
            "id_map",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="画布元素 seed → UUID 映射，用于重复运行时保持 ID 稳定",
        ),
        sa.Column(
            "created_items",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="已生成的元素列表（带来源说明）",
        ),
        sa.Column(
            "skipped_items",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="跳过的元素列表（带跳过原因）",
        ),
        sa.Column(
            "warnings",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="警告信息（类型退回 / 自动修复）",
        ),
        sa.Column(
            "conflicts",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="冲突项（同名元素跳过说明）",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default="pending",
            nullable=False,
            comment="pending 待应用 / applied 已应用 / discarded 已丢弃",
        ),
        sa.Column(
            "target_version_id",
            sa.BigInteger(),
            nullable=True,
            comment="应用后写入的本体草稿版本ID",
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
            "status IN ('pending', 'applied', 'discarded')",
            name="ck_exploration_drafts_status",
        ),
        sa.ForeignKeyConstraint(
            ["context_id"], ["session_contexts.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["document_id"],
            ["ontology_exploration_documents.id"],
            ondelete="SET NULL",
        ),
        sa.ForeignKeyConstraint(["created_by"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="业务探索草稿转换结果留档",
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_context_id"),
        "ontology_exploration_drafts",
        ["context_id"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_document_id"),
        "ontology_exploration_drafts",
        ["document_id"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_status"),
        "ontology_exploration_drafts",
        ["status"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_target_version_id"),
        "ontology_exploration_drafts",
        ["target_version_id"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_created_by"),
        "ontology_exploration_drafts",
        ["created_by"],
    )
    op.create_index(
        op.f("ix_ontology_exploration_drafts_is_deleted"),
        "ontology_exploration_drafts",
        ["is_deleted"],
    )
    op.create_index(
        "uq_ontology_exploration_drafts_context_version",
        "ontology_exploration_drafts",
        ["context_id", "version"],
        unique=True,
    )


def downgrade() -> None:
    op.drop_table("ontology_exploration_drafts")
