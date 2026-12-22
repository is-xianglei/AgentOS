"""增加对象字段映射历史知识库。"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import UUID


revision = "0004_mapping_knowledge"
down_revision = "0003_application_diagnostics"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "mapping_knowledge_entries",
        sa.Column("id", UUID(as_uuid=True), nullable=False, comment="映射知识条目ID"),
        sa.Column(
            "column_key", sa.String(length=200), nullable=False, comment="归一化数据字段名"
        ),
        sa.Column(
            "display_name",
            sa.String(length=200),
            nullable=False,
            server_default="",
            comment="数据字段显示名称",
        ),
        sa.Column(
            "col_type", sa.String(length=64), nullable=False, comment="数据字段逻辑类型"
        ),
        sa.Column(
            "object_name", sa.String(length=200), nullable=False, comment="对象实体语义名称"
        ),
        sa.Column(
            "property_name",
            sa.String(length=200),
            nullable=False,
            comment="对象属性语义名称",
        ),
        sa.Column(
            "confirm_count",
            sa.Integer(),
            nullable=False,
            server_default="1",
            comment="人工确认次数",
        ),
        sa.Column(
            "last_confirmed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="最近一次人工确认时间",
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="创建时间",
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
            comment="更新时间",
        ),
        sa.Column(
            "is_deleted",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
            comment="软删除标记: false 有效 / true 已删除",
        ),
        sa.Column(
            "deleted_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="软删除时间, 空表示未删除",
        ),
        sa.CheckConstraint("confirm_count >= 1", name="ck_mapping_knowledge_entries_confirm_count"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "column_key",
            "display_name",
            "col_type",
            "object_name",
            "property_name",
            name="uq_mapping_knowledge_entries_anchor",
        ),
        schema="ontology",
        comment="人工确认的数据字段映射知识库",
    )
    op.create_index(
        "ix_mapping_knowledge_entries_column_key",
        "mapping_knowledge_entries",
        ["column_key"],
        schema="ontology",
    )
    op.create_index(
        "ix_mapping_knowledge_entries_display_name",
        "mapping_knowledge_entries",
        ["display_name"],
        schema="ontology",
    )
    op.create_index(
        "ix_mapping_knowledge_entries_is_deleted",
        "mapping_knowledge_entries",
        ["is_deleted"],
        schema="ontology",
    )


def downgrade() -> None:
    op.drop_index(
        "ix_mapping_knowledge_entries_is_deleted",
        table_name="mapping_knowledge_entries",
        schema="ontology",
    )
    op.drop_index(
        "ix_mapping_knowledge_entries_display_name",
        table_name="mapping_knowledge_entries",
        schema="ontology",
    )
    op.drop_index(
        "ix_mapping_knowledge_entries_column_key",
        table_name="mapping_knowledge_entries",
        schema="ontology",
    )
    op.drop_table("mapping_knowledge_entries", schema="ontology")
