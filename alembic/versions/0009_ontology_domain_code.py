"""增加本体领域编码。"""

from alembic import op
import sqlalchemy as sa


revision = "0009_ontology_domain_code"
down_revision = "0008_workspace_invitation_token"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # 旧领域由本体创建流程按名称自动生成，编码保持可空以兼容历史数据和旧客户端。
    op.add_column(
        "ontology_domains",
        sa.Column(
            "code",
            sa.String(length=32),
            nullable=True,
            comment="领域编码，工作区内有效领域唯一；历史领域可为空",
        ),
        schema="ontology",
    )
    op.create_index(
        "uq_ontology_domains_active_workspace_code",
        "ontology_domains",
        ["workspace_id", sa.text("lower(code)")],
        unique=True,
        schema="ontology",
        postgresql_where=sa.text("is_deleted = false AND code IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "uq_ontology_domains_active_workspace_code",
        table_name="ontology_domains",
        schema="ontology",
    )
    op.drop_column("ontology_domains", "code", schema="ontology")
