"""持久化应用构建的结构化诊断。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0003_application_diagnostics"
down_revision = "0002_application_versions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "application_builds",
        sa.Column(
            "diagnostics",
            JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
            comment="构建诊断列表，包含阶段、文件、行列号、错误码和消息",
        ),
        schema="application",
    )
    op.alter_column(
        "application_builds",
        "diagnostics",
        schema="application",
        server_default=None,
    )
    op.create_check_constraint(
        "ck_application_builds_diagnostics",
        "application_builds",
        "jsonb_typeof(diagnostics) = 'array'",
        schema="application",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_application_builds_diagnostics", "application_builds", schema="application"
    )
    op.drop_column("application_builds", "diagnostics", schema="application")
