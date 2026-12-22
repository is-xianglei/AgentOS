"""部门编码与同级名称唯一。"""

from alembic import op


revision = "0006_department_uniqueness"
down_revision = "0005_auth_sessions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index(
        "uq_departments_workspace_code",
        "departments",
        ["workspace_id", "code"],
        unique=True,
        schema="organization",
        postgresql_where="NOT is_deleted AND code IS NOT NULL",
    )
    op.create_index(
        "uq_departments_workspace_root_name",
        "departments",
        ["workspace_id", "name"],
        unique=True,
        schema="organization",
        postgresql_where="NOT is_deleted AND parent_id IS NULL",
    )
    op.create_index(
        "uq_departments_workspace_parent_name",
        "departments",
        ["workspace_id", "parent_id", "name"],
        unique=True,
        schema="organization",
        postgresql_where="NOT is_deleted AND parent_id IS NOT NULL",
    )


def downgrade() -> None:
    op.drop_index(
        "uq_departments_workspace_parent_name",
        table_name="departments",
        schema="organization",
    )
    op.drop_index(
        "uq_departments_workspace_root_name",
        table_name="departments",
        schema="organization",
    )
    op.drop_index(
        "uq_departments_workspace_code",
        table_name="departments",
        schema="organization",
    )
