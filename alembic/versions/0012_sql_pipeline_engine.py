"""允许流水线使用 SQL 查询引擎。"""

from uuid import uuid4

import sqlalchemy as sa

from alembic import op

revision = "0012_sql_pipeline_engine"
down_revision = "0011_pipeline_data_sources"
branch_labels = None
depends_on = None


def upgrade() -> None:
    connection = op.get_bind()
    for code, name in (
        ("datasource.read", "查看外部数据库数据源"),
        ("datasource.manage", "管理外部数据库连接与授权"),
        ("datasource.use", "使用已授权的外部数据库连接"),
    ):
        permission_id = connection.scalar(
            sa.text("SELECT id FROM permission.permissions WHERE code = :code"), {"code": code}
        )
        if permission_id is None:
            permission_id = uuid4()
            connection.execute(
                sa.text(
                    "INSERT INTO permission.permissions (id, code, category, name, delegable) "
                    "VALUES (:id, :code, '数据源', :name, true)"
                ),
                {"id": permission_id, "code": code, "name": name},
            )
        connection.execute(
            sa.text(
                "INSERT INTO permission.role_permissions (id, role_id, permission_id) "
                "SELECT :id, role.id, :permission_id FROM permission.roles AS role "
                "WHERE role.code = 'admin' AND NOT role.is_deleted "
                "AND NOT EXISTS (SELECT 1 FROM permission.role_permissions AS rp "
                "WHERE rp.role_id = role.id AND rp.permission_id = :permission_id)"
            ),
            {"id": uuid4(), "permission_id": permission_id},
        )
    op.drop_constraint("ck_pipelines_engine", "pipelines", schema="pipeline", type_="check")
    op.create_check_constraint(
        "ck_pipelines_engine",
        "pipelines",
        "engine IN ('n8n', 'python', 'sql')",
        schema="pipeline",
    )


def downgrade() -> None:
    connection = op.get_bind()
    sql_pipeline_exists = connection.scalar(
        sa.text("SELECT EXISTS (SELECT 1 FROM pipeline.pipelines WHERE engine = 'sql')")
    )
    if sql_pipeline_exists:
        raise RuntimeError("仍存在 SQL 流水线，无法降级引擎约束")
    connection.execute(
        sa.text(
            "DELETE FROM permission.role_permissions WHERE permission_id IN "
            "(SELECT id FROM permission.permissions WHERE code IN "
            "('datasource.read', 'datasource.manage', 'datasource.use'))"
        )
    )
    connection.execute(
        sa.text(
            "DELETE FROM permission.permissions WHERE code IN "
            "('datasource.read', 'datasource.manage', 'datasource.use')"
        )
    )
    op.drop_constraint("ck_pipelines_engine", "pipelines", schema="pipeline", type_="check")
    op.create_check_constraint(
        "ck_pipelines_engine",
        "pipelines",
        "engine IN ('n8n', 'python')",
        schema="pipeline",
    )
