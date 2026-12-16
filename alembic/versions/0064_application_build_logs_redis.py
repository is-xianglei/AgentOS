"""移除已改由 Redis Streams 承载的应用构建 MinIO 日志前缀。

Revision ID: 0064_application_logs_redis
Revises: 0063_application_runtime_worker
"""

import sqlalchemy as sa

from alembic import op

revision = "0064_application_logs_redis"
down_revision = "0063_application_runtime_worker"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(
        "application_builds_log_storage_prefix_key",
        "application_builds",
        type_="unique",
    )
    op.drop_column("application_builds", "log_storage_prefix")


def downgrade() -> None:
    op.add_column(
        "application_builds",
        sa.Column("log_storage_prefix", sa.Text(), nullable=True, comment="构建日志的 MinIO 对象键前缀"),
    )
    op.execute(
        """
        UPDATE application_builds AS builds
        SET log_storage_prefix = 'application/workspace/' || applications.workspace_id
            || '/build/' || builds.id || '/logs/'
        FROM applications
        WHERE applications.id = builds.application_id
        """
    )
    op.alter_column(
        "application_builds",
        "log_storage_prefix",
        existing_type=sa.Text(),
        nullable=False,
    )
    op.create_unique_constraint(
        "application_builds_log_storage_prefix_key",
        "application_builds",
        ["log_storage_prefix"],
    )
