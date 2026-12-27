"""为数据任务增加单次读取行数上限及同水位续读位置。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0014_task_run_row_limit"
down_revision = "0013_pipeline_run_trigger"
branch_labels = None
depends_on = None

_SCHEMA = "pipeline"


def upgrade() -> None:
    # 存量任务不限制读取行数，旧水位也无法可靠推断末行主键。
    op.add_column(
        "pipeline_tasks",
        sa.Column(
            "max_rows_per_run",
            sa.Integer(),
            nullable=True,
            comment="每次运行最多读取的行数，空值表示不限制",
        ),
        schema=_SCHEMA,
    )
    op.add_column(
        "pipeline_tasks",
        sa.Column(
            "cursor_key",
            JSONB(none_as_null=True),
            nullable=True,
            comment="上次成功读取的末行主键值，按发布契约主键顺序排列，供同水位续读，空值表示无额外位置",
        ),
        schema=_SCHEMA,
    )
    op.create_check_constraint(
        "ck_pipeline_tasks_max_rows_per_run",
        "pipeline_tasks",
        "max_rows_per_run IS NULL OR max_rows_per_run > 0",
        schema=_SCHEMA,
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_pipeline_tasks_max_rows_per_run", "pipeline_tasks", schema=_SCHEMA, type_="check"
    )
    op.drop_column("pipeline_tasks", "cursor_key", schema=_SCHEMA)
    op.drop_column("pipeline_tasks", "max_rows_per_run", schema=_SCHEMA)
