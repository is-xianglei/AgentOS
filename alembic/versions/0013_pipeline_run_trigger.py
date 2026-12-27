"""为数据任务增加调度计划版本，并按任务和触发标识去重运行。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0013_pipeline_run_trigger"
down_revision = "0012_sql_pipeline_engine"
branch_labels = None
depends_on = None

_SCHEMA = "pipeline"


def upgrade() -> None:
    op.add_column(
        "pipeline_tasks",
        sa.Column(
            "schedule_version",
            sa.Integer(),
            nullable=False,
            server_default="1",
            comment="调度计划版本，用于识别过期的定时触发",
        ),
        schema=_SCHEMA,
    )
    op.add_column(
        "pipeline_runs",
        sa.Column(
            "trigger_id",
            sa.String(200),
            nullable=True,
            comment="任务内唯一的触发标识，消息重投时复用，历史运行可为空",
        ),
        schema=_SCHEMA,
    )
    # 既有运行没有可靠的触发标识，保留 NULL，允许同一任务拥有多条历史运行。
    op.create_index(
        "uq_pipeline_runs_task_trigger",
        "pipeline_runs",
        ["task_id", "trigger_id"],
        unique=True,
        schema=_SCHEMA,
    )
    op.alter_column(
        "pipeline_runs",
        "stats",
        schema=_SCHEMA,
        existing_type=JSONB(),
        existing_nullable=False,
        comment=(
            "运行统计及快照。triggered_by 中的任务ID关联 pipeline_tasks.id 主键，"
            "triggered_by_user_id 关联 users.id 主键，"
            "config_snapshot.pipeline_id 关联 pipelines.id 主键，"
            "baseline_dataset_id、curated_dataset_id 及其列表关联 datasets.id 主键，"
            "baseline_version_id 和输出的 dataset_version_id 关联 dataset_versions.id 主键，"
            "sql_execution.data_source_id 关联 data_sources.id 主键，"
            "n8n_execution.file_asset_ids 关联 pipeline_file_assets.id 主键"
        ),
    )


def downgrade() -> None:
    op.alter_column(
        "pipeline_runs",
        "stats",
        schema=_SCHEMA,
        existing_type=JSONB(),
        existing_nullable=False,
        comment=(
            "运行统计，含引擎执行信息、行数、产物与输出样本。"
            "curated_dataset_id 及其列表关联 datasets.id 主键，"
            "n8n_execution.file_asset_ids 关联 pipeline_file_assets.id 主键"
        ),
    )
    op.drop_index("uq_pipeline_runs_task_trigger", table_name="pipeline_runs", schema=_SCHEMA)
    op.drop_column("pipeline_runs", "trigger_id", schema=_SCHEMA)
    op.drop_column("pipeline_tasks", "schedule_version", schema=_SCHEMA)
