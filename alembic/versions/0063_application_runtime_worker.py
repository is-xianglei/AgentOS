"""为应用模板构建和异步 Worker 补齐运行时状态与租约字段。

Revision ID: 0063_application_runtime_worker
Revises: 0062_application_initial_release
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0063_application_runtime_worker"
down_revision = "0062_application_initial_release"
branch_labels = None
depends_on = None


_BUILD_PHASES = (
    "creating_sandbox",
    "initializing",
    "snapshotting_source",
    "installing_dependencies",
    "starting_dev_server",
    "checking",
    "building_frontend",
    "packaging",
    "uploading_preview",
)


def upgrade() -> None:
    op.alter_column(
        "application_builds",
        "revision_id",
        existing_type=sa.BigInteger(),
        nullable=True,
        comment="构建使用的草稿修订 ID，空表示镜像模板",
    )
    op.add_column(
        "application_builds",
        sa.Column("source_artifact_id", sa.BigInteger(), nullable=True, comment="本次构建固定的全量源码制品 ID"),
    )
    op.add_column(
        "application_builds",
        sa.Column("lease_owner", sa.String(length=128), nullable=True, comment="当前构建租约持有者"),
    )
    op.add_column(
        "application_builds",
        sa.Column("error_message", sa.Text(), nullable=True, comment="构建失败的用户可读说明"),
    )
    op.create_foreign_key(
        "fk_application_builds_application_id",
        "application_builds",
        "applications",
        ["application_id"],
        ["id"],
        ondelete="RESTRICT",
    )
    op.create_foreign_key(
        "fk_application_builds_source",
        "application_builds",
        "application_artifacts",
        ["application_id", "source_artifact_id"],
        ["application_id", "id"],
        ondelete="RESTRICT",
    )
    op.drop_constraint("ck_application_builds_phase", "application_builds", type_="check")
    op.create_check_constraint(
        "ck_application_builds_phase",
        "application_builds",
        "phase IN (" + ", ".join(f"'{phase}'" for phase in _BUILD_PHASES) + ")",
    )
    op.drop_index("uq_application_builds_reusable", table_name="application_builds")
    op.create_index(
        "uq_application_builds_reusable",
        "application_builds",
        ["application_id", sa.text("coalesce(revision_id, 0)"), "input_hash"],
        unique=True,
        postgresql_where=sa.text(
            "status IN ('queued', 'running', 'succeeded') AND is_deleted = false"
        ),
    )
    op.create_unique_constraint(
        "uq_application_builds_application_id",
        "application_builds",
        ["application_id", "id"],
    )

    op.create_table(
        "application_runtimes",
        sa.Column("application_id", sa.BigInteger(), nullable=False, comment="应用 ID（关联 applications.id 主键）"),
        sa.Column("latest_build_id", sa.BigInteger(), nullable=True, comment="最近排队构建 ID（关联 application_builds.id 主键）"),
        sa.Column("target_revision_id", sa.BigInteger(), nullable=True, comment="最近构建目标修订 ID（关联 application_draft_revisions.id 主键），空表示模板"),
        sa.Column("status", sa.String(length=24), server_default="queued", nullable=False, comment="最近构建状态"),
        sa.Column("phase", sa.String(length=32), nullable=True, comment="最近构建阶段"),
        sa.Column("active_artifact_id", sa.BigInteger(), nullable=True, comment="当前活跃预览制品 ID（关联 application_artifacts.id 主键）"),
        sa.Column("active_build_id", sa.BigInteger(), nullable=True, comment="当前活跃预览构建 ID（关联 application_builds.id 主键）"),
        sa.Column("candidate_artifact_id", sa.BigInteger(), nullable=True, comment="待确认的候选预览制品 ID（关联 application_artifacts.id 主键）"),
        sa.Column("candidate_build_id", sa.BigInteger(), nullable=True, comment="待确认的候选预览构建 ID（关联 application_builds.id 主键）"),
        sa.Column("error_code", sa.String(length=64), nullable=True, comment="最近构建失败错误码"),
        sa.Column("error_message", sa.Text(), nullable=True, comment="最近构建失败的用户可读说明"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False, comment="创建时间"),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False, comment="更新时间"),
        sa.Column("is_deleted", sa.Boolean(), server_default=sa.false(), nullable=False, comment="软删除标记: false 有效 / true 已删除"),
        sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True, comment="软删除时间, 空表示未删除"),
        sa.CheckConstraint("status IN ('queued', 'building', 'candidate_ready', 'ready', 'failed')", name="ck_application_runtimes_status"),
        sa.CheckConstraint("(status = 'failed') = (error_code IS NOT NULL)", name="ck_application_runtimes_error"),
        sa.CheckConstraint(
            "phase IS NULL OR phase IN (" + ", ".join(f"'{phase}'" for phase in _BUILD_PHASES) + ")",
            name="ck_application_runtimes_phase",
        ),
        sa.ForeignKeyConstraint(["application_id"], ["applications.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "latest_build_id"], ["application_builds.application_id", "application_builds.id"], name="fk_application_runtimes_latest_build", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "target_revision_id"], ["application_draft_revisions.application_id", "application_draft_revisions.id"], name="fk_application_runtimes_target_revision", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "active_artifact_id"], ["application_artifacts.application_id", "application_artifacts.id"], name="fk_application_runtimes_active_artifact", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "candidate_artifact_id"], ["application_artifacts.application_id", "application_artifacts.id"], name="fk_application_runtimes_candidate_artifact", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "active_build_id"], ["application_builds.application_id", "application_builds.id"], name="fk_application_runtimes_active_build", ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["application_id", "candidate_build_id"], ["application_builds.application_id", "application_builds.id"], name="fk_application_runtimes_candidate_build", ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("application_id"),
        comment="应用开发运行状态及可预览制品指针",
    )
    op.create_index("ix_application_runtimes_updated", "application_runtimes", ["updated_at"])


def downgrade() -> None:
    template_build_count = op.get_bind().execute(
        sa.text("SELECT count(*) FROM application_builds WHERE revision_id IS NULL")
    ).scalar_one()
    if template_build_count:
        raise RuntimeError(
            "存在镜像模板构建记录，无法降级到不支持 revision_id 为空的数据库结构"
        )

    op.drop_index("ix_application_runtimes_updated", table_name="application_runtimes")
    op.drop_table("application_runtimes")
    op.drop_constraint(
        "uq_application_builds_application_id", "application_builds", type_="unique"
    )
    op.drop_index("uq_application_builds_reusable", table_name="application_builds")
    op.create_index(
        "uq_application_builds_reusable",
        "application_builds",
        ["application_id", "revision_id", "input_hash"],
        unique=True,
        postgresql_where=sa.text(
            "status IN ('queued', 'running', 'succeeded') AND is_deleted = false"
        ),
    )
    op.drop_constraint("ck_application_builds_phase", "application_builds", type_="check")
    op.create_check_constraint(
        "ck_application_builds_phase",
        "application_builds",
        "phase IN ('restoring_source', 'installing_dependencies', 'building_frontend', 'uploading_preview')",
    )
    op.drop_constraint("fk_application_builds_source", "application_builds", type_="foreignkey")
    op.drop_constraint("fk_application_builds_application_id", "application_builds", type_="foreignkey")
    op.drop_column("application_builds", "error_message")
    op.drop_column("application_builds", "lease_owner")
    op.drop_column("application_builds", "source_artifact_id")
    op.alter_column("application_builds", "revision_id", existing_type=sa.BigInteger(), nullable=False)
