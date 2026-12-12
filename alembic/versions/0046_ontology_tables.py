"""本体模型：ontology（建模与版本）、ontology_runtime（运行态）、dataset（数据资产）三个域的 27 张表，
以及成品数据集物理表所在的 lake schema（docs/ontology-design.html）。

只建新表，不动已有数据。downgrade 删全部表和 lake schema，本体、实例与数据集内容随之丢失。

Revision ID: 0046_ontology_tables
Revises: 0045_session_sandboxes
"""

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "0046_ontology_tables"
down_revision = "0045_session_sandboxes"
branch_labels = None
depends_on = None

# 建新表不重写已有数据；外键要对父表取 SHARE ROW EXCLUSIVE，等锁有上界，撞上长事务时失败重试。
_LOCK_TIMEOUT = "SET LOCAL lock_timeout = '5s'"


def upgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    # 成品数据集物理表 lake.ds_{id} 的 schema；表本身由 dataset 域运行时建（D14）。
    op.execute("CREATE SCHEMA IF NOT EXISTS lake")
    op.create_table(
        "dataset_write_locks",
        sa.Column("lock_key", sa.String(length=100), nullable=False, comment="锁键，如 dataset:42"),
        sa.Column("owner", sa.String(length=64), nullable=False, comment="持有者（进程和请求）"),
        sa.Column("acquired_at", sa.DateTime(timezone=True), nullable=False, comment="获取时间"),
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
        sa.PrimaryKeyConstraint("lock_key"),
        comment="数据集写锁表",
    )
    op.create_index(
        op.f("ix_dataset_write_locks_is_deleted"),
        "dataset_write_locks",
        ["is_deleted"],
        unique=False,
    )
    op.create_table(
        "datasets",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("name", sa.String(length=200), nullable=False, comment="数据集名称"),
        sa.Column(
            "kind", sa.String(length=16), nullable=False, comment="类型：raw 原始 / curated 成品"
        ),
        sa.Column(
            "source",
            sa.String(length=16),
            nullable=False,
            comment="来源：upload / manual / sync / pipeline",
        ),
        sa.Column(
            "primary_key",
            sa.String(length=255),
            server_default="",
            nullable=False,
            comment="主键契约；复合主键用逗号分隔",
        ),
        sa.Column(
            "columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="最新版本的列定义：[{name, display_name, type, nullable, is_primary_key}]",
        ),
        sa.Column(
            "lake_table",
            sa.String(length=63),
            nullable=True,
            comment="成品数据集的物理表名，如 lake.ds_42",
        ),
        sa.Column(
            "lake_columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="成品数据集的 {逻辑列名: 物理列名}",
        ),
        sa.Column(
            "write_mode",
            sa.String(length=16),
            nullable=True,
            comment="成品数据集出新版本时的写入方式",
        ),
        sa.Column(
            "quality_score", sa.Numeric(precision=5, scale=2), nullable=True, comment="质量分 0~100"
        ),
        sa.Column(
            "connection_name",
            sa.String(length=200),
            server_default="",
            nullable=False,
            comment="同步来源的展示名",
        ),
        sa.Column(
            "producer_pipeline_id", sa.BigInteger(), nullable=True, comment="产出它的流水线ID"
        ),
        sa.Column("output_key", sa.String(length=100), nullable=True, comment="流水线输出口"),
        sa.Column("latest_version_id", sa.BigInteger(), nullable=True, comment="最新版本ID"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
        sa.CheckConstraint("kind IN ('raw', 'curated')", name="ck_datasets_kind"),
        sa.CheckConstraint(
            "source IN ('upload', 'manual', 'sync', 'pipeline')", name="ck_datasets_source"
        ),
        sa.CheckConstraint(
            "write_mode IS NULL OR write_mode IN ('overwrite', 'append', 'upsert', 'append_dedup')",
            name="ck_datasets_write_mode",
        ),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="数据集表",
    )
    op.create_index(op.f("ix_datasets_is_deleted"), "datasets", ["is_deleted"], unique=False)
    op.create_index(op.f("ix_datasets_workspace_id"), "datasets", ["workspace_id"], unique=False)
    op.create_index(
        "uq_datasets_active_workspace_name",
        "datasets",
        ["workspace_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_table(
        "ontology_domains",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="领域ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("name", sa.String(length=64), nullable=False, comment="领域名称"),
        sa.Column("description", sa.Text(), server_default="", nullable=False, comment="领域说明"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体业务领域表",
    )
    op.create_index(
        op.f("ix_ontology_domains_is_deleted"), "ontology_domains", ["is_deleted"], unique=False
    )
    op.create_index(
        op.f("ix_ontology_domains_workspace_id"), "ontology_domains", ["workspace_id"], unique=False
    )
    op.create_index(
        "uq_ontology_domains_active_workspace_name",
        "ontology_domains",
        ["workspace_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_table(
        "dataset_versions",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="版本ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="所属数据集ID"),
        sa.Column("version_no", sa.Integer(), nullable=False, comment="版本号，从 1 开始"),
        sa.Column("rowcount", sa.Integer(), server_default="0", nullable=False, comment="行数"),
        sa.Column("checksum", sa.String(length=64), nullable=False, comment="内容哈希"),
        sa.Column(
            "columns",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="该版本的列定义",
        ),
        sa.Column(
            "data_blob",
            sa.LargeBinary(),
            nullable=True,
            comment="上传和人工数据集的版本内容（Parquet）",
        ),
        sa.Column("data_size", sa.BigInteger(), nullable=True, comment="data_blob 的字节数"),
        sa.Column(
            "storage_uri",
            sa.String(length=500),
            nullable=True,
            comment="非结构化文件的位置（预留）",
        ),
        sa.Column(
            "review_status", sa.String(length=16), nullable=False, comment="成品数据集的审核状态"
        ),
        sa.Column("reviewed_by_user_id", sa.Integer(), nullable=True, comment="审核人用户ID"),
        sa.Column("reviewed_at", sa.DateTime(timezone=True), nullable=True, comment="审核时间"),
        sa.Column("review_note", sa.Text(), nullable=True, comment="审核意见"),
        sa.Column(
            "processed_at", sa.DateTime(timezone=True), nullable=True, comment="处理完成时间"
        ),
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
            "review_status IN ('not_required', 'pending_review', 'approved', 'rejected')",
            name="ck_dataset_versions_review_status",
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["reviewed_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="数据集版本表",
    )
    op.create_index(
        op.f("ix_dataset_versions_is_deleted"), "dataset_versions", ["is_deleted"], unique=False
    )
    op.create_index(
        "uq_dataset_versions_dataset_no",
        "dataset_versions",
        ["dataset_id", "version_no"],
        unique=True,
    )
    op.create_table(
        "ontologies",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="本体ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column(
            "domain_id", sa.BigInteger(), nullable=False, comment="所属领域ID，接口输出领域名称"
        ),
        sa.Column("name", sa.String(length=128), nullable=False, comment="本体名称"),
        sa.Column("description", sa.Text(), server_default="", nullable=False, comment="本体描述"),
        sa.Column(
            "icon", sa.String(length=64), nullable=True, comment="图标名，如 i-lucide-wrench"
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            comment="状态：draft / published / archived，首次发布后为 published",
        ),
        sa.Column(
            "build_mode",
            sa.String(length=16),
            server_default="manual",
            nullable=False,
            comment="构建方式：manual / import / assistant",
        ),
        sa.Column(
            "current_release_id",
            sa.BigInteger(),
            nullable=True,
            comment="当前发布指针，运行态读写只认它",
        ),
        sa.Column(
            "projection_status",
            sa.String(length=16),
            server_default="ready",
            nullable=False,
            comment="Neo4j 投影围栏：ready / projecting / failed / repair_required",
        ),
        sa.Column("projection_error", sa.Text(), nullable=True, comment="最近一次投影失败的原因"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
            "projection_status IN ('ready', 'projecting', 'failed', 'repair_required')",
            name="ck_ontologies_projection_status",
        ),
        sa.CheckConstraint(
            "status IN ('draft', 'published', 'archived')", name="ck_ontologies_status"
        ),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["domain_id"], ["ontology_domains.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体表",
    )
    op.create_index(op.f("ix_ontologies_domain_id"), "ontologies", ["domain_id"], unique=False)
    op.create_index(op.f("ix_ontologies_is_deleted"), "ontologies", ["is_deleted"], unique=False)
    op.create_index(
        "ix_ontologies_workspace_updated",
        "ontologies",
        ["workspace_id", "updated_at"],
        unique=False,
    )
    op.create_index(
        "uq_ontologies_active_workspace_name",
        "ontologies",
        ["workspace_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_table(
        "pipelines",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="流水线ID"),
        sa.Column("workspace_id", sa.Integer(), nullable=False, comment="所属工作区ID"),
        sa.Column("name", sa.String(length=200), nullable=False, comment="流水线名称"),
        sa.Column(
            "domain", sa.String(length=64), server_default="", nullable=False, comment="业务领域"
        ),
        sa.Column("description", sa.Text(), server_default="", nullable=False, comment="说明"),
        sa.Column("engine", sa.String(length=16), nullable=False, comment="执行引擎：n8n / python"),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "enabled",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
            comment="是否启用",
        ),
        sa.Column("version", sa.Integer(), server_default="1", nullable=False, comment="定义版本"),
        sa.Column("source_dataset_id", sa.BigInteger(), nullable=True, comment="输入数据集ID"),
        sa.Column(
            "definition",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="流水线定义",
        ),
        sa.Column(
            "last_run_status", sa.String(length=16), nullable=True, comment="最近一次运行状态"
        ),
        sa.Column(
            "last_run_at", sa.DateTime(timezone=True), nullable=True, comment="最近一次运行时间"
        ),
        sa.Column("last_run_error", sa.Text(), nullable=True, comment="最近一次运行错误"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
        sa.CheckConstraint("engine IN ('n8n', 'python')", name="ck_pipelines_engine"),
        sa.CheckConstraint(
            "status IN ('draft', 'published', 'archived')", name="ck_pipelines_status"
        ),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["source_dataset_id"], ["datasets.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["workspace_id"], ["workspaces.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="流水线表",
    )
    op.create_index(op.f("ix_pipelines_is_deleted"), "pipelines", ["is_deleted"], unique=False)
    op.create_index(op.f("ix_pipelines_workspace_id"), "pipelines", ["workspace_id"], unique=False)
    op.create_index(
        "uq_pipelines_active_workspace_name",
        "pipelines",
        ["workspace_id", "name"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_table(
        "dataset_changesets",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column("dataset_version_id", sa.BigInteger(), nullable=False, comment="版本ID"),
        sa.Column(
            "change_type", sa.String(length=16), nullable=False, comment="baseline 为首个版本"
        ),
        sa.Column(
            "added_count", sa.Integer(), server_default="0", nullable=False, comment="新增行数"
        ),
        sa.Column(
            "updated_count", sa.Integer(), server_default="0", nullable=False, comment="修改行数"
        ),
        sa.Column(
            "deleted_count", sa.Integer(), server_default="0", nullable=False, comment="删除行数"
        ),
        sa.Column("checksum", sa.String(length=64), nullable=False, comment="变更内容的哈希"),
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
            "change_type IN ('baseline', 'run')", name="ck_dataset_changesets_change_type"
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"], ["dataset_versions.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="成品数据集变更集表",
    )
    op.create_index(
        op.f("ix_dataset_changesets_dataset_id"), "dataset_changesets", ["dataset_id"], unique=False
    )
    op.create_index(
        op.f("ix_dataset_changesets_is_deleted"), "dataset_changesets", ["is_deleted"], unique=False
    )
    op.create_index(
        "uq_dataset_changesets_version", "dataset_changesets", ["dataset_version_id"], unique=True
    )
    op.create_table(
        "dataset_version_events",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="事件ID"),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column("dataset_version_id", sa.BigInteger(), nullable=False, comment="版本ID"),
        sa.Column(
            "event_type",
            sa.String(length=24),
            nullable=False,
            comment="事件类型：version_published / review_approved",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "attempts", sa.Integer(), server_default="0", nullable=False, comment="已尝试次数"
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="允许认领的时间",
        ),
        sa.Column("claim_token", sa.String(length=36), nullable=True, comment="认领令牌"),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True, comment="认领时间"),
        sa.Column("last_error", sa.Text(), nullable=True, comment="最近一次错误"),
        sa.Column(
            "result",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="灌入结果",
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True, comment="完成时间"),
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
            "event_type IN ('version_published', 'review_approved')",
            name="ck_dataset_version_events_event_type",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'retry', 'completed')",
            name="ck_dataset_version_events_status",
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["dataset_version_id"], ["dataset_versions.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="数据集版本事件表",
    )
    op.create_index(
        "ix_dataset_version_events_claimable",
        "dataset_version_events",
        ["status", "available_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'retry', 'processing')"),
    )
    op.create_index(
        op.f("ix_dataset_version_events_dataset_id"),
        "dataset_version_events",
        ["dataset_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_dataset_version_events_is_deleted"),
        "dataset_version_events",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_dataset_version_events_version_type",
        "dataset_version_events",
        ["dataset_version_id", "event_type"],
        unique=True,
    )
    op.create_table(
        "ontology_versions",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="版本ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column(
            "version_number",
            sa.String(length=32),
            nullable=False,
            comment="版本编号：发布为 v0、v1…；草稿为 v1.1、v1.1.1…",
        ),
        sa.Column(
            "version_label",
            sa.String(length=100),
            server_default="",
            nullable=False,
            comment="版本标签",
        ),
        sa.Column(
            "description", sa.Text(), server_default="", nullable=False, comment="本次变化的目标"
        ),
        sa.Column(
            "node_kind", sa.String(length=16), nullable=False, comment="节点类型：release / draft"
        ),
        sa.Column(
            "lifecycle_status",
            sa.String(length=16),
            nullable=False,
            comment="生命周期：editing / trial_ready / released / superseded",
        ),
        sa.Column(
            "parent_version_id",
            sa.BigInteger(),
            nullable=True,
            comment="草稿：分出它的源节点；发布：上一个当前发布",
        ),
        sa.Column(
            "base_release_id",
            sa.BigInteger(),
            nullable=True,
            comment="草稿：所基于的发布；发布：指向自身",
        ),
        sa.Column(
            "promoted_from_id", sa.BigInteger(), nullable=True, comment="发布由哪个草稿晋级而来"
        ),
        sa.Column(
            "revision",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="草稿每次保存加 1；发布恒为 0",
        ),
        sa.Column(
            "snapshot",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="七类元素的整版结构",
        ),
        sa.Column(
            "snapshot_hash", sa.String(length=64), nullable=False, comment="规范化快照的 SHA-256"
        ),
        sa.Column(
            "stats",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="各集合计数，列表页直接读",
        ),
        sa.Column(
            "canvas_layout",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="画布坐标，不进哈希，不推进 revision",
        ),
        sa.Column(
            "semantic",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="业务语义层，不进哈希",
        ),
        sa.Column(
            "change_summary",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="草稿：分支时相对基线的差异；发布：影响报告",
        ),
        sa.Column(
            "published_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="发布时间，只有发布节点有值",
        ),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
            "lifecycle_status IN ('editing', 'trial_ready', 'released', 'superseded')",
            name="ck_ontology_versions_lifecycle_status",
        ),
        sa.CheckConstraint(
            "node_kind IN ('release', 'draft')", name="ck_ontology_versions_node_kind"
        ),
        sa.ForeignKeyConstraint(["base_release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["parent_version_id"], ["ontology_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["promoted_from_id"], ["ontology_versions.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="本体版本节点表",
    )
    op.create_index(
        op.f("ix_ontology_versions_base_release_id"),
        "ontology_versions",
        ["base_release_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_versions_is_deleted"), "ontology_versions", ["is_deleted"], unique=False
    )
    op.create_index(
        "ix_ontology_versions_ontology_created",
        "ontology_versions",
        ["ontology_id", "created_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_versions_parent_version_id"),
        "ontology_versions",
        ["parent_version_id"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_versions_ontology_number",
        "ontology_versions",
        ["ontology_id", "version_number"],
        unique=True,
    )
    op.create_table(
        "dataset_changeset_rows",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("changeset_id", sa.BigInteger(), nullable=False, comment="变更集ID"),
        sa.Column("row_pk", sa.Text(), nullable=False, comment="主键值；复合主键为紧凑 JSON 数组"),
        sa.Column(
            "change_type",
            sa.String(length=8),
            nullable=False,
            comment="变化类型：added / updated / deleted",
        ),
        sa.Column(
            "old_row",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="旧行",
        ),
        sa.Column(
            "new_row",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="新行",
        ),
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
            "change_type IN ('added', 'updated', 'deleted')",
            name="ck_dataset_changeset_rows_change_type",
        ),
        sa.ForeignKeyConstraint(["changeset_id"], ["dataset_changesets.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="成品数据集变更集明细表",
    )
    op.create_index(
        "ix_dataset_changeset_rows_changeset_pk",
        "dataset_changeset_rows",
        ["changeset_id", "row_pk"],
        unique=False,
    )
    op.create_index(
        op.f("ix_dataset_changeset_rows_is_deleted"),
        "dataset_changeset_rows",
        ["is_deleted"],
        unique=False,
    )
    op.create_table(
        "ontology_action_runtimes",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="所属发布ID"),
        sa.Column("action_id", sa.UUID(as_uuid=False), nullable=False, comment="快照里的动作ID"),
        sa.Column("requires_approval", sa.Boolean(), nullable=False, comment="是否需要人工审批"),
        sa.Column(
            "changed_by_user_id", sa.Integer(), nullable=True, comment="最近一次切换人用户ID"
        ),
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
        sa.ForeignKeyConstraint(["changed_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体动作审批闸门表",
    )
    op.create_index(
        op.f("ix_ontology_action_runtimes_is_deleted"),
        "ontology_action_runtimes",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_action_runtimes_release_action",
        "ontology_action_runtimes",
        ["release_id", "action_id"],
        unique=True,
    )
    op.create_table(
        "ontology_cdc_outbox",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="事件ID"),
        sa.Column(
            "chain_id",
            sa.UUID(as_uuid=False),
            nullable=False,
            comment="因果链ID；灌入时按它同步等待评估完成",
        ),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="捕获时的发布ID"),
        sa.Column("event_kind", sa.String(length=24), nullable=False, comment="事件类型"),
        sa.Column(
            "type_id", sa.UUID(as_uuid=False), nullable=True, comment="变化的对象类型或关系类型ID"
        ),
        sa.Column(
            "sentinel_id", sa.UUID(as_uuid=False), nullable=True, comment="控制事件指向的哨兵ID"
        ),
        sa.Column(
            "changed_keys",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="变化的属性键并集",
        ),
        sa.Column(
            "mapping_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="held 事件要等待的映射",
        ),
        sa.Column(
            "cascade_depth",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="动作引起的级联深度，上限 8",
        ),
        sa.Column(
            "dedupe_key",
            sa.String(length=100),
            nullable=True,
            comment="控制事件去重：<kind>:<sha256>",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "attempts",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="已尝试次数，上限 4",
        ),
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="允许认领的时间",
        ),
        sa.Column(
            "claimed_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="认领时间，900 秒后可被接管",
        ),
        sa.Column(
            "claim_token", sa.String(length=36), nullable=True, comment="认领令牌，写结果时校验"
        ),
        sa.Column("last_error", sa.Text(), nullable=True, comment="最近一次错误"),
        sa.Column(
            "result",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="评估结果",
        ),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True, comment="完成时间"),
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
            "event_kind IN ('object_change', 'link_change', 'release_activation', 'scheduled_scan', 'dynamic_activation', 'builtin_activation')",
            name="ck_ontology_cdc_outbox_event_kind",
        ),
        sa.CheckConstraint(
            "status IN ('held', 'pending', 'processing', 'retry', 'completed', 'superseded', 'dead')",
            name="ck_ontology_cdc_outbox_status",
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体 CDC outbox 表",
    )
    op.create_index(
        "ix_ontology_cdc_outbox_chain", "ontology_cdc_outbox", ["chain_id"], unique=False
    )
    op.create_index(
        "ix_ontology_cdc_outbox_claimable",
        "ontology_cdc_outbox",
        ["status", "available_at", "created_at"],
        unique=False,
        postgresql_where=sa.text("status IN ('pending', 'retry', 'processing')"),
    )
    op.create_index(
        op.f("ix_ontology_cdc_outbox_is_deleted"),
        "ontology_cdc_outbox",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_cdc_outbox_release_status",
        "ontology_cdc_outbox",
        ["ontology_id", "release_id", "status", "created_at"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_cdc_outbox_dedupe",
        "ontology_cdc_outbox",
        ["dedupe_key"],
        unique=True,
        postgresql_where=sa.text("dedupe_key IS NOT NULL"),
    )
    op.create_table(
        "ontology_dynamic_sentinels",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column(
            "sentinel_id",
            sa.UUID(as_uuid=False),
            nullable=False,
            comment="哨兵ID，不能和当前发布快照里的哨兵重复",
        ),
        sa.Column("bound_release_id", sa.BigInteger(), nullable=True, comment="绑定的发布ID"),
        sa.Column(
            "definition",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="与快照里的哨兵同形",
        ),
        sa.Column(
            "definition_revision",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="定义修订号，乐观锁",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            comment="运行状态：online / shadow / disabled",
        ),
        sa.Column(
            "enabled",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="是否启用",
        ),
        sa.Column(
            "muted",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
            comment="影子模式",
        ),
        sa.Column(
            "enable_generation",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="启用代数",
        ),
        sa.Column(
            "validation_report",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="契约校验结果",
        ),
        sa.Column(
            "last_trial_at", sa.DateTime(timezone=True), nullable=True, comment="最近一次试跑时间"
        ),
        sa.Column(
            "last_trial_release_id",
            sa.BigInteger(),
            nullable=True,
            comment="最近一次试跑所基于的发布ID",
        ),
        sa.Column(
            "last_trial_revision",
            sa.Integer(),
            nullable=True,
            comment="最近一次试跑时的 definition_revision",
        ),
        sa.Column(
            "last_trial_report",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="试跑报告",
        ),
        sa.Column("retired_at", sa.DateTime(timezone=True), nullable=True, comment="退役时间"),
        sa.Column("session_id", sa.Integer(), nullable=True, comment="创建它的 Agent 会话ID"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="创建者用户ID"),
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
            "status IN ('online', 'shadow', 'disabled')",
            name="ck_ontology_dynamic_sentinels_status",
        ),
        sa.ForeignKeyConstraint(
            ["bound_release_id"], ["ontology_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["last_trial_release_id"], ["ontology_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["session_id"], ["sessions.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体助手动态哨兵表",
    )
    op.create_index(
        op.f("ix_ontology_dynamic_sentinels_is_deleted"),
        "ontology_dynamic_sentinels",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_dynamic_sentinels_ontology_id"),
        "ontology_dynamic_sentinels",
        ["ontology_id"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_dynamic_sentinels_active_sentinel",
        "ontology_dynamic_sentinels",
        ["sentinel_id"],
        unique=True,
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.create_table(
        "ontology_facts",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="事实ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="写入时的发布ID"),
        sa.Column(
            "subject_kind",
            sa.String(length=16),
            nullable=False,
            comment="主语类型：object / link / action_log / sentinel",
        ),
        sa.Column(
            "subject_key",
            sa.String(length=64),
            nullable=False,
            comment="实例 key、关系 key、动作日志ID或哨兵ID",
        ),
        sa.Column("type_id", sa.UUID(as_uuid=False), nullable=True, comment="对象类型或关系类型ID"),
        sa.Column(
            "kind",
            sa.String(length=16),
            nullable=False,
            comment="事实类型：property / derived / link / object / decision / absence",
        ),
        sa.Column(
            "property_name",
            sa.String(length=128),
            nullable=False,
            comment="属性名；存在性事实为 exists",
        ),
        sa.Column(
            "value",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="值",
        ),
        sa.Column(
            "present",
            sa.Boolean(),
            server_default=sa.text("true"),
            nullable=False,
            comment="false 表示属性被移除，或对象已删除（墓碑）",
        ),
        sa.Column(
            "source",
            sa.String(length=200),
            nullable=False,
            comment="来源：pipeline、action://<id>、fn:<id>、user://<id>、sentinel://<id>、release://<id>",
        ),
        sa.Column("actor_user_id", sa.Integer(), nullable=True, comment="操作人用户ID"),
        sa.Column(
            "caused_by", sa.String(length=64), nullable=True, comment="起因：log:<id> 或 fact:<id>"
        ),
        sa.Column(
            "supersedes_id", sa.BigInteger(), nullable=True, comment="同一条链上的前一条事实ID"
        ),
        sa.Column(
            "derived_from",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="派生事实的输入事实ID列表",
        ),
        sa.Column(
            "seq",
            sa.Integer(),
            nullable=False,
            comment="同一 (subject_key, kind, property_name) 链内递增",
        ),
        sa.Column(
            "source_dataset_version_id", sa.BigInteger(), nullable=True, comment="来源数据版本ID"
        ),
        sa.Column(
            "recorded_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="记录时间",
        ),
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
            "kind IN ('property', 'derived', 'link', 'object', 'decision', 'absence')",
            name="ck_ontology_facts_kind",
        ),
        sa.CheckConstraint(
            "subject_kind IN ('object', 'link', 'action_log', 'sentinel')",
            name="ck_ontology_facts_subject_kind",
        ),
        sa.ForeignKeyConstraint(["actor_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["source_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="本体事实流表",
    )
    op.create_index(
        op.f("ix_ontology_facts_is_deleted"), "ontology_facts", ["is_deleted"], unique=False
    )
    op.create_index(
        "ix_ontology_facts_recorded_brin",
        "ontology_facts",
        ["recorded_at"],
        unique=False,
        postgresql_using="brin",
    )
    op.create_index(
        "ix_ontology_facts_release_kind",
        "ontology_facts",
        ["ontology_id", "release_id", "kind", "recorded_at"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_facts_subject",
        "ontology_facts",
        ["ontology_id", "subject_key", "recorded_at", "id"],
        unique=False,
    )
    op.create_table(
        "ontology_mapping_sources",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="所属发布ID"),
        sa.Column("mapping_id", sa.UUID(as_uuid=False), nullable=False, comment="快照里的映射ID"),
        sa.Column(
            "mapping_kind", sa.String(length=8), nullable=False, comment="映射类型：object / link"
        ),
        sa.Column(
            "role",
            sa.String(length=8),
            nullable=False,
            comment="数据集在映射里的角色：object / source / target / edge",
        ),
        sa.Column("dataset_id", sa.BigInteger(), nullable=False, comment="数据集ID"),
        sa.Column(
            "auto_apply_on_review",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="成品数据集审核通过后自动灌入",
        ),
        sa.Column(
            "auto_apply_on_version",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="人工数据集出新版本后自动灌入",
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            comment="灌入状态：pending / applying / applied / failed",
        ),
        sa.Column(
            "applied_dataset_version_id",
            sa.BigInteger(),
            nullable=True,
            comment="最近一次灌入的数据版本ID",
        ),
        sa.Column(
            "last_applied_at", sa.DateTime(timezone=True), nullable=True, comment="最近一次灌入时间"
        ),
        sa.Column("last_error", sa.Text(), nullable=True, comment="最近一次灌入的错误"),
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
            "mapping_kind IN ('object', 'link')", name="ck_ontology_mapping_sources_mapping_kind"
        ),
        sa.CheckConstraint(
            "role IN ('object', 'source', 'target', 'edge')",
            name="ck_ontology_mapping_sources_role",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'applying', 'applied', 'failed')",
            name="ck_ontology_mapping_sources_status",
        ),
        sa.ForeignKeyConstraint(
            ["applied_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["dataset_id"], ["datasets.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体映射数据源表",
    )
    op.create_index(
        op.f("ix_ontology_mapping_sources_dataset_id"),
        "ontology_mapping_sources",
        ["dataset_id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_mapping_sources_is_deleted"),
        "ontology_mapping_sources",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_mapping_sources_release_mapping_role",
        "ontology_mapping_sources",
        ["release_id", "mapping_id", "role"],
        unique=True,
    )
    op.create_table(
        "ontology_object_instances",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="库内主键，只用于表间关联"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column(
            "release_id",
            sa.BigInteger(),
            nullable=True,
            comment="所属发布ID；为空表示历史未归属实例",
        ),
        sa.Column(
            "object_type_id", sa.UUID(as_uuid=False), nullable=False, comment="快照里的对象类型ID"
        ),
        sa.Column(
            "instance_key", sa.String(length=64), nullable=False, comment="对外的实例ID，确定性生成"
        ),
        sa.Column(
            "primary_key_value", sa.Text(), nullable=False, comment="主键原值；复合主键为 JSON 文本"
        ),
        sa.Column(
            "properties",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="存储属性",
        ),
        sa.Column(
            "computed",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="派生属性的当前值",
        ),
        sa.Column(
            "source",
            sa.String(length=16),
            nullable=False,
            comment="数据出处：pipeline / manual / import / action / collector",
        ),
        sa.Column("external_id", sa.String(length=255), nullable=True, comment="外部系统ID"),
        sa.Column(
            "source_dataset_version_id", sa.BigInteger(), nullable=True, comment="来源数据版本ID"
        ),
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
            "source IN ('pipeline', 'manual', 'import', 'action', 'collector')",
            name="ck_ontology_object_instances_source",
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["source_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="本体对象实例表",
    )
    op.create_index(
        op.f("ix_ontology_object_instances_is_deleted"),
        "ontology_object_instances",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_object_instances_properties",
        "ontology_object_instances",
        ["properties"],
        unique=False,
        postgresql_using="gin",
        postgresql_ops={"properties": "jsonb_path_ops"},
    )
    op.create_index(
        "ix_ontology_object_instances_release_type",
        "ontology_object_instances",
        ["release_id", "object_type_id", "updated_at"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_object_instances_ontology_key",
        "ontology_object_instances",
        ["ontology_id", "instance_key"],
        unique=True,
    )
    op.create_table(
        "ontology_sentinel_events",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="自增ID，消费顺序以它为准"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="所属发布ID"),
        sa.Column("object_type_id", sa.UUID(as_uuid=False), nullable=False, comment="对象类型ID"),
        sa.Column("instance_key", sa.String(length=64), nullable=False, comment="实例 key"),
        sa.Column(
            "change_kind",
            sa.String(length=8),
            nullable=False,
            comment="变化类型：created / updated / deleted",
        ),
        sa.Column(
            "property_key",
            sa.String(length=128),
            nullable=False,
            comment="属性键；删除事件为 __deleted__",
        ),
        sa.Column(
            "old_value",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="旧值",
        ),
        sa.Column(
            "new_value",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="新值",
        ),
        sa.Column(
            "source",
            sa.String(length=24),
            nullable=False,
            comment="来源：organic / release_activation",
        ),
        sa.Column(
            "cascade_depth", sa.Integer(), server_default="0", nullable=False, comment="级联深度"
        ),
        sa.Column("chain_id", sa.UUID(as_uuid=False), nullable=False, comment="因果链ID"),
        sa.Column(
            "occurred_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
            comment="发生时间",
        ),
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
            "change_kind IN ('created', 'updated', 'deleted')",
            name="ck_ontology_sentinel_events_change_kind",
        ),
        sa.CheckConstraint(
            "source IN ('organic', 'release_activation')", name="ck_ontology_sentinel_events_source"
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体实例变更事件表",
    )
    op.create_index(
        "ix_ontology_sentinel_events_instance",
        "ontology_sentinel_events",
        ["ontology_id", "object_type_id", "instance_key", "id"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_sentinel_events_is_deleted"),
        "ontology_sentinel_events",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_sentinel_events_occurred",
        "ontology_sentinel_events",
        ["occurred_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_sentinel_events_property",
        "ontology_sentinel_events",
        ["instance_key", "property_key", "id"],
        unique=False,
    )
    op.create_table(
        "ontology_sentinel_firings",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="触发ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="所属发布ID"),
        sa.Column("sentinel_id", sa.UUID(as_uuid=False), nullable=False, comment="哨兵ID"),
        sa.Column("sentinel_name", sa.String(length=200), nullable=False, comment="哨兵名称快照"),
        sa.Column(
            "trigger_source",
            sa.String(length=32),
            nullable=False,
            comment="触发来源：on_change / schedule / manual / approval",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="评估结果"),
        sa.Column(
            "match_count", sa.Integer(), server_default="0", nullable=False, comment="命中数"
        ),
        sa.Column(
            "matches",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="命中组合：[{别名: instance_key}]",
        ),
        sa.Column(
            "entered",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="本次进入的 match_key",
        ),
        sa.Column(
            "left_keys",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="本次离开的 match_key，接口字段名为 left",
        ),
        sa.Column(
            "action_results",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="动作结果：[{action_id, log_id, status}]",
        ),
        sa.Column("error", sa.Text(), nullable=True, comment="错误信息"),
        sa.Column("duration_ms", sa.Integer(), nullable=True, comment="耗时毫秒"),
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
            "status IN ('fired', 'pending', 'no_match', 'no_change', 'muted', 'error', 'skipped')",
            name="ck_ontology_sentinel_firings_status",
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体哨兵触发记录表",
    )
    op.create_index(
        op.f("ix_ontology_sentinel_firings_is_deleted"),
        "ontology_sentinel_firings",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_sentinel_firings_release_created",
        "ontology_sentinel_firings",
        ["ontology_id", "release_id", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_sentinel_firings_sentinel_created",
        "ontology_sentinel_firings",
        ["ontology_id", "sentinel_id", "created_at"],
        unique=False,
    )
    op.create_table(
        "ontology_sentinel_matches",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="所属发布ID"),
        sa.Column(
            "sentinel_id", sa.UUID(as_uuid=False), nullable=False, comment="内置或动态哨兵ID"
        ),
        sa.Column("match_key", sa.String(length=64), nullable=False, comment="命中组合的哈希"),
        sa.Column(
            "match_detail",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            comment="{别名: instance_key}，外加命中时的属性快照",
        ),
        sa.Column(
            "runtime_status",
            sa.String(length=24),
            nullable=False,
            comment="进入或离开时动作的处理进度",
        ),
        sa.Column(
            "execution_epoch",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="run_on_all 模式每轮加 1",
        ),
        sa.Column(
            "first_seen_at", sa.DateTime(timezone=True), nullable=False, comment="首次命中时间"
        ),
        sa.Column(
            "last_seen_at", sa.DateTime(timezone=True), nullable=False, comment="最近命中时间"
        ),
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
            "runtime_status IN ('processing_enter', 'processing_leave', 'pending_enter', 'pending_leave', 'failed_enter', 'failed_leave', 'completed')",
            name="ck_ontology_sentinel_matches_runtime_status",
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体哨兵命中状态表",
    )
    op.create_index(
        op.f("ix_ontology_sentinel_matches_is_deleted"),
        "ontology_sentinel_matches",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_sentinel_matches_release_sentinel_key",
        "ontology_sentinel_matches",
        ["release_id", "sentinel_id", "match_key"],
        unique=True,
    )
    op.create_table(
        "ontology_sentinel_pattern_cursors",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="所属发布ID"),
        sa.Column("sentinel_id", sa.UUID(as_uuid=False), nullable=False, comment="哨兵ID"),
        sa.Column(
            "event_id",
            sa.BigInteger(),
            server_default="0",
            nullable=False,
            comment="已消费到的变更事件ID",
        ),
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
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体哨兵模式消费游标表",
    )
    op.create_index(
        op.f("ix_ontology_sentinel_pattern_cursors_is_deleted"),
        "ontology_sentinel_pattern_cursors",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_sentinel_pattern_cursors_release_sentinel",
        "ontology_sentinel_pattern_cursors",
        ["release_id", "sentinel_id"],
        unique=True,
    )
    op.create_table(
        "ontology_sentinel_pattern_states",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="冻结的发布ID"),
        sa.Column("sentinel_id", sa.UUID(as_uuid=False), nullable=False, comment="哨兵ID"),
        sa.Column("correlation_key", sa.String(length=255), nullable=False, comment="关联键"),
        sa.Column("stage_index", sa.Integer(), nullable=False, comment="当前阶段"),
        sa.Column(
            "deadline", sa.DateTime(timezone=True), nullable=True, comment="本阶段的截止时间"
        ),
        sa.Column(
            "snapshots",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="各阶段命中时的实例快照",
        ),
        sa.Column(
            "status", sa.String(length=16), nullable=False, comment="状态：active / completed"
        ),
        sa.Column(
            "definition_revision",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="冻结的定义修订号",
        ),
        sa.Column(
            "enable_generation",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="冻结的启用代数",
        ),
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
            "status IN ('active', 'completed')", name="ck_ontology_sentinel_pattern_states_status"
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体哨兵模式在途状态表",
    )
    op.create_index(
        "ix_ontology_sentinel_pattern_states_deadline",
        "ontology_sentinel_pattern_states",
        ["deadline"],
        unique=False,
        postgresql_where=sa.text("status = 'active'"),
    )
    op.create_index(
        op.f("ix_ontology_sentinel_pattern_states_is_deleted"),
        "ontology_sentinel_pattern_states",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_sentinel_pattern_states_active",
        "ontology_sentinel_pattern_states",
        ["release_id", "sentinel_id", "correlation_key"],
        unique=True,
        postgresql_where=sa.text("status = 'active'"),
    )
    op.create_table(
        "ontology_sentinel_runtimes",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=False, comment="所属发布ID"),
        sa.Column("sentinel_id", sa.UUID(as_uuid=False), nullable=False, comment="快照里的哨兵ID"),
        sa.Column("enabled", sa.Boolean(), nullable=False, comment="是否启用"),
        sa.Column("muted", sa.Boolean(), nullable=False, comment="影子模式：只记录不执行"),
        sa.Column(
            "enable_generation",
            sa.Integer(),
            server_default="1",
            nullable=False,
            comment="每次从停用切到启用加 1",
        ),
        sa.Column(
            "last_scanned_at",
            sa.DateTime(timezone=True),
            nullable=True,
            comment="最近一次成功扫描的时间",
        ),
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
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体内置哨兵运行开关表",
    )
    op.create_index(
        op.f("ix_ontology_sentinel_runtimes_is_deleted"),
        "ontology_sentinel_runtimes",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_sentinel_runtimes_release_sentinel",
        "ontology_sentinel_runtimes",
        ["release_id", "sentinel_id"],
        unique=True,
    )
    op.create_table(
        "ontology_trial_runs",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="试跑ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("version_id", sa.BigInteger(), nullable=False, comment="被试跑的草稿ID"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="发起时草稿的 revision"),
        sa.Column(
            "snapshot_hash", sa.String(length=64), nullable=False, comment="发起时草稿的快照哈希"
        ),
        sa.Column("base_release_id", sa.BigInteger(), nullable=True, comment="发起时的当前发布ID"),
        sa.Column(
            "status",
            sa.String(length=16),
            nullable=False,
            comment="状态：running / passed / failed / stale",
        ),
        sa.Column(
            "dataset_versions",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="钉住的数据版本：[{dataset_id, version_id, version_no, checksum, row_count}]",
        ),
        sa.Column(
            "result",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="试跑结果：计数、门禁问题、哨兵预览",
        ),
        sa.Column(
            "impact_hash",
            sa.String(length=64),
            nullable=True,
            comment="通过时的影响分析哈希，发布时必须一致",
        ),
        sa.Column(
            "claim_token", sa.String(length=36), nullable=True, comment="执行权令牌，写终态时校验"
        ),
        sa.Column(
            "lease_until", sa.DateTime(timezone=True), nullable=True, comment="执行租约到期时间"
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True, comment="完成时间"),
        sa.Column("created_by_user_id", sa.Integer(), nullable=True, comment="发起人用户ID"),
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
            "status IN ('running', 'passed', 'failed', 'stale')",
            name="ck_ontology_trial_runs_status",
        ),
        sa.ForeignKeyConstraint(["base_release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["created_by_user_id"], ["users.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["version_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体试跑记录表",
    )
    op.create_index(
        op.f("ix_ontology_trial_runs_is_deleted"),
        "ontology_trial_runs",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_trial_runs_ontology_id"),
        "ontology_trial_runs",
        ["ontology_id"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_trial_runs_version_created",
        "ontology_trial_runs",
        ["version_id", "created_at"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_trial_runs_running_version",
        "ontology_trial_runs",
        ["version_id"],
        unique=True,
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_table(
        "ontology_action_logs",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="日志ID"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column("release_id", sa.BigInteger(), nullable=True, comment="执行时的发布ID"),
        sa.Column("action_id", sa.UUID(as_uuid=False), nullable=False, comment="动作ID"),
        sa.Column("action_name", sa.String(length=200), nullable=False, comment="动作名称快照"),
        sa.Column(
            "object_type_id", sa.UUID(as_uuid=False), nullable=False, comment="作用的对象类型ID"
        ),
        sa.Column(
            "target_instance_key", sa.String(length=64), nullable=True, comment="目标实例 key"
        ),
        sa.Column(
            "parameters",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="入参",
        ),
        sa.Column("status", sa.String(length=16), nullable=False, comment="状态"),
        sa.Column(
            "dry_run",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
            comment="只校验不执行",
        ),
        sa.Column(
            "validation_errors",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="校验错误",
        ),
        sa.Column(
            "effects",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
            comment="实际效果",
        ),
        sa.Column("error_message", sa.Text(), nullable=True, comment="错误信息"),
        sa.Column(
            "target_snapshot",
            postgresql.JSONB(none_as_null=True, astext_type=sa.Text()),
            nullable=True,
            comment="目标对象已删除时保留的证据",
        ),
        sa.Column(
            "trigger_source",
            sa.String(length=64),
            nullable=False,
            comment="触发来源：manual / assistant / sentinel:<id>",
        ),
        sa.Column(
            "sentinel_match_id",
            sa.BigInteger(),
            nullable=True,
            comment="由哨兵命中触发时对应的命中行ID",
        ),
        sa.Column("actor_user_id", sa.Integer(), nullable=True, comment="发起人用户ID"),
        sa.Column("session_id", sa.Integer(), nullable=True, comment="助手调用时的会话ID"),
        sa.Column("decided_by_user_id", sa.Integer(), nullable=True, comment="裁决人用户ID"),
        sa.Column("decided_at", sa.DateTime(timezone=True), nullable=True, comment="裁决时间"),
        sa.Column("decision_reason", sa.Text(), nullable=True, comment="裁决理由"),
        sa.Column(
            "related_log_id", sa.BigInteger(), nullable=True, comment="审批记录与执行日志互相指向"
        ),
        sa.Column(
            "idempotency_key",
            sa.String(length=128),
            nullable=True,
            comment="幂等键；失败或被拒时清空，允许重试",
        ),
        sa.Column("executed_at", sa.DateTime(timezone=True), nullable=False, comment="执行时间"),
        sa.Column("duration_ms", sa.Integer(), nullable=True, comment="耗时毫秒"),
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
            "status IN ('pending', 'executing', 'validated', 'success', 'failed', 'approved', 'rejected')",
            name="ck_ontology_action_logs_status",
        ),
        sa.ForeignKeyConstraint(["actor_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["decided_by_user_id"], ["users.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["related_log_id"], ["ontology_action_logs.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["sentinel_match_id"], ["ontology_sentinel_matches.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["session_id"], ["sessions.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体动作执行日志表",
    )
    op.create_index(
        "ix_ontology_action_logs_action_executed",
        "ontology_action_logs",
        ["ontology_id", "action_id", "executed_at"],
        unique=False,
    )
    op.create_index(
        op.f("ix_ontology_action_logs_is_deleted"),
        "ontology_action_logs",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_action_logs_pending",
        "ontology_action_logs",
        ["ontology_id", "executed_at"],
        unique=False,
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.create_index(
        "ix_ontology_action_logs_release_executed",
        "ontology_action_logs",
        ["ontology_id", "release_id", "executed_at"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_action_logs_idempotency",
        "ontology_action_logs",
        ["ontology_id", "idempotency_key"],
        unique=True,
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.create_table(
        "ontology_link_instances",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="库内主键"),
        sa.Column("ontology_id", sa.BigInteger(), nullable=False, comment="所属本体ID"),
        sa.Column(
            "release_id", sa.BigInteger(), nullable=True, comment="所属发布ID；为空表示历史未归属"
        ),
        sa.Column(
            "link_type_id", sa.UUID(as_uuid=False), nullable=False, comment="快照里的关系类型ID"
        ),
        sa.Column(
            "link_key", sa.String(length=64), nullable=False, comment="对外的关系ID，确定性生成"
        ),
        sa.Column("source_instance_id", sa.BigInteger(), nullable=False, comment="源端实例ID"),
        sa.Column("target_instance_id", sa.BigInteger(), nullable=False, comment="目标端实例ID"),
        sa.Column(
            "properties",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="关系属性",
        ),
        sa.Column(
            "source",
            sa.String(length=16),
            nullable=False,
            comment="数据出处：pipeline / manual / import / action",
        ),
        sa.Column(
            "source_dataset_version_id", sa.BigInteger(), nullable=True, comment="来源数据版本ID"
        ),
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
            "source IN ('pipeline', 'manual', 'import', 'action')",
            name="ck_ontology_link_instances_source",
        ),
        sa.ForeignKeyConstraint(["ontology_id"], ["ontologies.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["release_id"], ["ontology_versions.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["source_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(
            ["source_instance_id"], ["ontology_object_instances.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(
            ["target_instance_id"], ["ontology_object_instances.id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        comment="本体关系实例表",
    )
    op.create_index(
        op.f("ix_ontology_link_instances_is_deleted"),
        "ontology_link_instances",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_link_instances_release_type_source",
        "ontology_link_instances",
        ["release_id", "link_type_id", "source_instance_id"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_link_instances_release_type_target",
        "ontology_link_instances",
        ["release_id", "link_type_id", "target_instance_id"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_link_instances_target",
        "ontology_link_instances",
        ["target_instance_id"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_link_instances_ontology_key",
        "ontology_link_instances",
        ["ontology_id", "link_key"],
        unique=True,
    )
    op.create_table(
        "ontology_trial_links",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("trial_run_id", sa.BigInteger(), nullable=False, comment="所属试跑ID"),
        sa.Column("link_type_id", sa.UUID(as_uuid=False), nullable=False, comment="关系类型ID"),
        sa.Column(
            "link_key",
            sa.String(length=64),
            nullable=False,
            comment="关系 key，和发布后的正式关系相同",
        ),
        sa.Column(
            "source_instance_key", sa.String(length=64), nullable=False, comment="源端实例 key"
        ),
        sa.Column(
            "target_instance_key", sa.String(length=64), nullable=False, comment="目标端实例 key"
        ),
        sa.Column(
            "properties",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="关系属性",
        ),
        sa.Column(
            "source_dataset_version_id", sa.BigInteger(), nullable=True, comment="来源数据版本ID"
        ),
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
        sa.ForeignKeyConstraint(
            ["source_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["trial_run_id"], ["ontology_trial_runs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体试跑关系投影表",
    )
    op.create_index(
        op.f("ix_ontology_trial_links_is_deleted"),
        "ontology_trial_links",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_trial_links_run_type",
        "ontology_trial_links",
        ["trial_run_id", "link_type_id"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_trial_links_run_key",
        "ontology_trial_links",
        ["trial_run_id", "link_key"],
        unique=True,
    )
    op.create_table(
        "ontology_trial_objects",
        sa.Column("id", sa.BigInteger(), nullable=False, comment="ID"),
        sa.Column("trial_run_id", sa.BigInteger(), nullable=False, comment="所属试跑ID"),
        sa.Column("object_type_id", sa.UUID(as_uuid=False), nullable=False, comment="对象类型ID"),
        sa.Column(
            "instance_key",
            sa.String(length=64),
            nullable=False,
            comment="实例 key，和发布后的正式实例相同",
        ),
        sa.Column(
            "primary_key_value", sa.Text(), nullable=False, comment="主键原值；复合主键为 JSON 文本"
        ),
        sa.Column(
            "properties",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="存储属性",
        ),
        sa.Column(
            "computed",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
            comment="试跑时冻结的派生属性",
        ),
        sa.Column("external_id", sa.String(length=255), nullable=True, comment="外部系统ID"),
        sa.Column("source_dataset_id", sa.BigInteger(), nullable=True, comment="来源数据集ID"),
        sa.Column(
            "source_dataset_version_id", sa.BigInteger(), nullable=True, comment="来源数据版本ID"
        ),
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
        sa.ForeignKeyConstraint(["source_dataset_id"], ["datasets.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(
            ["source_dataset_version_id"], ["dataset_versions.id"], ondelete="SET NULL"
        ),
        sa.ForeignKeyConstraint(["trial_run_id"], ["ontology_trial_runs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        comment="本体试跑对象投影表",
    )
    op.create_index(
        op.f("ix_ontology_trial_objects_is_deleted"),
        "ontology_trial_objects",
        ["is_deleted"],
        unique=False,
    )
    op.create_index(
        "ix_ontology_trial_objects_run_type",
        "ontology_trial_objects",
        ["trial_run_id", "object_type_id"],
        unique=False,
    )
    op.create_index(
        "uq_ontology_trial_objects_run_key",
        "ontology_trial_objects",
        ["trial_run_id", "instance_key"],
        unique=True,
    )
    # 互相引用的外键：两张表都建好后再加。
    op.create_foreign_key(
        "fk_ontologies_current_release_id",
        "ontologies",
        "ontology_versions",
        ["current_release_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_datasets_latest_version_id",
        "datasets",
        "dataset_versions",
        ["latest_version_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_datasets_producer_pipeline_id",
        "datasets",
        "pipelines",
        ["producer_pipeline_id"],
        ["id"],
        ondelete="SET NULL",
    )


def downgrade() -> None:
    op.execute(_LOCK_TIMEOUT)
    op.drop_constraint("fk_datasets_producer_pipeline_id", "datasets", type_="foreignkey")
    op.drop_constraint("fk_datasets_latest_version_id", "datasets", type_="foreignkey")
    op.drop_constraint("fk_ontologies_current_release_id", "ontologies", type_="foreignkey")
    op.drop_index("uq_ontology_trial_objects_run_key", table_name="ontology_trial_objects")
    op.drop_index("ix_ontology_trial_objects_run_type", table_name="ontology_trial_objects")
    op.drop_index(op.f("ix_ontology_trial_objects_is_deleted"), table_name="ontology_trial_objects")
    op.drop_table("ontology_trial_objects")
    op.drop_index("uq_ontology_trial_links_run_key", table_name="ontology_trial_links")
    op.drop_index("ix_ontology_trial_links_run_type", table_name="ontology_trial_links")
    op.drop_index(op.f("ix_ontology_trial_links_is_deleted"), table_name="ontology_trial_links")
    op.drop_table("ontology_trial_links")
    op.drop_index("uq_ontology_link_instances_ontology_key", table_name="ontology_link_instances")
    op.drop_index("ix_ontology_link_instances_target", table_name="ontology_link_instances")
    op.drop_index(
        "ix_ontology_link_instances_release_type_target", table_name="ontology_link_instances"
    )
    op.drop_index(
        "ix_ontology_link_instances_release_type_source", table_name="ontology_link_instances"
    )
    op.drop_index(
        op.f("ix_ontology_link_instances_is_deleted"), table_name="ontology_link_instances"
    )
    op.drop_table("ontology_link_instances")
    op.drop_index(
        "uq_ontology_action_logs_idempotency",
        table_name="ontology_action_logs",
        postgresql_where=sa.text("idempotency_key IS NOT NULL"),
    )
    op.drop_index("ix_ontology_action_logs_release_executed", table_name="ontology_action_logs")
    op.drop_index(
        "ix_ontology_action_logs_pending",
        table_name="ontology_action_logs",
        postgresql_where=sa.text("status = 'pending'"),
    )
    op.drop_index(op.f("ix_ontology_action_logs_is_deleted"), table_name="ontology_action_logs")
    op.drop_index("ix_ontology_action_logs_action_executed", table_name="ontology_action_logs")
    op.drop_table("ontology_action_logs")
    op.drop_index(
        "uq_ontology_trial_runs_running_version",
        table_name="ontology_trial_runs",
        postgresql_where=sa.text("status = 'running'"),
    )
    op.drop_index("ix_ontology_trial_runs_version_created", table_name="ontology_trial_runs")
    op.drop_index(op.f("ix_ontology_trial_runs_ontology_id"), table_name="ontology_trial_runs")
    op.drop_index(op.f("ix_ontology_trial_runs_is_deleted"), table_name="ontology_trial_runs")
    op.drop_table("ontology_trial_runs")
    op.drop_index(
        "uq_ontology_sentinel_runtimes_release_sentinel", table_name="ontology_sentinel_runtimes"
    )
    op.drop_index(
        op.f("ix_ontology_sentinel_runtimes_is_deleted"), table_name="ontology_sentinel_runtimes"
    )
    op.drop_table("ontology_sentinel_runtimes")
    op.drop_index(
        "uq_ontology_sentinel_pattern_states_active",
        table_name="ontology_sentinel_pattern_states",
        postgresql_where=sa.text("status = 'active'"),
    )
    op.drop_index(
        op.f("ix_ontology_sentinel_pattern_states_is_deleted"),
        table_name="ontology_sentinel_pattern_states",
    )
    op.drop_index(
        "ix_ontology_sentinel_pattern_states_deadline",
        table_name="ontology_sentinel_pattern_states",
        postgresql_where=sa.text("status = 'active'"),
    )
    op.drop_table("ontology_sentinel_pattern_states")
    op.drop_index(
        "uq_ontology_sentinel_pattern_cursors_release_sentinel",
        table_name="ontology_sentinel_pattern_cursors",
    )
    op.drop_index(
        op.f("ix_ontology_sentinel_pattern_cursors_is_deleted"),
        table_name="ontology_sentinel_pattern_cursors",
    )
    op.drop_table("ontology_sentinel_pattern_cursors")
    op.drop_index(
        "uq_ontology_sentinel_matches_release_sentinel_key", table_name="ontology_sentinel_matches"
    )
    op.drop_index(
        op.f("ix_ontology_sentinel_matches_is_deleted"), table_name="ontology_sentinel_matches"
    )
    op.drop_table("ontology_sentinel_matches")
    op.drop_index(
        "ix_ontology_sentinel_firings_sentinel_created", table_name="ontology_sentinel_firings"
    )
    op.drop_index(
        "ix_ontology_sentinel_firings_release_created", table_name="ontology_sentinel_firings"
    )
    op.drop_index(
        op.f("ix_ontology_sentinel_firings_is_deleted"), table_name="ontology_sentinel_firings"
    )
    op.drop_table("ontology_sentinel_firings")
    op.drop_index("ix_ontology_sentinel_events_property", table_name="ontology_sentinel_events")
    op.drop_index("ix_ontology_sentinel_events_occurred", table_name="ontology_sentinel_events")
    op.drop_index(
        op.f("ix_ontology_sentinel_events_is_deleted"), table_name="ontology_sentinel_events"
    )
    op.drop_index("ix_ontology_sentinel_events_instance", table_name="ontology_sentinel_events")
    op.drop_table("ontology_sentinel_events")
    op.drop_index(
        "uq_ontology_object_instances_ontology_key", table_name="ontology_object_instances"
    )
    op.drop_index(
        "ix_ontology_object_instances_release_type", table_name="ontology_object_instances"
    )
    op.drop_index(
        "ix_ontology_object_instances_properties",
        table_name="ontology_object_instances",
        postgresql_using="gin",
        postgresql_ops={"properties": "jsonb_path_ops"},
    )
    op.drop_index(
        op.f("ix_ontology_object_instances_is_deleted"), table_name="ontology_object_instances"
    )
    op.drop_table("ontology_object_instances")
    op.drop_index(
        "uq_ontology_mapping_sources_release_mapping_role", table_name="ontology_mapping_sources"
    )
    op.drop_index(
        op.f("ix_ontology_mapping_sources_is_deleted"), table_name="ontology_mapping_sources"
    )
    op.drop_index(
        op.f("ix_ontology_mapping_sources_dataset_id"), table_name="ontology_mapping_sources"
    )
    op.drop_table("ontology_mapping_sources")
    op.drop_index("ix_ontology_facts_subject", table_name="ontology_facts")
    op.drop_index("ix_ontology_facts_release_kind", table_name="ontology_facts")
    op.drop_index(
        "ix_ontology_facts_recorded_brin", table_name="ontology_facts", postgresql_using="brin"
    )
    op.drop_index(op.f("ix_ontology_facts_is_deleted"), table_name="ontology_facts")
    op.drop_table("ontology_facts")
    op.drop_index(
        "uq_ontology_dynamic_sentinels_active_sentinel",
        table_name="ontology_dynamic_sentinels",
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.drop_index(
        op.f("ix_ontology_dynamic_sentinels_ontology_id"), table_name="ontology_dynamic_sentinels"
    )
    op.drop_index(
        op.f("ix_ontology_dynamic_sentinels_is_deleted"), table_name="ontology_dynamic_sentinels"
    )
    op.drop_table("ontology_dynamic_sentinels")
    op.drop_index(
        "uq_ontology_cdc_outbox_dedupe",
        table_name="ontology_cdc_outbox",
        postgresql_where=sa.text("dedupe_key IS NOT NULL"),
    )
    op.drop_index("ix_ontology_cdc_outbox_release_status", table_name="ontology_cdc_outbox")
    op.drop_index(op.f("ix_ontology_cdc_outbox_is_deleted"), table_name="ontology_cdc_outbox")
    op.drop_index(
        "ix_ontology_cdc_outbox_claimable",
        table_name="ontology_cdc_outbox",
        postgresql_where=sa.text("status IN ('pending', 'retry', 'processing')"),
    )
    op.drop_index("ix_ontology_cdc_outbox_chain", table_name="ontology_cdc_outbox")
    op.drop_table("ontology_cdc_outbox")
    op.drop_index(
        "uq_ontology_action_runtimes_release_action", table_name="ontology_action_runtimes"
    )
    op.drop_index(
        op.f("ix_ontology_action_runtimes_is_deleted"), table_name="ontology_action_runtimes"
    )
    op.drop_table("ontology_action_runtimes")
    op.drop_index(op.f("ix_dataset_changeset_rows_is_deleted"), table_name="dataset_changeset_rows")
    op.drop_index("ix_dataset_changeset_rows_changeset_pk", table_name="dataset_changeset_rows")
    op.drop_table("dataset_changeset_rows")
    op.drop_index("uq_ontology_versions_ontology_number", table_name="ontology_versions")
    op.drop_index(op.f("ix_ontology_versions_parent_version_id"), table_name="ontology_versions")
    op.drop_index("ix_ontology_versions_ontology_created", table_name="ontology_versions")
    op.drop_index(op.f("ix_ontology_versions_is_deleted"), table_name="ontology_versions")
    op.drop_index(op.f("ix_ontology_versions_base_release_id"), table_name="ontology_versions")
    op.drop_table("ontology_versions")
    op.drop_index("uq_dataset_version_events_version_type", table_name="dataset_version_events")
    op.drop_index(op.f("ix_dataset_version_events_is_deleted"), table_name="dataset_version_events")
    op.drop_index(op.f("ix_dataset_version_events_dataset_id"), table_name="dataset_version_events")
    op.drop_index(
        "ix_dataset_version_events_claimable",
        table_name="dataset_version_events",
        postgresql_where=sa.text("status IN ('pending', 'retry', 'processing')"),
    )
    op.drop_table("dataset_version_events")
    op.drop_index("uq_dataset_changesets_version", table_name="dataset_changesets")
    op.drop_index(op.f("ix_dataset_changesets_is_deleted"), table_name="dataset_changesets")
    op.drop_index(op.f("ix_dataset_changesets_dataset_id"), table_name="dataset_changesets")
    op.drop_table("dataset_changesets")
    op.drop_index(
        "uq_pipelines_active_workspace_name",
        table_name="pipelines",
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.drop_index(op.f("ix_pipelines_workspace_id"), table_name="pipelines")
    op.drop_index(op.f("ix_pipelines_is_deleted"), table_name="pipelines")
    op.drop_table("pipelines")
    op.drop_index(
        "uq_ontologies_active_workspace_name",
        table_name="ontologies",
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.drop_index("ix_ontologies_workspace_updated", table_name="ontologies")
    op.drop_index(op.f("ix_ontologies_is_deleted"), table_name="ontologies")
    op.drop_index(op.f("ix_ontologies_domain_id"), table_name="ontologies")
    op.drop_table("ontologies")
    op.drop_index("uq_dataset_versions_dataset_no", table_name="dataset_versions")
    op.drop_index(op.f("ix_dataset_versions_is_deleted"), table_name="dataset_versions")
    op.drop_table("dataset_versions")
    op.drop_index(
        "uq_ontology_domains_active_workspace_name",
        table_name="ontology_domains",
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.drop_index(op.f("ix_ontology_domains_workspace_id"), table_name="ontology_domains")
    op.drop_index(op.f("ix_ontology_domains_is_deleted"), table_name="ontology_domains")
    op.drop_table("ontology_domains")
    op.drop_index(
        "uq_datasets_active_workspace_name",
        table_name="datasets",
        postgresql_where=sa.text("is_deleted = false"),
    )
    op.drop_index(op.f("ix_datasets_workspace_id"), table_name="datasets")
    op.drop_index(op.f("ix_datasets_is_deleted"), table_name="datasets")
    op.drop_table("datasets")
    op.drop_index(op.f("ix_dataset_write_locks_is_deleted"), table_name="dataset_write_locks")
    op.drop_table("dataset_write_locks")
    # lake 下的物理表随数据集一起删除；schema 里还有表说明有数据集没删干净，CASCADE 一并清掉。
    op.execute("DROP SCHEMA IF EXISTS lake CASCADE")
