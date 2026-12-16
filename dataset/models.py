"""数据资产的 ORM：数据集、不可变版本、成品数据集变更集、写锁、版本事件、流水线登记、
导入任务、人工数据集的分享链接与外部修改、成品数据集审核中的行级修正与迁移任务、数据任务池的任务。

成品数据集的最新内容在物理表 lake.ds_{id} 里，由本域数据层脚本建表、删表，不建 ORM（D14）。
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    Numeric,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, deferred, mapped_column

from database.base import Base, json_type, sql_in

DATASET_KINDS = ("raw", "curated")
DATASET_SOURCES = ("upload", "manual", "sync", "pipeline")
WRITE_MODES = ("overwrite", "append", "upsert", "append_dedup")
REVIEW_STATUSES = ("not_required", "pending_review", "approved", "rejected")
CHANGESET_TYPES = ("baseline", "run")
ROW_CHANGE_TYPES = ("added", "updated", "deleted")
VERSION_EVENT_TYPES = ("version_published", "review_approved")
VERSION_EVENT_STATUSES = ("pending", "processing", "retry", "completed")
PIPELINE_ENGINES = ("n8n", "python")
PIPELINE_STATUSES = ("draft", "published", "archived")
IMPORT_JOB_STATUSES = (
    "queued",
    "parsing",
    "ready",
    "import_queued",
    "importing",
    "completed",
    "failed",
)
SHARE_PERMISSIONS = ("view", "edit")
SHARE_CHANGE_STATUSES = ("pending", "approved", "rejected")
MIGRATION_JOB_STATUSES = ("queued", "running", "completed", "failed")
PIPELINE_RUN_STATUSES = ("pending", "running", "success", "failed", "cancelled")
PIPELINE_TRIGGER_TYPES = ("manual", "scheduled")
FILE_ASSET_PURPOSES = ("preview", "run")
FILE_ASSET_STATUSES = ("ready", "committed", "deleted")
TASK_SCHEDULE_TYPES = ("MANUAL", "CRON", "INTERVAL")
TASK_STATUSES = ("idle", "running", "success", "failed")


class DatasetRecord(Base):
    """数据集：成品（curated）和人工（upload / manual）共用一张表。"""

    __tablename__ = "datasets"
    __table_args__ = (
        Index(
            "uq_datasets_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        CheckConstraint(sql_in("kind", DATASET_KINDS), name="ck_datasets_kind"),
        CheckConstraint(sql_in("source", DATASET_SOURCES), name="ck_datasets_source"),
        CheckConstraint(
            f"write_mode IS NULL OR {sql_in('write_mode', WRITE_MODES)}",
            name="ck_datasets_write_mode",
        ),
        {"schema": "dataset", "comment": "数据集表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="数据集ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"), index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(200), comment="数据集名称")
    kind: Mapped[str] = mapped_column(String(16), comment="类型：raw 原始 / curated 成品")
    source: Mapped[str] = mapped_column(
        String(16), comment="来源：upload / manual / sync / pipeline"
    )
    primary_key: Mapped[str] = mapped_column(
        String(255), default="", server_default="", comment="主键契约；复合主键用逗号分隔"
    )
    columns: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="最新版本的列定义：[{name, display_name, type, nullable, is_primary_key}]",
    )
    lake_table: Mapped[str | None] = mapped_column(
        String(63), nullable=True, comment="成品数据集的物理表名，如 lake.ds_42"
    )
    lake_columns: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="成品数据集的 {逻辑列名: 物理列名}",
    )
    write_mode: Mapped[str | None] = mapped_column(
        String(16), nullable=True, comment="成品数据集出新版本时的写入方式"
    )
    quality_score: Mapped[Decimal | None] = mapped_column(
        Numeric(5, 2), nullable=True, comment="质量分 0~100"
    )
    connection_name: Mapped[str] = mapped_column(
        String(200), default="", server_default="", comment="同步来源的展示名"
    )
    producer_pipeline_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            "pipeline.pipelines.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_datasets_producer_pipeline_id",
        ),
        nullable=True,
        comment="产出它的流水线ID（关联 pipelines.id 主键）",
    )
    output_key: Mapped[str | None] = mapped_column(
        String(100), nullable=True, comment="流水线输出口"
    )
    latest_version_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            "dataset.dataset_versions.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_datasets_latest_version_id",
        ),
        nullable=True,
        comment="最新版本ID（关联 dataset_versions.id 主键）",
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class DatasetVersionRecord(Base):
    """数据集版本：不可变，新数据写成新版本。"""

    __tablename__ = "dataset_versions"
    __table_args__ = (
        Index("uq_dataset_versions_dataset_no", "dataset_id", "version_no", unique=True),
        CheckConstraint(
            sql_in("review_status", REVIEW_STATUSES), name="ck_dataset_versions_review_status"
        ),
        {"schema": "dataset", "comment": "数据集版本表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="版本ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), comment="所属数据集ID（关联 datasets.id 主键）"
    )
    version_no: Mapped[int] = mapped_column(Integer, comment="版本号，从 1 开始")
    rowcount: Mapped[int] = mapped_column(Integer, default=0, server_default="0", comment="行数")
    checksum: Mapped[str] = mapped_column(String(64), comment="内容哈希")
    columns: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="该版本的列定义",
    )
    # 列版本时不读内容：Parquet 可能有几十 MB。
    data_blob: Mapped[bytes | None] = deferred(
        mapped_column(LargeBinary, nullable=True, comment="上传和人工数据集的版本内容（Parquet）")
    )
    data_size: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="data_blob 的字节数"
    )
    storage_uri: Mapped[str | None] = mapped_column(
        String(500), nullable=True, comment="非结构化文件的位置（预留）"
    )
    review_status: Mapped[str] = mapped_column(
        String(16), default="not_required", comment="成品数据集的审核状态"
    )
    reviewed_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="审核人用户ID（关联 users.id 主键）",
    )
    reviewed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="审核时间"
    )
    review_note: Mapped[str | None] = mapped_column(Text, nullable=True, comment="审核意见")
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="处理完成时间"
    )


class DatasetChangesetRecord(Base):
    """成品数据集每个版本相对上一版本的行级差异汇总。"""

    __tablename__ = "dataset_changesets"
    __table_args__ = (
        Index("uq_dataset_changesets_version", "dataset_version_id", unique=True),
        CheckConstraint(
            sql_in("change_type", CHANGESET_TYPES), name="ck_dataset_changesets_change_type"
        ),
        {"schema": "dataset", "comment": "成品数据集变更集表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), index=True,
        comment="数据集ID（关联 datasets.id 主键）",
    )
    dataset_version_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="CASCADE"),
        comment="版本ID（关联 dataset_versions.id 主键）",
    )
    change_type: Mapped[str] = mapped_column(String(16), comment="baseline 为首个版本")
    added_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="新增行数"
    )
    updated_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="修改行数"
    )
    deleted_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="删除行数"
    )
    checksum: Mapped[str] = mapped_column(String(64), comment="变更内容的哈希")


class DatasetChangesetRowRecord(Base):
    """变更集明细：逐行记录新增、修改、删除。"""

    __tablename__ = "dataset_changeset_rows"
    __table_args__ = (
        Index("ix_dataset_changeset_rows_changeset_pk", "changeset_id", "row_pk"),
        CheckConstraint(
            sql_in("change_type", ROW_CHANGE_TYPES), name="ck_dataset_changeset_rows_change_type"
        ),
        {"schema": "dataset", "comment": "成品数据集变更集明细表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    changeset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.dataset_changesets.id", ondelete="CASCADE"),
        comment="变更集ID（关联 dataset_changesets.id 主键）",
    )
    row_pk: Mapped[str] = mapped_column(Text, comment="主键值；复合主键为紧凑 JSON 数组")
    change_type: Mapped[str] = mapped_column(
        String(8), comment="变化类型：added / updated / deleted"
    )
    old_row: Mapped[dict[str, Any] | None] = mapped_column(
        json_type(none_as_null=True), nullable=True, comment="旧行"
    )
    new_row: Mapped[dict[str, Any] | None] = mapped_column(
        json_type(none_as_null=True), nullable=True, comment="新行"
    )


class DatasetWriteLockRecord(Base):
    """跨事务的数据集写锁，一行就是一把锁；释放即物理删除。"""

    __tablename__ = "dataset_write_locks"
    __table_args__ = ({"schema": "dataset", "comment": "数据集写锁表"},)

    lock_key: Mapped[str] = mapped_column(
        String(100), primary_key=True,
        comment="锁键，dataset:<id> 关联 datasets.id 主键，n8n 锁无外部工作流 ID 时使用 pipelines.id 主键",
    )
    owner: Mapped[str] = mapped_column(String(64), comment="持有者（进程和请求）")
    acquired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="获取时间")


class DatasetVersionEventRecord(Base):
    """数据集版本事件：与版本、审核结果同一事务写入，Worker 认领后执行自动灌入。"""

    __tablename__ = "dataset_version_events"
    __table_args__ = (
        Index(
            "uq_dataset_version_events_version_type",
            "dataset_version_id",
            "event_type",
            unique=True,
        ),
        Index(
            "ix_dataset_version_events_claimable",
            "status",
            "available_at",
            postgresql_where=text("status IN ('pending', 'retry', 'processing')"),
        ),
        CheckConstraint(
            sql_in("event_type", VERSION_EVENT_TYPES), name="ck_dataset_version_events_event_type"
        ),
        CheckConstraint(
            sql_in("status", VERSION_EVENT_STATUSES), name="ck_dataset_version_events_status"
        ),
        {"schema": "dataset", "comment": "数据集版本事件表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="事件ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), index=True,
        comment="数据集ID（关联 datasets.id 主键）",
    )
    dataset_version_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="CASCADE"),
        comment="版本ID（关联 dataset_versions.id 主键）",
    )
    event_type: Mapped[str] = mapped_column(
        String(24), comment="事件类型：version_published / review_approved"
    )
    status: Mapped[str] = mapped_column(String(16), default="pending", comment="状态")
    attempts: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="已尝试次数"
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="允许认领的时间"
    )
    claim_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="认领令牌")
    claimed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="认领时间"
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="最近一次错误")
    result: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)), nullable=True, comment="灌入结果"
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="完成时间"
    )


class PipelineRecord(Base):
    """数据流水线：草稿 → 发布（不可撤回）→ 归档；启用与发布是两个独立维度（docs/data-integration-design.html D3）。"""

    __tablename__ = "pipelines"
    __table_args__ = (
        Index(
            "uq_pipelines_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        CheckConstraint(sql_in("engine", PIPELINE_ENGINES), name="ck_pipelines_engine"),
        CheckConstraint(sql_in("status", PIPELINE_STATUSES), name="ck_pipelines_status"),
        {"schema": "pipeline", "comment": "流水线表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="流水线ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"), index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(200), comment="流水线名称")
    domain: Mapped[str] = mapped_column(
        String(64), default="通用", server_default="通用", comment="业务领域"
    )
    description: Mapped[str] = mapped_column(Text, default="", server_default="", comment="说明")
    engine: Mapped[str] = mapped_column(String(16), comment="执行引擎：n8n / python")
    status: Mapped[str] = mapped_column(String(16), default="draft", comment="状态")
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="是否启用；只有已发布才能启用"
    )
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", comment="定义版本")
    source_dataset_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="SET NULL"), nullable=True,
        comment="输入数据集ID（关联 datasets.id 主键）",
    )
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="流水线定义：{engine, python: {script, saved_at, output_columns}}",
    )
    column_definitions: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="字段契约：[{source_key, field_key, field_name, field_type, is_primary_key, nullable}]",
    )
    validation_attestation: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="发布校验凭证：契约哈希、执行哈希、试运行 ID 与输出校验和",
    )
    last_run_status: Mapped[str | None] = mapped_column(
        String(16), nullable=True, comment="最近一次运行状态"
    )
    last_run_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最近一次运行时间"
    )
    last_run_error: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="最近一次运行错误"
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class DatasetImportJobRecord(Base):
    """数据集导入任务：上传后异步解析，确认字段契约后异步建数据集；原始文件在 MinIO。"""

    __tablename__ = "dataset_import_jobs"
    __table_args__ = (
        Index("ix_dataset_import_jobs_owner", "workspace_id", "owner_user_id"),
        CheckConstraint(
            sql_in("status", IMPORT_JOB_STATUSES), name="ck_dataset_import_jobs_status"
        ),
        {"schema": "dataset", "comment": "数据集导入任务表"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="任务ID（uuid4）")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    owner_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"), comment="上传者用户ID（关联 users.id 主键）"
    )
    filename: Mapped[str] = mapped_column(String(255), comment="原始文件名")
    extension: Mapped[str] = mapped_column(String(8), comment="扩展名：csv / xlsx / xls")
    file_size: Mapped[int] = mapped_column(BigInteger, default=0, comment="文件字节数")
    object_key: Mapped[str | None] = mapped_column(
        String(255), nullable=True, comment="MinIO 对象键；导入完成后清空"
    )
    status: Mapped[str] = mapped_column(String(16), default="queued", comment="状态")
    progress: Mapped[int] = mapped_column(Integer, default=0, comment="进度 0~100")
    phase: Mapped[str] = mapped_column(String(100), default="", comment="阶段文案")
    error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="失败原因")
    sheet_name: Mapped[str | None] = mapped_column(
        String(100), nullable=True, comment="工作表名；CSV 为 CSV"
    )
    rowcount: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="全量行数")
    columns: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="解析出的列：[{name, type}]",
    )
    preview_rows: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="前 200 行样例",
    )
    request: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="最近一次提交的字段设置",
    )
    result: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="完成后的数据集摘要",
    )
    dataset_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="SET NULL"), nullable=True,
        comment="创建出的数据集ID（关联 datasets.id 主键）",
    )


class DatasetShareRecord(Base):
    """人工数据集分享链接：令牌只存哈希与加密副本，吊销只写 revoked_at。"""

    __tablename__ = "dataset_shares"
    __table_args__ = (
        Index("uq_dataset_shares_token_hash", "token_hash", unique=True),
        CheckConstraint(
            sql_in("permission", SHARE_PERMISSIONS), name="ck_dataset_shares_permission"
        ),
        {"schema": "dataset", "comment": "人工数据集分享链接表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="分享ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), index=True,
        comment="数据集ID（关联 datasets.id 主键）",
    )
    token_hash: Mapped[str] = mapped_column(String(64), comment="令牌 SHA-256，公开接口的查找键")
    token_encrypted: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="Fernet 加密的令牌，列表回显链接用"
    )
    permission: Mapped[str] = mapped_column(String(8), comment="权限：view / edit")
    label: Mapped[str] = mapped_column(String(200), default="", server_default="", comment="备注")
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="到期时间；空表示长期有效"
    )
    revoked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="停用时间"
    )


class DatasetShareChangeRecord(Base):
    """外部维护者经可编辑链接提交的修改：审批通过才生成新版本；提交时间即 created_at。"""

    __tablename__ = "dataset_share_changes"
    __table_args__ = (
        Index("ix_dataset_share_changes_dataset_status", "dataset_id", "status"),
        Index("ix_dataset_share_changes_share", "share_id"),
        Index(
            "uq_dataset_share_changes_pending",
            "share_id",
            unique=True,
            postgresql_where=text("status = 'pending' AND is_deleted = false"),
        ),
        CheckConstraint(
            sql_in("status", SHARE_CHANGE_STATUSES), name="ck_dataset_share_changes_status"
        ),
        {"schema": "dataset", "comment": "人工数据集外部修改表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="变更ID")
    share_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.dataset_shares.id", ondelete="CASCADE"),
        comment="来源分享ID（关联 dataset_shares.id 主键）",
    )
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), comment="数据集ID（关联 datasets.id 主键）"
    )
    base_version_no: Mapped[int] = mapped_column(Integer, comment="提交时看到的版本号")
    edits: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), comment="{base_version_no, updates, inserts, deletes}"
    )
    summary: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="{updated, inserted, deleted, result_rows}",
    )
    status: Mapped[str] = mapped_column(String(16), default="pending", comment="状态")
    review_comment: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="审批意见"
    )
    reviewed_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="审批人用户ID（关联 users.id 主键）",
    )
    reviewed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="审批时间"
    )
    applied_version_no: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="通过后生成的版本号"
    )


class DatasetReviewEditRecord(Base):
    """成品数据集审核中的行级修正：只追加，同一单元格以最后一条为准；批准时写进物理表与变更集。"""

    __tablename__ = "dataset_review_edits"
    __table_args__ = (
        Index("ix_dataset_review_edits_version", "dataset_version_id", "id"),
        {"schema": "dataset", "comment": "成品数据集审核行级修正表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="修正ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="CASCADE"), comment="数据集ID（关联 datasets.id 主键）"
    )
    dataset_version_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="CASCADE"),
        comment="审核的版本ID（关联 dataset_versions.id 主键，即审核ID）",
    )
    row_pk: Mapped[str] = mapped_column(Text, comment="行主键：单主键为值本身，复合主键为紧凑 JSON 数组")
    field_name: Mapped[str] = mapped_column(String(200), comment="字段标识")
    old_value: Mapped[str | None] = mapped_column(Text, nullable=True, comment="客户端看到的原值")
    new_value: Mapped[str | None] = mapped_column(Text, nullable=True, comment="新值")
    edited_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="修改人用户ID（关联 users.id 主键）",
    )


class DatasetMigrationJobRecord(Base):
    """成品数据集迁移到人工数据集的任务：经 NATS 异步执行，只拷最新已批准版本。"""

    __tablename__ = "dataset_migration_jobs"
    __table_args__ = (
        Index("ix_dataset_migration_jobs_owner", "workspace_id", "owner_user_id", "created_at"),
        CheckConstraint(
            sql_in("status", MIGRATION_JOB_STATUSES), name="ck_dataset_migration_jobs_status"
        ),
        {"schema": "dataset", "comment": "成品数据集迁移任务表"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="任务ID（uuid4）")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    owner_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="CASCADE"), comment="提交人用户ID（关联 users.id 主键）"
    )
    source_dataset_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="SET NULL"), nullable=True,
        comment="源成品数据集ID（关联 datasets.id 主键）",
    )
    source_dataset_name: Mapped[str] = mapped_column(String(200), comment="源成品数据集名称")
    target_name: Mapped[str] = mapped_column(String(220), comment="副本名称")
    status: Mapped[str] = mapped_column(String(16), default="queued", comment="状态")
    progress: Mapped[int] = mapped_column(Integer, default=0, comment="进度 0~100")
    phase: Mapped[str] = mapped_column(String(100), default="", comment="阶段文案")
    error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="失败原因")
    result: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="完成后的副本摘要",
    )
    dataset_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="SET NULL"), nullable=True,
        comment="生成的人工数据集ID（关联 datasets.id 主键）",
    )


class PipelineVersionRecord(Base):
    """流水线发布快照：发布时写入，正式运行时比对，不一致即拒跑。"""

    __tablename__ = "pipeline_versions"
    __table_args__ = (
        Index("uq_pipeline_versions_pipeline_version", "pipeline_id", "version", unique=True),
        {"schema": "pipeline", "comment": "流水线发布快照表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="快照ID")
    pipeline_id: Mapped[int] = mapped_column(
        ForeignKey("pipeline.pipelines.id", ondelete="CASCADE"), comment="流水线ID（关联 pipelines.id 主键）"
    )
    version: Mapped[int] = mapped_column(Integer, comment="发布版本号")
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), comment="发布时的流水线定义"
    )
    column_definitions: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()), comment="发布时的字段契约"
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="发布人用户ID（关联 users.id 主键）",
    )


class PipelineRunRecord(Base):
    """流水线正式运行记录：由数据任务池触发（D4），试运行不建记录。"""

    __tablename__ = "pipeline_runs"
    __table_args__ = (
        Index("ix_pipeline_runs_pipeline_created", "pipeline_id", "created_at"),
        Index("ix_pipeline_runs_task_created", "task_id", "created_at"),
        Index("ix_pipeline_runs_created", "created_at"),
        CheckConstraint(sql_in("status", PIPELINE_RUN_STATUSES), name="ck_pipeline_runs_status"),
        CheckConstraint(
            f"trigger_type IS NULL OR {sql_in('trigger_type', PIPELINE_TRIGGER_TYPES)}",
            name="ck_pipeline_runs_trigger_type",
        ),
        {"schema": "pipeline", "comment": "流水线运行记录表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="运行ID")
    pipeline_id: Mapped[int] = mapped_column(
        ForeignKey("pipeline.pipelines.id", ondelete="CASCADE"), comment="流水线ID（关联 pipelines.id 主键）"
    )
    task_id: Mapped[int | None] = mapped_column(
        ForeignKey("pipeline.pipeline_tasks.id", ondelete="SET NULL"),
        nullable=True,
        comment="触发它的数据任务ID（关联 pipeline_tasks.id 主键），任务删除后置空",
    )
    status: Mapped[str] = mapped_column(String(16), default="pending", comment="状态")
    trigger_type: Mapped[str | None] = mapped_column(
        String(16), nullable=True, comment="触发方式：manual / scheduled"
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="开始时间"
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="结束时间"
    )
    stats: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment=(
            "运行统计，含引擎执行信息、行数、产物与输出样本。curated_dataset_id 及其列表关联 datasets.id 主键，"
            "n8n_execution.file_asset_ids 关联 pipeline_file_assets.id 主键"
        ),
    )
    error_log: Mapped[str | None] = mapped_column(Text, nullable=True, comment="错误日志")
    dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="产出的数据集版本ID（关联 dataset_versions.id 主键）",
    )


class PipelineScriptVersionRecord(Base):
    """Python 脚本的保存历史：每次保存冻结一版，只保留最近 20 版。"""

    __tablename__ = "pipeline_script_versions"
    __table_args__ = (
        Index(
            "uq_pipeline_script_versions_pipeline_no", "pipeline_id", "version_no", unique=True
        ),
        {"schema": "pipeline", "comment": "流水线脚本版本表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="脚本版本ID")
    pipeline_id: Mapped[int] = mapped_column(
        ForeignKey("pipeline.pipelines.id", ondelete="CASCADE"), comment="流水线ID（关联 pipelines.id 主键）"
    )
    version_no: Mapped[int] = mapped_column(Integer, comment="版本号，从 1 开始")
    script: Mapped[str] = mapped_column(Text, comment="脚本全文")
    output_columns: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment="保存复验时的输出列",
    )
    row_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0", comment="输出行数")
    duration_ms: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="复验执行耗时（毫秒）"
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="保存人用户ID（关联 users.id 主键）",
    )


class PipelineFileAssetRecord(Base):
    """流水线文件资产：n8n 经文件网关上传，输出行里以 file_ref 引用；预览成功保留、正式运行成功提交。"""

    __tablename__ = "pipeline_file_assets"
    __table_args__ = (
        Index(
            "uq_pipeline_file_assets_invocation_key",
            "pipeline_id",
            "invocation_id",
            "idempotency_key",
            unique=True,
        ),
        Index("ix_pipeline_file_assets_expiry", "status", "expires_at"),
        Index("uq_pipeline_file_assets_share", "share_token_hash", unique=True),
        CheckConstraint(
            sql_in("purpose", FILE_ASSET_PURPOSES), name="ck_pipeline_file_assets_purpose"
        ),
        CheckConstraint(
            sql_in("status", FILE_ASSET_STATUSES), name="ck_pipeline_file_assets_status"
        ),
        {"schema": "pipeline", "comment": "流水线文件资产表"},
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, comment="资产ID（uuid4）")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    pipeline_id: Mapped[int | None] = mapped_column(
        ForeignKey("pipeline.pipelines.id", ondelete="SET NULL"), nullable=True,
        comment="流水线ID（关联 pipelines.id 主键）",
    )
    workflow_id: Mapped[str] = mapped_column(String(100), comment="n8n 工作流ID")
    invocation_id: Mapped[str] = mapped_column(
        String(100),
        comment="执行ID，task-run-<id> 关联 pipeline_runs.id 主键，试运行使用临时 UUID",
    )
    owner_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="触发执行的用户ID（关联 users.id 主键）",
    )
    dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="CASCADE"),
        nullable=True,
        comment="提交后关联的数据集版本ID（关联 dataset_versions.id 主键）",
    )
    purpose: Mapped[str] = mapped_column(String(16), comment="用途：preview / run")
    status: Mapped[str] = mapped_column(String(16), default="ready", comment="状态")
    idempotency_key: Mapped[str] = mapped_column(String(200), comment="上传幂等键")
    original_name: Mapped[str] = mapped_column(String(500), comment="原始文件名")
    object_key: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="MinIO 对象键；删除后清空"
    )
    size: Mapped[int] = mapped_column(BigInteger, comment="字节数")
    content_type: Mapped[str] = mapped_column(String(200), comment="内容类型")
    sha256: Mapped[str] = mapped_column(String(64), comment="内容 SHA-256")
    expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="过期时间；空表示永久保留"
    )
    share_token_hash: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="匿名分享令牌 SHA-256"
    )
    share_token_encrypted: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="Fernet 加密的匿名分享令牌"
    )
    share_created_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="匿名分享创建时间"
    )
    share_revoked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="匿名分享吊销时间"
    )
    committed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="提交时间"
    )


class PipelineTaskRecord(Base):
    """数据任务：按计划执行一条已发布的流水线，产物按入库方式写进成品数据集（docs/data-integration-design.html D4）。"""

    __tablename__ = "pipeline_tasks"
    __table_args__ = (
        Index("ix_pipeline_tasks_workspace_created", "workspace_id", "created_at"),
        Index("ix_pipeline_tasks_pipeline", "pipeline_id"),
        Index("ix_pipeline_tasks_lease", "status", "lease_expires_at"),
        CheckConstraint(sql_in("write_mode", WRITE_MODES), name="ck_pipeline_tasks_write_mode"),
        CheckConstraint(
            sql_in("schedule_type", TASK_SCHEDULE_TYPES), name="ck_pipeline_tasks_schedule_type"
        ),
        CheckConstraint(sql_in("status", TASK_STATUSES), name="ck_pipeline_tasks_status"),
        {"schema": "pipeline", "comment": "数据任务表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="任务ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    pipeline_id: Mapped[int] = mapped_column(
        ForeignKey("pipeline.pipelines.id", ondelete="RESTRICT"),
        comment="调度的流水线ID（关联 pipelines.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(200), comment="任务名称")
    description: Mapped[str] = mapped_column(Text, default="", server_default="", comment="任务描述")
    write_mode: Mapped[str] = mapped_column(
        String(16), default="overwrite", server_default="overwrite", comment="入库方式"
    )
    primary_key: Mapped[str] = mapped_column(
        String(200), default="", server_default="", comment="流水线发布契约主键的快照，逗号分隔"
    )
    soft_delete_column: Mapped[str] = mapped_column(
        String(200), default="", server_default="", comment="主键合并时的软删除标识列"
    )
    skip_empty: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true"), comment="空输出保护"
    )
    cursor_column: Mapped[str] = mapped_column(
        String(200), default="", server_default="", comment="增量游标列"
    )
    last_cursor_value: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="上次成功运行推进到的水位"
    )
    schedule_type: Mapped[str] = mapped_column(
        String(16), default="MANUAL", server_default="MANUAL", comment="调度方式"
    )
    cron_expression: Mapped[str] = mapped_column(
        String(100), default="", server_default="", comment="Cron 表达式（标准 5 段）"
    )
    interval_seconds: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="固定间隔秒数"
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true"), comment="是否启用"
    )
    status: Mapped[str] = mapped_column(
        String(16), default="idle", server_default="idle", comment="最近一次运行状态"
    )
    execution_token: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="执行租约令牌"
    )
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="执行租约到期时间"
    )
    last_run_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最近一次运行时间"
    )
    last_rows: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="最近一次运行的输出行数"
    )
    last_error: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="最近一次运行的错误"
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )
