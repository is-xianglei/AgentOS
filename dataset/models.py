"""数据资产的 ORM：数据集、不可变版本、成品数据集变更集、写锁、版本事件、流水线登记。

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
        {"comment": "数据集表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="数据集ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("workspaces.id", ondelete="CASCADE"), index=True, comment="所属工作区ID"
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
            "pipelines.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_datasets_producer_pipeline_id",
        ),
        nullable=True,
        comment="产出它的流水线ID",
    )
    output_key: Mapped[str | None] = mapped_column(
        String(100), nullable=True, comment="流水线输出口"
    )
    latest_version_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            "dataset_versions.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_datasets_latest_version_id",
        ),
        nullable=True,
        comment="最新版本ID",
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("users.id", ondelete="RESTRICT"), nullable=True, comment="创建者用户ID"
    )


class DatasetVersionRecord(Base):
    """数据集版本：不可变，新数据写成新版本。"""

    __tablename__ = "dataset_versions"
    __table_args__ = (
        Index("uq_dataset_versions_dataset_no", "dataset_id", "version_no", unique=True),
        CheckConstraint(
            sql_in("review_status", REVIEW_STATUSES), name="ck_dataset_versions_review_status"
        ),
        {"comment": "数据集版本表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="版本ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), comment="所属数据集ID"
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
        ForeignKey("users.id", ondelete="SET NULL"), nullable=True, comment="审核人用户ID"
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
        {"comment": "成品数据集变更集表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), index=True, comment="数据集ID"
    )
    dataset_version_id: Mapped[int] = mapped_column(
        ForeignKey("dataset_versions.id", ondelete="CASCADE"), comment="版本ID"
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
        {"comment": "成品数据集变更集明细表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    changeset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset_changesets.id", ondelete="CASCADE"), comment="变更集ID"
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
    __table_args__ = ({"comment": "数据集写锁表"},)

    lock_key: Mapped[str] = mapped_column(
        String(100), primary_key=True, comment="锁键，如 dataset:42"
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
        {"comment": "数据集版本事件表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="事件ID")
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("datasets.id", ondelete="CASCADE"), index=True, comment="数据集ID"
    )
    dataset_version_id: Mapped[int] = mapped_column(
        ForeignKey("dataset_versions.id", ondelete="CASCADE"), comment="版本ID"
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
    """流水线登记：本期只登记流水线和产出关系，不实现执行引擎。"""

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
        {"comment": "流水线表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="流水线ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("workspaces.id", ondelete="CASCADE"), index=True, comment="所属工作区ID"
    )
    name: Mapped[str] = mapped_column(String(200), comment="流水线名称")
    domain: Mapped[str] = mapped_column(
        String(64), default="", server_default="", comment="业务领域"
    )
    description: Mapped[str] = mapped_column(Text, default="", server_default="", comment="说明")
    engine: Mapped[str] = mapped_column(String(16), comment="执行引擎：n8n / python")
    status: Mapped[str] = mapped_column(String(16), default="draft", comment="状态")
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true"), comment="是否启用"
    )
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", comment="定义版本")
    source_dataset_id: Mapped[int | None] = mapped_column(
        ForeignKey("datasets.id", ondelete="SET NULL"), nullable=True, comment="输入数据集ID"
    )
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="流水线定义",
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
        ForeignKey("users.id", ondelete="RESTRICT"), nullable=True, comment="创建者用户ID"
    )
