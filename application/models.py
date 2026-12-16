"""本体驱动应用、不可变修订、制品及构建记录。"""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, json_type


class ApplicationRecord(Base):
    __tablename__ = "applications"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="ck_applications_name"),
        CheckConstraint(
            "visibility IN ('private', 'workspace')", name="ck_applications_visibility"
        ),
        ForeignKeyConstraint(
            ["id", "draft_revision_id"],
            [
                "application.application_draft_revisions.application_id",
                "application.application_draft_revisions.id",
            ],
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_applications_draft_revision",
        ),
        ForeignKeyConstraint(
            ["id", "current_version_id"],
            [
                "application.application_versions.application_id",
                "application.application_versions.id",
            ],
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_applications_current_version",
        ),
        {"schema": "application", "comment": "本体驱动应用及当前草稿和发布指针"},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True, comment="应用 ID")
    workspace_id: Mapped[int] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="RESTRICT"),
        comment="所属工作区 ID（关联 workspaces.id 主键）",
    )
    developer_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="应用开发者用户 ID（关联 users.id 主键）",
    )
    initial_ontology_release_id: Mapped[int] = mapped_column(
        ForeignKey(
            "ontology.ontology_versions.id",
            name="fk_applications_initial_ontology_release",
            ondelete="RESTRICT",
        ),
        index=True,
        comment="创建应用时绑定的本体发布版 ID（关联 ontology_versions.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(80), comment="应用显示名称")
    description: Mapped[str] = mapped_column(Text, server_default="", comment="应用简介")
    visibility: Mapped[str] = mapped_column(
        String(16), server_default="private", comment="应用可见范围，私有或发布后对工作区可见"
    )
    draft_revision_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="当前草稿修订 ID（关联 application_draft_revisions.id 主键）",
    )
    current_version_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="当前发布版本 ID（关联 application_versions.id 主键）",
    )


Index(
    "ix_applications_workspace_updated",
    ApplicationRecord.workspace_id,
    ApplicationRecord.updated_at.desc(),
    ApplicationRecord.id.desc(),
    postgresql_where=text("is_deleted = false"),
)


class ApplicationArtifactRecord(Base):
    __tablename__ = "application_artifacts"
    __table_args__ = (
        UniqueConstraint("application_id", "id", name="uq_application_artifacts_application_id"),
        UniqueConstraint(
            "application_id", "kind", "content_hash", name="uq_application_artifacts_content"
        ),
        CheckConstraint("kind IN ('source', 'frontend')", name="ck_application_artifacts_kind"),
        CheckConstraint(
            "content_hash ~ '^[0-9a-f]{64}$'", name="ck_application_artifacts_content_hash"
        ),
        CheckConstraint("size_bytes > 0", name="ck_application_artifacts_size"),
        CheckConstraint(
            "(kind = 'frontend') = (entrypoint IS NOT NULL)",
            name="ck_application_artifacts_entrypoint",
        ),
        {"schema": "application", "comment": "应用全量源码 ZIP 和静态前端制品"},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True, comment="制品 ID")
    application_id: Mapped[int] = mapped_column(
        ForeignKey("application.applications.id", ondelete="RESTRICT"),
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    kind: Mapped[str] = mapped_column(String(16), comment="制品类型，源码或静态前端产物")
    content_hash: Mapped[str] = mapped_column(String(64), comment="制品 SHA-256 哈希")
    storage_key: Mapped[str] = mapped_column(Text, comment="制品在 MinIO 中的对象键")
    size_bytes: Mapped[int] = mapped_column(BigInteger, comment="制品大小，单位字节")
    entrypoint: Mapped[str | None] = mapped_column(Text, comment="静态前端入口文件的相对路径")


class ApplicationDraftRevisionRecord(Base):
    __tablename__ = "application_draft_revisions"
    __table_args__ = (
        UniqueConstraint("application_id", "id", name="uq_application_revisions_application_id"),
        UniqueConstraint(
            "application_id", "revision_number", name="uq_application_revisions_number"
        ),
        ForeignKeyConstraint(
            ["application_id", "parent_revision_id"],
            [
                "application.application_draft_revisions.application_id",
                "application.application_draft_revisions.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_revisions_parent",
        ),
        ForeignKeyConstraint(
            ["application_id", "source_artifact_id"],
            [
                "application.application_artifacts.application_id",
                "application.application_artifacts.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_revisions_source",
        ),
        CheckConstraint("revision_number > 0", name="ck_application_revisions_number"),
        CheckConstraint(
            "parent_revision_id IS DISTINCT FROM id", name="ck_application_revisions_parent"
        ),
        CheckConstraint(
            "jsonb_typeof(definition) = 'object'", name="ck_application_revisions_definition"
        ),
        Index("ix_application_revisions_ontology_release", "ontology_release_id"),
        {"schema": "application", "comment": "应用的不可变草稿修订"},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True, comment="修订 ID")
    application_id: Mapped[int] = mapped_column(
        ForeignKey("application.applications.id", ondelete="RESTRICT"),
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    ontology_release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="RESTRICT"),
        comment="绑定的本体发布版 ID（关联 ontology_versions.id 主键）",
    )
    revision_number: Mapped[int] = mapped_column(comment="应用内递增的修订编号")
    parent_revision_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="父修订 ID（关联 application_draft_revisions.id 主键）",
    )
    source_artifact_id: Mapped[int] = mapped_column(
        BigInteger,
        comment="全量源码 ZIP 制品 ID（关联 application_artifacts.id 主键）",
    )
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="本次修订的运行定义"
    )
    summary: Mapped[str] = mapped_column(Text, server_default="", comment="修订变更摘要")
    created_by_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="创建修订的用户 ID（关联 users.id 主键）",
    )


class ApplicationBuildRecord(Base):
    __tablename__ = "application_builds"
    __table_args__ = (
        UniqueConstraint("application_id", "id", name="uq_application_builds_application_id"),
        UniqueConstraint("application_id", "revision_id", "id", name="uq_application_builds_revision_id"),
        ForeignKeyConstraint(
            ["application_id", "revision_id"],
            [
                "application.application_draft_revisions.application_id",
                "application.application_draft_revisions.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_builds_revision",
        ),
        ForeignKeyConstraint(
            ["application_id", "source_artifact_id"],
            [
                "application.application_artifacts.application_id",
                "application.application_artifacts.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_builds_source",
        ),
        ForeignKeyConstraint(
            ["application_id", "output_artifact_id"],
            [
                "application.application_artifacts.application_id",
                "application.application_artifacts.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_builds_output",
        ),
        CheckConstraint("input_hash ~ '^[0-9a-f]{64}$'", name="ck_application_builds_input_hash"),
        CheckConstraint(
            "jsonb_typeof(toolchain) = 'object'", name="ck_application_builds_toolchain"
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'succeeded', 'failed')",
            name="ck_application_builds_status",
        ),
        CheckConstraint(
            "phase IN ('creating_sandbox', 'initializing', 'snapshotting_source', 'installing_dependencies', "
            "'starting_dev_server', 'checking', 'building_frontend', 'packaging', "
            "'uploading_preview')",
            name="ck_application_builds_phase",
        ),
        CheckConstraint(
            "(status = 'succeeded') = (output_artifact_id IS NOT NULL)",
            name="ck_application_builds_output",
        ),
        CheckConstraint(
            "(status = 'failed') = (error_code IS NOT NULL)", name="ck_application_builds_error"
        ),
        CheckConstraint(
            "(status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)",
            name="ck_application_builds_finished",
        ),
        CheckConstraint(
            "(lease_token IS NULL) = (lease_expires_at IS NULL)",
            name="ck_application_builds_lease_pair",
        ),
        CheckConstraint(
            "(status = 'running') = (lease_token IS NOT NULL)", name="ck_application_builds_lease"
        ),
        CheckConstraint(
            "(status = 'running') = (phase IS NOT NULL)", name="ck_application_builds_running_phase"
        ),
        CheckConstraint(
            "(status <> 'queued') = (started_at IS NOT NULL)", name="ck_application_builds_started"
        ),
        CheckConstraint(
            "finished_at IS NULL OR finished_at >= started_at", name="ck_application_builds_times"
        ),
        Index(
            "ix_application_builds_queue",
            "created_at",
            "id",
            postgresql_where=text("status = 'queued' AND is_deleted = false"),
        ),
        Index(
            "ix_application_builds_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'running' AND is_deleted = false"),
        ),
        Index(
            "uq_application_builds_reusable",
            "application_id",
            func.coalesce(text("revision_id"), 0),
            "input_hash",
            unique=True,
            postgresql_where=text(
                "status IN ('queued', 'running', 'succeeded') AND is_deleted = false"
            ),
        ),
        {"schema": "application", "comment": "应用构建任务及执行结果"},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True, comment="构建 ID")
    application_id: Mapped[int] = mapped_column(
        ForeignKey(
            "application.applications.id",
            name="fk_application_builds_application_id",
            ondelete="RESTRICT",
        ),
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    revision_id: Mapped[int] = mapped_column(
        BigInteger,
        nullable=True,
        comment="构建使用的草稿修订 ID（关联 application_draft_revisions.id 主键），空表示镜像模板",
    )
    input_hash: Mapped[str] = mapped_column(String(64), comment="构建输入指纹")
    toolchain: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="构建工具链及版本信息"
    )
    status: Mapped[str] = mapped_column(String(16), server_default="queued", comment="构建状态")
    phase: Mapped[str | None] = mapped_column(String(32), comment="运行中的构建阶段")
    output_artifact_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="静态前端制品 ID（关联 application_artifacts.id 主键）",
    )
    source_artifact_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="本次构建固定的全量源码制品 ID（关联 application_artifacts.id 主键）",
    )
    error_code: Mapped[str | None] = mapped_column(String(64), comment="构建失败错误码")
    error_message: Mapped[str | None] = mapped_column(Text, comment="构建失败的用户可读说明")
    lease_owner: Mapped[str | None] = mapped_column(String(128), comment="当前构建租约持有者")
    lease_token: Mapped[UUID | None] = mapped_column(comment="当前构建租约令牌")
    lease_expires_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="构建租约到期时间"
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="构建开始时间"
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="构建结束时间"
    )


Index(
    "ix_application_builds_last_success",
    ApplicationBuildRecord.application_id,
    ApplicationBuildRecord.finished_at.desc(),
    ApplicationBuildRecord.id.desc(),
    postgresql_where=text("status = 'succeeded' AND is_deleted = false"),
)


class ApplicationRuntimeRecord(Base):
    __tablename__ = "application_runtimes"
    __table_args__ = (
        ForeignKeyConstraint(
            ["application_id", "active_artifact_id"],
            [
                "application.application_artifacts.application_id",
                "application.application_artifacts.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_runtimes_active_artifact",
        ),
        ForeignKeyConstraint(
            ["application_id", "candidate_artifact_id"],
            [
                "application.application_artifacts.application_id",
                "application.application_artifacts.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_runtimes_candidate_artifact",
        ),
        ForeignKeyConstraint(
            ["application_id", "candidate_build_id"],
            ["application.application_builds.application_id", "application.application_builds.id"],
            ondelete="RESTRICT",
            name="fk_application_runtimes_candidate_build",
        ),
        ForeignKeyConstraint(
            ["application_id", "active_build_id"],
            ["application.application_builds.application_id", "application.application_builds.id"],
            ondelete="RESTRICT",
            name="fk_application_runtimes_active_build",
        ),
        ForeignKeyConstraint(
            ["application_id", "latest_build_id"],
            ["application.application_builds.application_id", "application.application_builds.id"],
            ondelete="RESTRICT",
            name="fk_application_runtimes_latest_build",
        ),
        ForeignKeyConstraint(
            ["application_id", "target_revision_id"],
            [
                "application.application_draft_revisions.application_id",
                "application.application_draft_revisions.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_runtimes_target_revision",
        ),
        CheckConstraint(
            "status IN ('queued', 'building', 'candidate_ready', 'ready', 'failed')",
            name="ck_application_runtimes_status",
        ),
        CheckConstraint(
            "(status = 'failed') = (error_code IS NOT NULL)",
            name="ck_application_runtimes_error",
        ),
        CheckConstraint(
            "phase IS NULL OR phase IN ('creating_sandbox', 'initializing', "
            "'snapshotting_source', 'installing_dependencies', 'starting_dev_server', 'checking', "
            "'building_frontend', 'packaging', 'uploading_preview')",
            name="ck_application_runtimes_phase",
        ),
        Index("ix_application_runtimes_updated", "updated_at"),
        {"schema": "application", "comment": "应用开发运行状态及可预览制品指针"},
    )

    application_id: Mapped[int] = mapped_column(
        ForeignKey("application.applications.id", ondelete="RESTRICT"),
        primary_key=True,
        comment="应用 ID（关联 applications.id 主键）",
    )
    latest_build_id: Mapped[int | None] = mapped_column(
        BigInteger, comment="最近排队构建 ID（关联 application_builds.id 主键）"
    )
    target_revision_id: Mapped[int | None] = mapped_column(
        BigInteger,
        comment="最近构建目标修订 ID（关联 application_draft_revisions.id 主键），空表示模板",
    )
    status: Mapped[str] = mapped_column(
        String(24), server_default="queued", comment="最近构建状态"
    )
    phase: Mapped[str | None] = mapped_column(String(32), comment="最近构建阶段")
    active_artifact_id: Mapped[int | None] = mapped_column(
        BigInteger, comment="当前活跃预览制品 ID（关联 application_artifacts.id 主键）"
    )
    active_build_id: Mapped[int | None] = mapped_column(
        BigInteger, comment="当前活跃预览构建 ID（关联 application_builds.id 主键）"
    )
    candidate_artifact_id: Mapped[int | None] = mapped_column(
        BigInteger, comment="待确认的候选预览制品 ID（关联 application_artifacts.id 主键）"
    )
    candidate_build_id: Mapped[int | None] = mapped_column(
        BigInteger, comment="待确认的候选预览构建 ID（关联 application_builds.id 主键）"
    )
    error_code: Mapped[str | None] = mapped_column(String(64), comment="最近构建失败错误码")
    error_message: Mapped[str | None] = mapped_column(Text, comment="最近构建失败的用户可读说明")


class ApplicationVersionRecord(Base):
    __tablename__ = "application_versions"
    __table_args__ = (
        UniqueConstraint("application_id", "id", name="uq_application_versions_application_id"),
        UniqueConstraint("application_id", "version_number", name="uq_application_versions_number"),
        ForeignKeyConstraint(
            ["application_id", "revision_id", "build_id"],
            [
                "application.application_builds.application_id",
                "application.application_builds.revision_id",
                "application.application_builds.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_versions_build",
        ),
        CheckConstraint(
            r"version_number ~ '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'",
            name="ck_application_versions_number",
        ),
        {"schema": "application", "comment": "应用发布版本及其固定的构建和修订"},
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True, comment="发布版本 ID")
    application_id: Mapped[int] = mapped_column(
        BigInteger,
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    version_number: Mapped[str] = mapped_column(String(24), comment="应用内唯一的发布版本号")
    revision_id: Mapped[int] = mapped_column(
        BigInteger, index=True, comment="发布绑定的草稿修订 ID（关联 application_draft_revisions.id 主键）"
    )
    build_id: Mapped[int] = mapped_column(
        BigInteger,
        comment="发布使用的成功构建 ID（关联 application_builds.id 主键）",
    )
    release_notes: Mapped[str] = mapped_column(Text, server_default="", comment="发布说明")
    published_by_user_id: Mapped[int] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="确认发布的用户 ID（关联 users.id 主键）",
    )
    published_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="发布时间"
    )
