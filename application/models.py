"""本体驱动应用、多版本草稿、制品及构建记录。"""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type


class ApplicationRecord(Base):
    __tablename__ = "applications"
    __table_args__ = (
        CheckConstraint("btrim(name) <> ''", name="ck_applications_name"),
        CheckConstraint(
            "visibility IN ('private', 'workspace')", name="ck_applications_visibility"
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
        {"schema": "application", "comment": "本体驱动应用及线上版本指针"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="应用 ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="RESTRICT"),
        comment="所属工作区 ID（关联 workspaces.id 主键）",
    )
    developer_user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="应用开发者用户 ID（关联 users.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(80), comment="应用显示名称")
    description: Mapped[str] = mapped_column(Text, server_default="", comment="应用简介")
    visibility: Mapped[str] = mapped_column(
        String(16), server_default="private", comment="应用可见范围，私有或发布后对工作区可见"
    )
    current_version_id: Mapped[UUID | None] = mapped_column(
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
        UniqueConstraint("kind", "content_hash", name="uq_application_artifacts_content"),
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

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="制品 ID")
    kind: Mapped[str] = mapped_column(String(16), comment="制品类型，源码或静态前端产物")
    content_hash: Mapped[str] = mapped_column(String(64), comment="制品 SHA-256 哈希")
    storage_key: Mapped[str] = mapped_column(Text, comment="制品在 MinIO 中的对象键")
    size_bytes: Mapped[int] = mapped_column(BigInteger, comment="制品大小，单位字节")
    entrypoint: Mapped[str | None] = mapped_column(Text, comment="静态前端入口文件的相对路径")


class ApplicationTemplateReleaseRecord(Base):
    __tablename__ = "application_template_releases"
    __table_args__ = (
        UniqueConstraint("template_name", "version_number", name="uq_application_template_release"),
        CheckConstraint(
            "jsonb_typeof(protected_files) = 'array' AND jsonb_array_length(protected_files) > 0",
            name="ck_application_template_files",
        ),
        CheckConstraint(
            "jsonb_typeof(toolchain) = 'object'", name="ck_application_template_toolchain"
        ),
        {"schema": "application", "comment": "固定工程源码和运行 SDK 的模板发布版"},
    )
    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="模板发布版 ID")
    template_name: Mapped[str] = mapped_column(String(80), comment="模板名称")
    version_number: Mapped[str] = mapped_column(String(32), comment="模板版本号")
    sandbox_template_id: Mapped[str | None] = mapped_column(
        String(128), comment="历史模板登记时的沙箱平台模板标识"
    )
    image_digest: Mapped[str | None] = mapped_column(
        String(128), comment="历史模板登记时的沙箱镜像摘要或引用"
    )
    source_artifact_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_artifacts.id", ondelete="RESTRICT"),
        comment="模板完整源码 ID（关联 application_artifacts.id 主键）",
    )
    runtime_sdk_version: Mapped[str] = mapped_column(String(32), comment="运行 SDK 版本")
    toolchain: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="构建工具及版本"
    )
    protected_files: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()), default=list, comment="受保护的文件相对路径"
    )
    published_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="模板发布时间")


class ApplicationVersionRecord(Base):
    __tablename__ = "application_versions"
    __table_args__ = (
        UniqueConstraint("application_id", "id", name="uq_application_versions_application_id"),
        ForeignKeyConstraint(
            ["application_id", "base_version_id"],
            [
                "application.application_versions.application_id",
                "application.application_versions.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_versions_base",
        ),
        ForeignKeyConstraint(
            ["id", "build_id"],
            [
                "application.application_builds.application_version_id",
                "application.application_builds.id",
            ],
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_application_versions_build",
        ),
        CheckConstraint(
            "base_version_id IS DISTINCT FROM id AND edit_sequence >= 0",
            name="ck_application_versions_base",
        ),
        CheckConstraint(
            "jsonb_typeof(definition) = 'object'", name="ck_application_versions_definition"
        ),
        CheckConstraint(
            "(version_type = 'draft' AND build_id IS NULL AND published_at IS NULL "
            "AND published_by_user_id IS NULL AND release_notes IS NULL) OR "
            "(version_type = 'release' AND version_number IS NOT NULL AND build_id IS NOT NULL "
            "AND published_at IS NOT NULL AND published_by_user_id IS NOT NULL)",
            name="ck_application_versions_state",
        ),
        CheckConstraint(
            r"version_number ~ '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'",
            name="ck_application_versions_number",
        ),
        Index(
            "uq_application_versions_number",
            "application_id",
            "version_number",
            unique=True,
            postgresql_where=text("version_type = 'release'"),
        ),
        Index(
            "ix_application_versions_drafts",
            "application_id",
            text("updated_at DESC"),
            postgresql_where=text("version_type = 'draft' AND is_deleted = false"),
        ),
        {"schema": "application", "comment": "独立开发草稿与原位冻结的正式版本"},
    )
    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="应用版本 ID")
    application_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.applications.id", ondelete="RESTRICT"),
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    version_type: Mapped[str] = mapped_column(
        String(16), server_default="draft", comment="草稿或正式发布版"
    )
    version_number: Mapped[str | None] = mapped_column(String(32), comment="目标版本号，发布时确定")
    base_version_id: Mapped[UUID | None] = mapped_column(
        comment="派生来源正式版 ID（关联 application_versions.id 主键）"
    )
    edit_sequence: Mapped[int] = mapped_column(
        BigInteger, server_default="0", comment="版本内编辑序号，用于并发控制"
    )
    template_release_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_template_releases.id", ondelete="RESTRICT"),
        comment="模板发布版 ID（关联 application_template_releases.id 主键）",
    )
    source_artifact_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_artifacts.id", ondelete="RESTRICT"),
        index=True,
        comment="完整源码 ID（关联 application_artifacts.id 主键）",
    )
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="运行定义，本体 ID 关联 ontologies.id 主键，存放对象、关系、动作和页面命令",
    )
    build_id: Mapped[UUID | None] = mapped_column(
        comment="正式发布构建 ID（关联 application_builds.id 主键）"
    )
    release_notes: Mapped[str | None] = mapped_column(Text, comment="发布说明")
    published_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="发布人 ID（关联 users.id 主键）",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="正式发布时间"
    )


class ApplicationWorkspaceRecord(Base):
    """草稿的持久卷与可替换的计算实例。软删除提交后，回收任务才能释放资源。"""

    __tablename__ = "application_workspaces"
    __table_args__ = (
        CheckConstraint(
            "(operation_id IS NULL) = (operation_deadline IS NULL) AND edit_sequence >= 0",
            name="ck_application_workspaces_operation",
        ),
        Index(
            "uq_application_workspaces_active",
            "application_version_id",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index(
            "ix_application_workspaces_cleanup",
            "operation_deadline",
            postgresql_where=text("is_deleted AND cleaned_at IS NULL"),
        ),
        {"schema": "application", "comment": "应用草稿的独立开发卷和沙箱"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="开发工作区 ID，也是持久卷名称的唯一后缀")
    application_version_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_versions.id", ondelete="RESTRICT"),
        comment="所属应用草稿 ID（关联 application_versions.id 主键）",
    )
    edit_sequence: Mapped[int] = mapped_column(BigInteger, comment="卷内源码最近保存的编辑序号")
    owner_session_id: Mapped[UUID | None] = mapped_column(
        comment="未保存改动的归属会话 ID（关联 sessions.id 主键，删除会话后仍保留改动）",
    )
    initialized: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), comment="是否已经完成首次源码恢复"
    )
    sandbox_id: Mapped[str | None] = mapped_column(Text, comment="当前 Cube 沙箱外部标识")
    access_token: Mapped[str | None] = mapped_column(Text, comment="沙箱数据面访问凭据")
    operation_id: Mapped[UUID | None] = mapped_column(comment="当前工具操作或回收任务的租约标识")
    operation_deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="操作租约到期时间"
    )
    cleaned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), comment="沙箱与持久卷全部回收成功的时间"
    )


class ApplicationVersionOntologyBindingRecord(Base):
    __tablename__ = "application_version_ontology_bindings"
    __table_args__ = ({"schema": "application", "comment": "按版本固定的本体发布版集合"},)
    application_version_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_versions.id", ondelete="RESTRICT"),
        primary_key=True,
        comment="应用版本 ID（关联 application_versions.id 主键）",
    )
    ontology_release_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="RESTRICT"),
        primary_key=True,
        index=True,
        comment="本体发布版 ID（关联 ontology_versions.id 主键）",
    )


class ApplicationBuildRecord(Base):
    __tablename__ = "application_builds"
    __table_args__ = (
        UniqueConstraint("application_version_id", "id", name="uq_application_builds_version_id"),
        ForeignKeyConstraint(
            ["application_id", "application_version_id"],
            [
                "application.application_versions.application_id",
                "application.application_versions.id",
            ],
            ondelete="RESTRICT",
            name="fk_application_builds_version",
        ),
        CheckConstraint(
            "jsonb_typeof(definition_snapshot) = 'object' AND jsonb_typeof(ontology_release_ids) = 'array'",
            name="ck_application_builds_snapshot",
        ),
        CheckConstraint(
            "jsonb_typeof(diagnostics) = 'array'",
            name="ck_application_builds_diagnostics",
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
            "application_version_id",
            "edit_sequence",
            "input_hash",
            unique=True,
            postgresql_where=text(
                "status IN ('queued', 'running', 'succeeded') AND is_deleted = false"
            ),
        ),
        {"schema": "application", "comment": "应用构建任务及执行结果"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="构建 ID")
    application_id: Mapped[UUID] = mapped_column(
        ForeignKey(
            "application.applications.id",
            name="fk_application_builds_application_id",
            ondelete="RESTRICT",
        ),
        comment="所属应用 ID（关联 applications.id 主键）",
    )
    application_version_id: Mapped[UUID] = mapped_column(
        comment="应用版本 ID（关联 application_versions.id 主键）"
    )
    edit_sequence: Mapped[int] = mapped_column(BigInteger, comment="构建排队时的草稿编辑序号")
    template_release_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_template_releases.id", ondelete="RESTRICT"),
        comment="模板发布版 ID（关联 application_template_releases.id 主键）",
    )
    definition_snapshot: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="构建运行定义快照，本体 ID 关联 ontologies.id 主键",
    )
    ontology_release_ids: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="本体发布版 ID 列表（关联 ontology_versions.id 主键）",
    )
    input_hash: Mapped[str] = mapped_column(String(64), comment="构建输入指纹")
    runtime_template_ref: Mapped[str | None] = mapped_column(
        String(128), comment="最近一次认领构建时选用的沙箱模板标识"
    )
    toolchain: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="构建工具链及版本信息"
    )
    status: Mapped[str] = mapped_column(String(16), server_default="queued", comment="构建状态")
    phase: Mapped[str | None] = mapped_column(String(32), comment="运行中的构建阶段")
    output_artifact_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("application.application_artifacts.id", ondelete="RESTRICT"),
        index=True,
        comment="静态前端制品 ID（关联 application_artifacts.id 主键）",
    )
    source_artifact_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_artifacts.id", ondelete="RESTRICT"),
        index=True,
        comment="本次构建固定的全量源码制品 ID（关联 application_artifacts.id 主键）",
    )
    error_code: Mapped[str | None] = mapped_column(String(64), comment="构建失败错误码")
    error_message: Mapped[str | None] = mapped_column(Text, comment="构建失败的用户可读说明")
    diagnostics: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="构建诊断列表，包含阶段、文件、行列号、错误码和消息",
    )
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
        *(
            ForeignKeyConstraint(
                ["application_version_id", field],
                [
                    "application.application_builds.application_version_id",
                    "application.application_builds.id",
                ],
                ondelete="RESTRICT",
                name=f"fk_application_runtimes_{field}",
            )
            for field in ("latest_build_id", "active_build_id", "candidate_build_id")
        ),
        CheckConstraint(
            "(status = 'candidate_ready') = (candidate_build_id IS NOT NULL)",
            name="ck_application_runtime_candidate",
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

    application_version_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.application_versions.id", ondelete="RESTRICT"),
        primary_key=True,
        comment="草稿版本 ID（关联 application_versions.id 主键）",
    )
    latest_build_id: Mapped[UUID] = mapped_column(
        index=True, comment="最近排队构建 ID（关联 application_builds.id 主键）"
    )
    status: Mapped[str] = mapped_column(String(24), server_default="queued", comment="最近构建状态")
    phase: Mapped[str | None] = mapped_column(String(32), comment="最近构建阶段")
    active_build_id: Mapped[UUID | None] = mapped_column(
        comment="当前活跃预览构建 ID（关联 application_builds.id 主键）"
    )
    candidate_build_id: Mapped[UUID | None] = mapped_column(
        comment="待确认的候选预览构建 ID（关联 application_builds.id 主键）"
    )
    error_code: Mapped[str | None] = mapped_column(String(64), comment="最近构建失败错误码")
    error_message: Mapped[str | None] = mapped_column(Text, comment="最近构建失败的用户可读说明")


class ApplicationReleaseEventRecord(Base):
    __tablename__ = "application_release_events"
    __table_args__ = (
        UniqueConstraint(
            "application_id", "client_request_id", name="uq_application_release_request"
        ),
        *(
            ForeignKeyConstraint(
                ["application_id", field],
                [
                    "application.application_versions.application_id",
                    "application.application_versions.id",
                ],
                ondelete="RESTRICT",
                name=f"fk_application_release_{field}",
            )
            for field in ("from_version_id", "to_version_id")
        ),
        CheckConstraint("event_type IN ('publish','rollback')", name="ck_application_release_type"),
        CheckConstraint(
            "from_visibility IN ('private','workspace') AND to_visibility IN ('private','workspace')",
            name="ck_application_release_visibility",
        ),
        Index("ix_application_release_history", "application_id", "created_at"),
        {"schema": "application", "comment": "应用发布和回滚操作记录"},
    )
    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="发布操作 ID")
    application_id: Mapped[UUID] = mapped_column(
        ForeignKey("application.applications.id", ondelete="RESTRICT"),
        comment="应用 ID（关联 applications.id 主键）",
    )
    event_type: Mapped[str] = mapped_column(String(16), comment="发布或回滚")
    from_version_id: Mapped[UUID | None] = mapped_column(
        comment="原正式版 ID（关联 application_versions.id 主键）"
    )
    to_version_id: Mapped[UUID] = mapped_column(
        comment="目标正式版 ID（关联 application_versions.id 主键）"
    )
    from_visibility: Mapped[str] = mapped_column(String(16), comment="操作前可见范围")
    to_visibility: Mapped[str] = mapped_column(String(16), comment="操作后可见范围")
    operator_user_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"),
        comment="操作人 ID（关联 users.id 主键）",
    )
    reason: Mapped[str] = mapped_column(Text, comment="发布说明或回滚原因")
    client_request_id: Mapped[UUID] = mapped_column(comment="客户端操作幂等 ID")
