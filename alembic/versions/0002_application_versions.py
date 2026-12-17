"""将空的应用域切换到多本体、多草稿版本模型，保留已有业务库和会话。"""

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB

from alembic import op

revision = "0002_application_versions"
down_revision = "0001_initial_admin_hash_comments"
branch_labels = None
depends_on = None


def _require_empty(tables: tuple[str, ...]) -> None:
    """旧修订没有可推断的固定模板。拒绝在已有应用数据的库中自动重建。"""
    for table in tables:
        op.execute(f"LOCK TABLE application.{table} IN ACCESS EXCLUSIVE MODE")
        op.execute(f"""
            DO $guard$
            BEGIN
                IF EXISTS (SELECT 1 FROM application.{table}) THEN
                    RAISE EXCEPTION '应用域存在数据，迁移已停止，需先归档并转换 {table}';
                END IF;
            END $guard$
        """)


def upgrade() -> None:
    _require_empty(
        (
            "applications",
            "application_draft_revisions",
            "application_versions",
            "application_artifacts",
            "application_builds",
            "application_runtimes",
        )
    )
    op.add_column(
        "session_inputs",
        sa.Column(
            "application_context",
            JSONB(),
            nullable=True,
            comment="发言时的应用页面快照，application_version_id 关联 application_versions.id 主键，build_id 关联 application_builds.id 主键，selected 中 ontology_id 关联 ontologies.id 主键",
        ),
        schema="runtime",
    )
    op.alter_column(
        "session_contexts",
        "target_id",
        schema="runtime",
        comment="目标ID，ontology_draft_version 关联 ontology_versions.id 主键，application_version 关联 application_versions.id 主键",
    )
    op.alter_column(
        "ontology_action_logs",
        "trigger_source",
        schema="ontology",
        comment="触发来源，application: 后的版本ID关联 application_versions.id 主键",
    )
    op.alter_column(
        "ontology_action_logs",
        "idempotency_key",
        schema="ontology",
        comment="幂等键，应用请求保留失败和拒绝记录，其他来源允许重试",
    )
    op.execute(
        """ALTER TABLE application.applications DROP CONSTRAINT fk_applications_current_version"""
    )
    op.execute(
        """ALTER TABLE application.applications DROP CONSTRAINT fk_applications_draft_revision"""
    )
    op.execute("""DROP TABLE application.application_versions""")
    op.execute("""DROP TABLE application.application_runtimes""")
    op.execute("""DROP TABLE application.application_builds""")
    op.execute("""DROP TABLE application.application_draft_revisions""")
    op.execute("""DROP TABLE application.application_artifacts""")
    op.execute("""DROP TABLE application.applications""")
    op.execute(r"""CREATE TABLE application.applications (
    id UUID NOT NULL,
    workspace_id UUID NOT NULL,
    developer_user_id UUID NOT NULL,
    name VARCHAR(80) NOT NULL,
    description TEXT DEFAULT '' NOT NULL,
    visibility VARCHAR(16) DEFAULT 'private' NOT NULL,
    current_version_id UUID,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT ck_applications_name CHECK (btrim(name) <> ''),
    CONSTRAINT ck_applications_visibility CHECK (visibility IN ('private', 'workspace')),
    FOREIGN KEY(workspace_id) REFERENCES organization.workspaces (id) ON DELETE RESTRICT,
    FOREIGN KEY(developer_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_applications_is_deleted ON application.applications (is_deleted)"""
    )
    op.execute(
        """CREATE INDEX ix_applications_workspace_updated ON application.applications (workspace_id, updated_at DESC, id DESC) WHERE is_deleted = false"""
    )
    op.execute("""COMMENT ON TABLE application.applications IS '本体驱动应用及线上版本指针'""")
    op.execute("""COMMENT ON COLUMN application.applications.id IS '应用 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.workspace_id IS '所属工作区 ID（关联 workspaces.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.developer_user_id IS '应用开发者用户 ID（关联 users.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.applications.name IS '应用显示名称'""")
    op.execute("""COMMENT ON COLUMN application.applications.description IS '应用简介'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.visibility IS '应用可见范围，私有或发布后对工作区可见'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.current_version_id IS '当前发布版本 ID（关联 application_versions.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.applications.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.applications.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_artifacts (
    id UUID NOT NULL,
    kind VARCHAR(16) NOT NULL,
    content_hash VARCHAR(64) NOT NULL,
    storage_key TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    entrypoint TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_artifacts_content UNIQUE (kind, content_hash),
    CONSTRAINT ck_application_artifacts_kind CHECK (kind IN ('source', 'frontend')),
    CONSTRAINT ck_application_artifacts_content_hash CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_application_artifacts_size CHECK (size_bytes > 0),
    CONSTRAINT ck_application_artifacts_entrypoint CHECK ((kind = 'frontend') = (entrypoint IS NOT NULL))
)""")
    op.execute(
        """CREATE INDEX ix_application_artifacts_is_deleted ON application.application_artifacts (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_artifacts IS '应用全量源码 ZIP 和静态前端制品'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_artifacts.id IS '制品 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.kind IS '制品类型，源码或静态前端产物'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.content_hash IS '制品 SHA-256 哈希'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.storage_key IS '制品在 MinIO 中的对象键'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.size_bytes IS '制品大小，单位字节'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.entrypoint IS '静态前端入口文件的相对路径'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_artifacts.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_artifacts.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_template_releases (
    id UUID NOT NULL,
    template_name VARCHAR(80) NOT NULL,
    version_number VARCHAR(32) NOT NULL,
    sandbox_template_id VARCHAR(128) NOT NULL,
    image_digest VARCHAR(128) NOT NULL,
    source_artifact_id UUID NOT NULL,
    runtime_sdk_version VARCHAR(32) NOT NULL,
    toolchain JSONB NOT NULL,
    protected_files JSONB NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_template_release UNIQUE (template_name, version_number),
    CONSTRAINT ck_application_template_files CHECK (jsonb_typeof(protected_files) = 'array' AND jsonb_array_length(protected_files) > 0),
    CONSTRAINT ck_application_template_toolchain CHECK (jsonb_typeof(toolchain) = 'object'),
    FOREIGN KEY(source_artifact_id) REFERENCES application.application_artifacts (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_template_releases_is_deleted ON application.application_template_releases (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_template_releases IS '固定镜像、模板源码和运行 SDK 的模板发布版'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.id IS '模板发布版 ID'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.template_name IS '模板名称'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.version_number IS '模板版本号'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.sandbox_template_id IS '沙箱平台模板标识'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.image_digest IS '沙箱镜像内容摘要'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.source_artifact_id IS '模板完整源码 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.runtime_sdk_version IS '运行 SDK 版本'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.toolchain IS '构建工具及版本'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.protected_files IS '受保护的文件相对路径'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.published_at IS '模板发布时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.created_at IS '创建时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.updated_at IS '更新时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_template_releases.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_versions (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    version_type VARCHAR(16) DEFAULT 'draft' NOT NULL,
    version_number VARCHAR(32),
    base_version_id UUID,
    edit_sequence BIGINT DEFAULT '0' NOT NULL,
    template_release_id UUID NOT NULL,
    source_artifact_id UUID NOT NULL,
    definition JSONB NOT NULL,
    build_id UUID,
    release_notes TEXT,
    published_by_user_id UUID,
    published_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_versions_application_id UNIQUE (application_id, id),
    CONSTRAINT fk_application_versions_base FOREIGN KEY(application_id, base_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_versions_base CHECK (base_version_id IS DISTINCT FROM id AND edit_sequence >= 0),
    CONSTRAINT ck_application_versions_definition CHECK (jsonb_typeof(definition) = 'object'),
    CONSTRAINT ck_application_versions_state CHECK ((version_type = 'draft' AND build_id IS NULL AND published_at IS NULL AND published_by_user_id IS NULL AND release_notes IS NULL) OR (version_type = 'release' AND version_number IS NOT NULL AND build_id IS NOT NULL AND published_at IS NOT NULL AND published_by_user_id IS NOT NULL)),
    CONSTRAINT ck_application_versions_number CHECK (version_number ~ '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'),
    FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT,
    FOREIGN KEY(template_release_id) REFERENCES application.application_template_releases (id) ON DELETE RESTRICT,
    FOREIGN KEY(source_artifact_id) REFERENCES application.application_artifacts (id) ON DELETE RESTRICT,
    FOREIGN KEY(published_by_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_versions_is_deleted ON application.application_versions (is_deleted)"""
    )
    op.execute(
        """CREATE UNIQUE INDEX uq_application_versions_number ON application.application_versions (application_id, version_number) WHERE version_type = 'release'"""
    )
    op.execute(
        """CREATE INDEX ix_application_versions_source_artifact_id ON application.application_versions (source_artifact_id)"""
    )
    op.execute(
        """CREATE INDEX ix_application_versions_drafts ON application.application_versions (application_id, updated_at DESC) WHERE version_type = 'draft' AND is_deleted = false"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_versions IS '独立开发草稿与原位冻结的正式版本'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.id IS '应用版本 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.version_type IS '草稿或正式发布版'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.version_number IS '目标版本号，发布时确定'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.base_version_id IS '派生来源正式版 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.edit_sequence IS '版本内编辑序号，用于并发控制'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.template_release_id IS '模板发布版 ID（关联 application_template_releases.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.source_artifact_id IS '完整源码 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.definition IS '运行定义，本体 ID 关联 ontologies.id 主键，存放对象、关系、动作和页面命令'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.build_id IS '正式发布构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.release_notes IS '发布说明'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.published_by_user_id IS '发布人 ID（关联 users.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.published_at IS '正式发布时间'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_versions.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_version_ontology_bindings (
    application_version_id UUID NOT NULL,
    ontology_release_id UUID NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (application_version_id, ontology_release_id),
    FOREIGN KEY(application_version_id) REFERENCES application.application_versions (id) ON DELETE RESTRICT,
    FOREIGN KEY(ontology_release_id) REFERENCES ontology.ontology_versions (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_version_ontology_bindings_ontology_release_id ON application.application_version_ontology_bindings (ontology_release_id)"""
    )
    op.execute(
        """CREATE INDEX ix_application_version_ontology_bindings_is_deleted ON application.application_version_ontology_bindings (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_version_ontology_bindings IS '按版本固定的本体发布版集合'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.application_version_id IS '应用版本 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.ontology_release_id IS '本体发布版 ID（关联 ontology_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.created_at IS '创建时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.updated_at IS '更新时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_version_ontology_bindings.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_builds (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    application_version_id UUID NOT NULL,
    edit_sequence BIGINT NOT NULL,
    template_release_id UUID NOT NULL,
    definition_snapshot JSONB NOT NULL,
    ontology_release_ids JSONB NOT NULL,
    input_hash VARCHAR(64) NOT NULL,
    toolchain JSONB NOT NULL,
    status VARCHAR(16) DEFAULT 'queued' NOT NULL,
    phase VARCHAR(32),
    output_artifact_id UUID,
    source_artifact_id UUID NOT NULL,
    error_code VARCHAR(64),
    error_message TEXT,
    lease_owner VARCHAR(128),
    lease_token UUID,
    lease_expires_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_builds_version_id UNIQUE (application_version_id, id),
    CONSTRAINT fk_application_builds_version FOREIGN KEY(application_id, application_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_builds_snapshot CHECK (jsonb_typeof(definition_snapshot) = 'object' AND jsonb_typeof(ontology_release_ids) = 'array'),
    CONSTRAINT ck_application_builds_input_hash CHECK (input_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_application_builds_toolchain CHECK (jsonb_typeof(toolchain) = 'object'),
    CONSTRAINT ck_application_builds_status CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    CONSTRAINT ck_application_builds_phase CHECK (phase IN ('creating_sandbox', 'initializing', 'snapshotting_source', 'installing_dependencies', 'starting_dev_server', 'checking', 'building_frontend', 'packaging', 'uploading_preview')),
    CONSTRAINT ck_application_builds_output CHECK ((status = 'succeeded') = (output_artifact_id IS NOT NULL)),
    CONSTRAINT ck_application_builds_error CHECK ((status = 'failed') = (error_code IS NOT NULL)),
    CONSTRAINT ck_application_builds_finished CHECK ((status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)),
    CONSTRAINT ck_application_builds_lease_pair CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CONSTRAINT ck_application_builds_lease CHECK ((status = 'running') = (lease_token IS NOT NULL)),
    CONSTRAINT ck_application_builds_running_phase CHECK ((status = 'running') = (phase IS NOT NULL)),
    CONSTRAINT ck_application_builds_started CHECK ((status <> 'queued') = (started_at IS NOT NULL)),
    CONSTRAINT ck_application_builds_times CHECK (finished_at IS NULL OR finished_at >= started_at),
    CONSTRAINT fk_application_builds_application_id FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT,
    FOREIGN KEY(template_release_id) REFERENCES application.application_template_releases (id) ON DELETE RESTRICT,
    FOREIGN KEY(output_artifact_id) REFERENCES application.application_artifacts (id) ON DELETE RESTRICT,
    FOREIGN KEY(source_artifact_id) REFERENCES application.application_artifacts (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_builds_source_artifact_id ON application.application_builds (source_artifact_id)"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_is_deleted ON application.application_builds (is_deleted)"""
    )
    op.execute(
        """CREATE UNIQUE INDEX uq_application_builds_reusable ON application.application_builds (application_version_id, edit_sequence, input_hash) WHERE status IN ('queued', 'running', 'succeeded') AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_lease ON application.application_builds (lease_expires_at) WHERE status = 'running' AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_output_artifact_id ON application.application_builds (output_artifact_id)"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_queue ON application.application_builds (created_at, id) WHERE status = 'queued' AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_last_success ON application.application_builds (application_id, finished_at DESC, id DESC) WHERE status = 'succeeded' AND is_deleted = false"""
    )
    op.execute("""COMMENT ON TABLE application.application_builds IS '应用构建任务及执行结果'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.id IS '构建 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.application_version_id IS '应用版本 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.edit_sequence IS '构建排队时的草稿编辑序号'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.template_release_id IS '模板发布版 ID（关联 application_template_releases.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.definition_snapshot IS '构建运行定义快照，本体 ID 关联 ontologies.id 主键'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.ontology_release_ids IS '本体发布版 ID 列表（关联 ontology_versions.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.input_hash IS '构建输入指纹'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.toolchain IS '构建工具链及版本信息'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.status IS '构建状态'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.phase IS '运行中的构建阶段'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.output_artifact_id IS '静态前端制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.source_artifact_id IS '本次构建固定的全量源码制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.error_code IS '构建失败错误码'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.error_message IS '构建失败的用户可读说明'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_owner IS '当前构建租约持有者'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_token IS '当前构建租约令牌'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_expires_at IS '构建租约到期时间'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.started_at IS '构建开始时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.finished_at IS '构建结束时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_release_events (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    event_type VARCHAR(16) NOT NULL,
    from_version_id UUID,
    to_version_id UUID NOT NULL,
    from_visibility VARCHAR(16) NOT NULL,
    to_visibility VARCHAR(16) NOT NULL,
    operator_user_id UUID NOT NULL,
    reason TEXT NOT NULL,
    client_request_id UUID NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_release_request UNIQUE (application_id, client_request_id),
    CONSTRAINT fk_application_release_from_version_id FOREIGN KEY(application_id, from_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_release_to_version_id FOREIGN KEY(application_id, to_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_release_type CHECK (event_type IN ('publish','rollback')),
    CONSTRAINT ck_application_release_visibility CHECK (from_visibility IN ('private','workspace') AND to_visibility IN ('private','workspace')),
    FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT,
    FOREIGN KEY(operator_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_release_history ON application.application_release_events (application_id, created_at)"""
    )
    op.execute(
        """CREATE INDEX ix_application_release_events_is_deleted ON application.application_release_events (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_release_events IS '应用发布和回滚操作记录'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_release_events.id IS '发布操作 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.application_id IS '应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.event_type IS '发布或回滚'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.from_version_id IS '原正式版 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.to_version_id IS '目标正式版 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.from_visibility IS '操作前可见范围'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.to_visibility IS '操作后可见范围'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.operator_user_id IS '操作人 ID（关联 users.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.reason IS '发布说明或回滚原因'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.client_request_id IS '客户端操作幂等 ID'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.created_at IS '创建时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.updated_at IS '更新时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_release_events.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_runtimes (
    application_version_id UUID NOT NULL,
    latest_build_id UUID NOT NULL,
    status VARCHAR(24) DEFAULT 'queued' NOT NULL,
    phase VARCHAR(32),
    active_build_id UUID,
    candidate_build_id UUID,
    error_code VARCHAR(64),
    error_message TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (application_version_id),
    CONSTRAINT fk_application_runtimes_latest_build_id FOREIGN KEY(application_version_id, latest_build_id) REFERENCES application.application_builds (application_version_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_active_build_id FOREIGN KEY(application_version_id, active_build_id) REFERENCES application.application_builds (application_version_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_candidate_build_id FOREIGN KEY(application_version_id, candidate_build_id) REFERENCES application.application_builds (application_version_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_runtime_candidate CHECK ((status = 'candidate_ready') = (candidate_build_id IS NOT NULL)),
    CONSTRAINT ck_application_runtimes_status CHECK (status IN ('queued', 'building', 'candidate_ready', 'ready', 'failed')),
    CONSTRAINT ck_application_runtimes_error CHECK ((status = 'failed') = (error_code IS NOT NULL)),
    CONSTRAINT ck_application_runtimes_phase CHECK (phase IS NULL OR phase IN ('creating_sandbox', 'initializing', 'snapshotting_source', 'installing_dependencies', 'starting_dev_server', 'checking', 'building_frontend', 'packaging', 'uploading_preview')),
    FOREIGN KEY(application_version_id) REFERENCES application.application_versions (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_runtimes_latest_build_id ON application.application_runtimes (latest_build_id)"""
    )
    op.execute(
        """CREATE INDEX ix_application_runtimes_updated ON application.application_runtimes (updated_at)"""
    )
    op.execute(
        """CREATE INDEX ix_application_runtimes_is_deleted ON application.application_runtimes (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_runtimes IS '应用开发运行状态及可预览制品指针'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.application_version_id IS '草稿版本 ID（关联 application_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.latest_build_id IS '最近排队构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_runtimes.status IS '最近构建状态'""")
    op.execute("""COMMENT ON COLUMN application.application_runtimes.phase IS '最近构建阶段'""")
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.active_build_id IS '当前活跃预览构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.candidate_build_id IS '待确认的候选预览构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.error_code IS '最近构建失败错误码'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.error_message IS '最近构建失败的用户可读说明'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_runtimes.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_runtimes.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(
        """ALTER TABLE application.applications ADD CONSTRAINT fk_applications_current_version FOREIGN KEY(id, current_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT"""
    )
    op.execute(
        """ALTER TABLE application.application_versions ADD CONSTRAINT fk_application_versions_build FOREIGN KEY(id, build_id) REFERENCES application.application_builds (application_version_id, id) ON DELETE RESTRICT"""
    )


def downgrade() -> None:
    _require_empty(
        (
            "applications",
            "application_versions",
            "application_artifacts",
            "application_template_releases",
            "application_version_ontology_bindings",
            "application_builds",
            "application_runtimes",
            "application_release_events",
        )
    )
    op.drop_column("session_inputs", "application_context", schema="runtime")
    op.alter_column(
        "session_contexts",
        "target_id",
        schema="runtime",
        comment="目标ID，ontology_draft_version 关联 ontology_versions.id 主键，application 关联 applications.id 主键",
    )
    op.alter_column(
        "ontology_action_logs",
        "trigger_source",
        schema="ontology",
        comment="触发来源：manual / assistant / sentinel:<id>",
    )
    op.alter_column(
        "ontology_action_logs",
        "idempotency_key",
        schema="ontology",
        comment="幂等键；失败或被拒时清空，允许重试",
    )
    op.execute(
        """ALTER TABLE application.applications DROP CONSTRAINT fk_applications_current_version"""
    )
    op.execute(
        """ALTER TABLE application.application_versions DROP CONSTRAINT fk_application_versions_build"""
    )
    op.execute("""DROP TABLE application.application_runtimes""")
    op.execute("""DROP TABLE application.application_release_events""")
    op.execute("""DROP TABLE application.application_builds""")
    op.execute("""DROP TABLE application.application_version_ontology_bindings""")
    op.execute("""DROP TABLE application.application_versions""")
    op.execute("""DROP TABLE application.application_template_releases""")
    op.execute("""DROP TABLE application.application_artifacts""")
    op.execute("""DROP TABLE application.applications""")
    op.execute(r"""CREATE TABLE application.applications (
    id UUID NOT NULL,
    workspace_id UUID NOT NULL,
    developer_user_id UUID NOT NULL,
    initial_ontology_release_id UUID NOT NULL,
    name VARCHAR(80) NOT NULL,
    description TEXT DEFAULT '' NOT NULL,
    visibility VARCHAR(16) DEFAULT 'private' NOT NULL,
    draft_revision_id UUID,
    current_version_id UUID,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT ck_applications_name CHECK (btrim(name) <> ''),
    CONSTRAINT ck_applications_visibility CHECK (visibility IN ('private', 'workspace')),
    FOREIGN KEY(workspace_id) REFERENCES organization.workspaces (id) ON DELETE RESTRICT,
    FOREIGN KEY(developer_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT,
    CONSTRAINT fk_applications_initial_ontology_release FOREIGN KEY(initial_ontology_release_id) REFERENCES ontology.ontology_versions (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_applications_initial_ontology_release_id ON application.applications (initial_ontology_release_id)"""
    )
    op.execute(
        """CREATE INDEX ix_applications_is_deleted ON application.applications (is_deleted)"""
    )
    op.execute(
        """CREATE INDEX ix_applications_workspace_updated ON application.applications (workspace_id, updated_at DESC, id DESC) WHERE is_deleted = false"""
    )
    op.execute(
        """COMMENT ON TABLE application.applications IS '本体驱动应用及当前草稿和发布指针'"""
    )
    op.execute("""COMMENT ON COLUMN application.applications.id IS '应用 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.workspace_id IS '所属工作区 ID（关联 workspaces.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.developer_user_id IS '应用开发者用户 ID（关联 users.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.initial_ontology_release_id IS '创建应用时绑定的本体发布版 ID（关联 ontology_versions.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.applications.name IS '应用显示名称'""")
    op.execute("""COMMENT ON COLUMN application.applications.description IS '应用简介'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.visibility IS '应用可见范围，私有或发布后对工作区可见'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.draft_revision_id IS '当前草稿修订 ID（关联 application_draft_revisions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.current_version_id IS '当前发布版本 ID（关联 application_versions.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.applications.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.applications.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.applications.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.applications.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_artifacts (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    kind VARCHAR(16) NOT NULL,
    content_hash VARCHAR(64) NOT NULL,
    storage_key TEXT NOT NULL,
    size_bytes BIGINT NOT NULL,
    entrypoint TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_artifacts_application_id UNIQUE (application_id, id),
    CONSTRAINT uq_application_artifacts_content UNIQUE (application_id, kind, content_hash),
    CONSTRAINT ck_application_artifacts_kind CHECK (kind IN ('source', 'frontend')),
    CONSTRAINT ck_application_artifacts_content_hash CHECK (content_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_application_artifacts_size CHECK (size_bytes > 0),
    CONSTRAINT ck_application_artifacts_entrypoint CHECK ((kind = 'frontend') = (entrypoint IS NOT NULL)),
    FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_artifacts_is_deleted ON application.application_artifacts (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_artifacts IS '应用全量源码 ZIP 和静态前端制品'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_artifacts.id IS '制品 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.kind IS '制品类型，源码或静态前端产物'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.content_hash IS '制品 SHA-256 哈希'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.storage_key IS '制品在 MinIO 中的对象键'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.size_bytes IS '制品大小，单位字节'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.entrypoint IS '静态前端入口文件的相对路径'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_artifacts.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_artifacts.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_artifacts.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_draft_revisions (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    ontology_release_id UUID NOT NULL,
    revision_number INTEGER NOT NULL,
    parent_revision_id UUID,
    source_artifact_id UUID NOT NULL,
    definition JSONB NOT NULL,
    summary TEXT DEFAULT '' NOT NULL,
    created_by_user_id UUID NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_revisions_application_id UNIQUE (application_id, id),
    CONSTRAINT uq_application_revisions_number UNIQUE (application_id, revision_number),
    CONSTRAINT fk_application_revisions_parent FOREIGN KEY(application_id, parent_revision_id) REFERENCES application.application_draft_revisions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_revisions_source FOREIGN KEY(application_id, source_artifact_id) REFERENCES application.application_artifacts (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_revisions_number CHECK (revision_number > 0),
    CONSTRAINT ck_application_revisions_parent CHECK (parent_revision_id IS DISTINCT FROM id),
    CONSTRAINT ck_application_revisions_definition CHECK (jsonb_typeof(definition) = 'object'),
    FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT,
    FOREIGN KEY(ontology_release_id) REFERENCES ontology.ontology_versions (id) ON DELETE RESTRICT,
    FOREIGN KEY(created_by_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_draft_revisions_is_deleted ON application.application_draft_revisions (is_deleted)"""
    )
    op.execute(
        """CREATE INDEX ix_application_revisions_ontology_release ON application.application_draft_revisions (ontology_release_id)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_draft_revisions IS '应用的不可变草稿修订'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_draft_revisions.id IS '修订 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.ontology_release_id IS '绑定的本体发布版 ID（关联 ontology_versions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.revision_number IS '应用内递增的修订编号'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.parent_revision_id IS '父修订 ID（关联 application_draft_revisions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.source_artifact_id IS '全量源码 ZIP 制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.definition IS '本次修订的运行定义'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.summary IS '修订变更摘要'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.created_by_user_id IS '创建修订的用户 ID（关联 users.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.created_at IS '创建时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.updated_at IS '更新时间'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_draft_revisions.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_builds (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    revision_id UUID,
    input_hash VARCHAR(64) NOT NULL,
    toolchain JSONB NOT NULL,
    status VARCHAR(16) DEFAULT 'queued' NOT NULL,
    phase VARCHAR(32),
    output_artifact_id UUID,
    source_artifact_id UUID,
    error_code VARCHAR(64),
    error_message TEXT,
    lease_owner VARCHAR(128),
    lease_token UUID,
    lease_expires_at TIMESTAMP WITH TIME ZONE,
    started_at TIMESTAMP WITH TIME ZONE,
    finished_at TIMESTAMP WITH TIME ZONE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_builds_application_id UNIQUE (application_id, id),
    CONSTRAINT uq_application_builds_revision_id UNIQUE (application_id, revision_id, id),
    CONSTRAINT fk_application_builds_revision FOREIGN KEY(application_id, revision_id) REFERENCES application.application_draft_revisions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_builds_source FOREIGN KEY(application_id, source_artifact_id) REFERENCES application.application_artifacts (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_builds_output FOREIGN KEY(application_id, output_artifact_id) REFERENCES application.application_artifacts (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_builds_input_hash CHECK (input_hash ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_application_builds_toolchain CHECK (jsonb_typeof(toolchain) = 'object'),
    CONSTRAINT ck_application_builds_status CHECK (status IN ('queued', 'running', 'succeeded', 'failed')),
    CONSTRAINT ck_application_builds_phase CHECK (phase IN ('creating_sandbox', 'initializing', 'snapshotting_source', 'installing_dependencies', 'starting_dev_server', 'checking', 'building_frontend', 'packaging', 'uploading_preview')),
    CONSTRAINT ck_application_builds_output CHECK ((status = 'succeeded') = (output_artifact_id IS NOT NULL)),
    CONSTRAINT ck_application_builds_error CHECK ((status = 'failed') = (error_code IS NOT NULL)),
    CONSTRAINT ck_application_builds_finished CHECK ((status IN ('succeeded', 'failed')) = (finished_at IS NOT NULL)),
    CONSTRAINT ck_application_builds_lease_pair CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CONSTRAINT ck_application_builds_lease CHECK ((status = 'running') = (lease_token IS NOT NULL)),
    CONSTRAINT ck_application_builds_running_phase CHECK ((status = 'running') = (phase IS NOT NULL)),
    CONSTRAINT ck_application_builds_started CHECK ((status <> 'queued') = (started_at IS NOT NULL)),
    CONSTRAINT ck_application_builds_times CHECK (finished_at IS NULL OR finished_at >= started_at),
    CONSTRAINT fk_application_builds_application_id FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_builds_queue ON application.application_builds (created_at, id) WHERE status = 'queued' AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_lease ON application.application_builds (lease_expires_at) WHERE status = 'running' AND is_deleted = false"""
    )
    op.execute(
        """CREATE UNIQUE INDEX uq_application_builds_reusable ON application.application_builds (application_id, revision_id, input_hash) NULLS NOT DISTINCT WHERE status IN ('queued', 'running', 'succeeded') AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_last_success ON application.application_builds (application_id, finished_at DESC, id DESC) WHERE status = 'succeeded' AND is_deleted = false"""
    )
    op.execute(
        """CREATE INDEX ix_application_builds_is_deleted ON application.application_builds (is_deleted)"""
    )
    op.execute("""COMMENT ON TABLE application.application_builds IS '应用构建任务及执行结果'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.id IS '构建 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.revision_id IS '构建使用的草稿修订 ID（关联 application_draft_revisions.id 主键），空表示镜像模板'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.input_hash IS '构建输入指纹'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.toolchain IS '构建工具链及版本信息'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.status IS '构建状态'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.phase IS '运行中的构建阶段'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.output_artifact_id IS '静态前端制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.source_artifact_id IS '本次构建固定的全量源码制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.error_code IS '构建失败错误码'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.error_message IS '构建失败的用户可读说明'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_owner IS '当前构建租约持有者'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_token IS '当前构建租约令牌'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.lease_expires_at IS '构建租约到期时间'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_builds.started_at IS '构建开始时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.finished_at IS '构建结束时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_builds.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_builds.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_builds.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_runtimes (
    application_id UUID NOT NULL,
    latest_build_id UUID,
    target_revision_id UUID,
    status VARCHAR(24) DEFAULT 'queued' NOT NULL,
    phase VARCHAR(32),
    active_artifact_id UUID,
    active_build_id UUID,
    candidate_artifact_id UUID,
    candidate_build_id UUID,
    error_code VARCHAR(64),
    error_message TEXT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (application_id),
    CONSTRAINT fk_application_runtimes_active_artifact FOREIGN KEY(application_id, active_artifact_id) REFERENCES application.application_artifacts (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_candidate_artifact FOREIGN KEY(application_id, candidate_artifact_id) REFERENCES application.application_artifacts (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_candidate_build FOREIGN KEY(application_id, candidate_build_id) REFERENCES application.application_builds (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_active_build FOREIGN KEY(application_id, active_build_id) REFERENCES application.application_builds (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_latest_build FOREIGN KEY(application_id, latest_build_id) REFERENCES application.application_builds (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT fk_application_runtimes_target_revision FOREIGN KEY(application_id, target_revision_id) REFERENCES application.application_draft_revisions (application_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_runtimes_status CHECK (status IN ('queued', 'building', 'candidate_ready', 'ready', 'failed')),
    CONSTRAINT ck_application_runtimes_error CHECK ((status = 'failed') = (error_code IS NOT NULL)),
    CONSTRAINT ck_application_runtimes_phase CHECK (phase IS NULL OR phase IN ('creating_sandbox', 'initializing', 'snapshotting_source', 'installing_dependencies', 'starting_dev_server', 'checking', 'building_frontend', 'packaging', 'uploading_preview')),
    FOREIGN KEY(application_id) REFERENCES application.applications (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_runtimes_updated ON application.application_runtimes (updated_at)"""
    )
    op.execute(
        """CREATE INDEX ix_application_runtimes_is_deleted ON application.application_runtimes (is_deleted)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_runtimes IS '应用开发运行状态及可预览制品指针'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.application_id IS '应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.latest_build_id IS '最近排队构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.target_revision_id IS '最近构建目标修订 ID（关联 application_draft_revisions.id 主键），空表示模板'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_runtimes.status IS '最近构建状态'""")
    op.execute("""COMMENT ON COLUMN application.application_runtimes.phase IS '最近构建阶段'""")
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.active_artifact_id IS '当前活跃预览制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.active_build_id IS '当前活跃预览构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.candidate_artifact_id IS '待确认的候选预览制品 ID（关联 application_artifacts.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.candidate_build_id IS '待确认的候选预览构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.error_code IS '最近构建失败错误码'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.error_message IS '最近构建失败的用户可读说明'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_runtimes.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_runtimes.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_runtimes.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(r"""CREATE TABLE application.application_versions (
    id UUID NOT NULL,
    application_id UUID NOT NULL,
    version_number VARCHAR(24) NOT NULL,
    revision_id UUID NOT NULL,
    build_id UUID NOT NULL,
    release_notes TEXT DEFAULT '' NOT NULL,
    published_by_user_id UUID NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
    is_deleted BOOLEAN DEFAULT false NOT NULL,
    deleted_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (id),
    CONSTRAINT uq_application_versions_application_id UNIQUE (application_id, id),
    CONSTRAINT uq_application_versions_number UNIQUE (application_id, version_number),
    CONSTRAINT fk_application_versions_build FOREIGN KEY(application_id, revision_id, build_id) REFERENCES application.application_builds (application_id, revision_id, id) ON DELETE RESTRICT,
    CONSTRAINT ck_application_versions_number CHECK (version_number ~ '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'),
    FOREIGN KEY(published_by_user_id) REFERENCES organization.users (id) ON DELETE RESTRICT
)""")
    op.execute(
        """CREATE INDEX ix_application_versions_is_deleted ON application.application_versions (is_deleted)"""
    )
    op.execute(
        """CREATE INDEX ix_application_versions_revision_id ON application.application_versions (revision_id)"""
    )
    op.execute(
        """COMMENT ON TABLE application.application_versions IS '应用发布版本及其固定的构建和修订'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.id IS '发布版本 ID'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.application_id IS '所属应用 ID（关联 applications.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.version_number IS '应用内唯一的发布版本号'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.revision_id IS '发布绑定的草稿修订 ID（关联 application_draft_revisions.id 主键）'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.build_id IS '发布使用的成功构建 ID（关联 application_builds.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.release_notes IS '发布说明'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.published_by_user_id IS '确认发布的用户 ID（关联 users.id 主键）'"""
    )
    op.execute("""COMMENT ON COLUMN application.application_versions.published_at IS '发布时间'""")
    op.execute("""COMMENT ON COLUMN application.application_versions.created_at IS '创建时间'""")
    op.execute("""COMMENT ON COLUMN application.application_versions.updated_at IS '更新时间'""")
    op.execute(
        """COMMENT ON COLUMN application.application_versions.is_deleted IS '软删除标记: false 有效 / true 已删除'"""
    )
    op.execute(
        """COMMENT ON COLUMN application.application_versions.deleted_at IS '软删除时间, 空表示未删除'"""
    )
    op.execute(
        """ALTER TABLE application.applications ADD CONSTRAINT fk_applications_current_version FOREIGN KEY(id, current_version_id) REFERENCES application.application_versions (application_id, id) ON DELETE RESTRICT"""
    )
    op.execute(
        """ALTER TABLE application.applications ADD CONSTRAINT fk_applications_draft_revision FOREIGN KEY(id, draft_revision_id) REFERENCES application.application_draft_revisions (application_id, id) ON DELETE RESTRICT"""
    )
