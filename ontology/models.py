"""本体建模与版本的 ORM：领域、本体、版本节点、试跑及其投影（docs/ontology-design.html）。"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type, sql_in

ONTOLOGY_STATUSES = ("draft", "published", "archived")
BUILD_MODES = ("manual", "import", "assistant")
PROJECTION_STATUSES = ("ready", "projecting", "failed", "repair_required")
NODE_KINDS = ("release", "draft")
LIFECYCLE_STATUSES = ("editing", "trial_ready", "released", "superseded")
TRIAL_STATUSES = ("running", "passed", "failed", "stale")


class OntologyDomainRecord(Base):
    """业务领域：本体按领域分组；新建或导入本体时按名称自动创建。"""

    __tablename__ = "ontology_domains"
    __table_args__ = (
        Index(
            "uq_ontology_domains_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index(
            "uq_ontology_domains_active_workspace_code",
            "workspace_id",
            text("lower(code)"),
            unique=True,
            postgresql_where=text("is_deleted = false AND code IS NOT NULL"),
        ),
        {"schema": "ontology", "comment": "本体业务领域表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="领域ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"), index=True,
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    name: Mapped[str] = mapped_column(String(64), comment="领域名称")
    code: Mapped[str | None] = mapped_column(
        String(32), nullable=True, comment="领域编码，工作区内有效领域唯一；历史领域可为空"
    )
    description: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="领域说明"
    )
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class OntologyRecord(Base):
    """本体：基本信息、当前发布指针与 Neo4j 投影围栏。"""

    __tablename__ = "ontologies"
    __table_args__ = (
        Index(
            "uq_ontologies_active_workspace_name",
            "workspace_id",
            "name",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        Index("ix_ontologies_workspace_updated", "workspace_id", "updated_at"),
        CheckConstraint(sql_in("status", ONTOLOGY_STATUSES), name="ck_ontologies_status"),
        CheckConstraint(
            sql_in("projection_status", PROJECTION_STATUSES),
            name="ck_ontologies_projection_status",
        ),
        {"schema": "ontology", "comment": "本体表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="本体ID")
    workspace_id: Mapped[UUID] = mapped_column(
        ForeignKey("organization.workspaces.id", ondelete="CASCADE"),
        comment="所属工作区ID（关联 workspaces.id 主键）",
    )
    domain_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontology_domains.id", ondelete="RESTRICT"),
        index=True,
        comment="所属领域ID（关联 ontology_domains.id 主键），接口输出领域名称",
    )
    name: Mapped[str] = mapped_column(String(128), comment="本体名称")
    description: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="本体描述"
    )
    icon: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="图标名，如 i-lucide-wrench"
    )
    status: Mapped[str] = mapped_column(
        String(16),
        default="draft",
        comment="状态：draft / published / archived，首次发布后为 published",
    )
    build_mode: Mapped[str] = mapped_column(
        String(16),
        default="manual",
        server_default="manual",
        comment="构建方式：manual / import / assistant",
    )
    current_release_id: Mapped[UUID | None] = mapped_column(
        ForeignKey(
            "ontology.ontology_versions.id",
            ondelete="SET NULL",
            use_alter=True,
            name="fk_ontologies_current_release_id",
        ),
        nullable=True,
        comment="当前发布指针（关联 ontology_versions.id 主键），供运行态读写使用",
    )
    projection_status: Mapped[str] = mapped_column(
        String(16),
        default="ready",
        server_default="ready",
        comment="Neo4j 投影围栏：ready / projecting / failed / repair_required",
    )
    projection_error: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="最近一次投影失败的原因"
    )
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class OntologyVersionRecord(Base):
    """版本节点：草稿和发布共用一张表，一行就是一份完整快照（D1）。"""

    __tablename__ = "ontology_versions"
    __table_args__ = (
        # 唯一约束包含软删除行：删除草稿后编号不复用。
        Index(
            "uq_ontology_versions_ontology_number",
            "ontology_id",
            "version_number",
            unique=True,
        ),
        Index("ix_ontology_versions_ontology_created", "ontology_id", "created_at"),
        CheckConstraint(sql_in("node_kind", NODE_KINDS), name="ck_ontology_versions_node_kind"),
        CheckConstraint(
            sql_in("lifecycle_status", LIFECYCLE_STATUSES),
            name="ck_ontology_versions_lifecycle_status",
        ),
        {"schema": "ontology", "comment": "本体版本节点表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="版本ID")
    ontology_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontologies.id", ondelete="CASCADE"),
        comment="所属本体ID（关联 ontologies.id 主键）",
    )
    version_number: Mapped[str] = mapped_column(
        String(32), comment="版本编号：发布为 v0、v1…；草稿为 v1.1、v1.1.1…"
    )
    version_label: Mapped[str] = mapped_column(
        String(100), default="", server_default="", comment="版本标签"
    )
    description: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="本次变化的目标"
    )
    node_kind: Mapped[str] = mapped_column(String(16), comment="节点类型：release / draft")
    lifecycle_status: Mapped[str] = mapped_column(
        String(16), comment="生命周期：editing / trial_ready / released / superseded"
    )
    parent_version_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="关联 ontology_versions.id 主键，草稿指向源节点，发布指向上一个当前发布",
    )
    base_release_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="关联 ontology_versions.id 主键，草稿指向基线发布，发布指向自身",
    )
    promoted_from_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="发布由哪个草稿晋级而来（关联 ontology_versions.id 主键）",
    )
    revision: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="草稿每次保存加 1；发布恒为 0"
    )
    snapshot: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="七类元素的整版结构"
    )
    snapshot_hash: Mapped[str] = mapped_column(String(64), comment="规范化快照的 SHA-256")
    stats: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="各集合计数，列表页直接读"
    )
    canvas_layout: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="画布坐标，不进哈希，不推进 revision",
    )
    semantic: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="业务语义层，不进哈希",
    )
    change_summary: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="草稿：分支时相对基线的差异；发布：影响报告",
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="发布时间，只有发布节点有值"
    )
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class OntologyTrialRunRecord(Base):
    """草稿的隔离试跑：门禁结果写在 result，投影写在两张试跑表。"""

    __tablename__ = "ontology_trial_runs"
    __table_args__ = (
        Index(
            "uq_ontology_trial_runs_running_version",
            "version_id",
            unique=True,
            postgresql_where=text("status = 'running'"),
        ),
        Index("ix_ontology_trial_runs_version_created", "version_id", "created_at"),
        CheckConstraint(sql_in("status", TRIAL_STATUSES), name="ck_ontology_trial_runs_status"),
        {"schema": "ontology", "comment": "本体试跑记录表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="试跑ID")
    ontology_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontologies.id", ondelete="CASCADE"), index=True,
        comment="所属本体ID（关联 ontologies.id 主键）",
    )
    version_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="被试跑的草稿ID（关联 ontology_versions.id 主键）",
    )
    revision: Mapped[int] = mapped_column(Integer, comment="发起时草稿的 revision")
    snapshot_hash: Mapped[str] = mapped_column(String(64), comment="发起时草稿的快照哈希")
    base_release_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="发起时的当前发布ID（关联 ontology_versions.id 主键）",
    )
    status: Mapped[str] = mapped_column(
        String(16), comment="状态：running / passed / failed / stale"
    )
    dataset_versions: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment=(
            "钉住的数据版本 [{dataset_id, version_id, version_no, checksum, row_count}]，dataset_id 和 "
            "version_id 分别关联 datasets.id 和 dataset_versions.id 主键"
        ),
    )
    result: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="试跑结果：计数、门禁问题、哨兵预览",
    )
    impact_hash: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="通过时的影响分析哈希，发布时必须一致"
    )
    claim_token: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="执行权令牌，写终态时校验"
    )
    lease_until: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="执行租约到期时间"
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="完成时间"
    )
    created_by_user_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="RESTRICT"), nullable=True,
        comment="发起人用户ID（关联 users.id 主键）",
    )


class OntologyTrialObjectRecord(Base):
    """试跑对象投影：通过门禁的试跑算出的候选实例，发布时写入正式实例表。"""

    __tablename__ = "ontology_trial_objects"
    __table_args__ = (
        Index("uq_ontology_trial_objects_run_key", "trial_run_id", "instance_key", unique=True),
        Index("ix_ontology_trial_objects_run_type", "trial_run_id", "object_type_id"),
        {"schema": "ontology", "comment": "本体试跑对象投影表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="ID")
    trial_run_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontology_trial_runs.id", ondelete="CASCADE"),
        comment="所属试跑ID（关联 ontology_trial_runs.id 主键）",
    )
    object_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="对象类型ID")
    instance_key: Mapped[str] = mapped_column(
        String(64), comment="实例 key，和发布后的正式实例相同"
    )
    primary_key_value: Mapped[str] = mapped_column(Text, comment="主键原值；复合主键为 JSON 文本")
    properties: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="存储属性",
    )
    computed: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="试跑时冻结的派生属性",
    )
    external_id: Mapped[str | None] = mapped_column(
        String(255), nullable=True, comment="外部系统ID"
    )
    source_dataset_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="SET NULL"), nullable=True,
        comment="来源数据集ID（关联 datasets.id 主键）",
    )
    source_dataset_version_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="来源数据版本ID（关联 dataset_versions.id 主键）",
    )


class OntologyTrialLinkRecord(Base):
    """试跑关系投影：两端用 instance_key 指向同一次试跑的对象。"""

    __tablename__ = "ontology_trial_links"
    __table_args__ = (
        Index("uq_ontology_trial_links_run_key", "trial_run_id", "link_key", unique=True),
        Index("ix_ontology_trial_links_run_type", "trial_run_id", "link_type_id"),
        {"schema": "ontology", "comment": "本体试跑关系投影表"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="ID")
    trial_run_id: Mapped[UUID] = mapped_column(
        ForeignKey("ontology.ontology_trial_runs.id", ondelete="CASCADE"),
        comment="所属试跑ID（关联 ontology_trial_runs.id 主键）",
    )
    link_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="关系类型ID")
    link_key: Mapped[str] = mapped_column(String(64), comment="关系 key，和发布后的正式关系相同")
    source_instance_key: Mapped[str] = mapped_column(String(64), comment="源端实例 key")
    target_instance_key: Mapped[str] = mapped_column(String(64), comment="目标端实例 key")
    properties: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment="关系属性",
    )
    source_dataset_version_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="来源数据版本ID（关联 dataset_versions.id 主键）",
    )
