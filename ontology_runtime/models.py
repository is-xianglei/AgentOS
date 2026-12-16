"""本体运行态的 ORM：正式实例与关系、事实流、映射数据源、运行开关、哨兵与动作、CDC outbox。

实例表和关系表只存当前状态，删除走物理删除并先写墓碑事实（D6）；增删改由 before_flush 监听
在同一事务里写 outbox 与变更事件（D8，见 ontology_runtime/capture.py）。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, json_type, sql_in

INSTANCE_SOURCES = ("pipeline", "manual", "import", "action", "collector")
LINK_SOURCES = ("pipeline", "manual", "import", "action")
FACT_SUBJECT_KINDS = ("object", "link", "action_log", "sentinel")
FACT_KINDS = ("property", "derived", "link", "object", "decision", "absence")
MAPPING_KINDS = ("object", "link")
MAPPING_ROLES = ("object", "source", "target", "edge")
MAPPING_SOURCE_STATUSES = ("pending", "applying", "applied", "failed")
DYNAMIC_SENTINEL_STATUSES = ("online", "shadow", "disabled")
MATCH_RUNTIME_STATUSES = (
    "processing_enter",
    "processing_leave",
    "pending_enter",
    "pending_leave",
    "failed_enter",
    "failed_leave",
    "completed",
)
FIRING_STATUSES = ("fired", "pending", "no_match", "no_change", "muted", "error", "skipped")
ACTION_LOG_STATUSES = (
    "pending",
    "executing",
    "validated",
    "success",
    "failed",
    "approved",
    "rejected",
)
NOTIFICATION_STATUSES = ("delivered",)
OUTBOX_EVENT_KINDS = (
    "object_change",
    "link_change",
    "release_activation",
    "scheduled_scan",
    "dynamic_activation",
    "builtin_activation",
)
OUTBOX_STATUSES = ("held", "pending", "processing", "retry", "completed", "superseded", "dead")
CHANGE_KINDS = ("created", "updated", "deleted")
EVENT_SOURCES = ("organic", "release_activation")
PATTERN_STATE_STATUSES = ("active", "completed")


def _json_object(comment: str) -> Any:
    return mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'::jsonb"),
        comment=comment,
    )


def _json_array(comment: str) -> Any:
    return mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        server_default=text("'[]'::jsonb"),
        comment=comment,
    )


def _ontology_fk() -> Any:
    return mapped_column(
        ForeignKey("ontology.ontologies.id", ondelete="CASCADE"),
        comment="所属本体ID（关联 ontologies.id 主键）",
    )


class OntologyObjectInstanceRecord(Base):
    """正式对象实例的当前态投影，每个本体只有一套；release_id 为空是历史未归属实例。"""

    __tablename__ = "ontology_object_instances"
    __table_args__ = (
        Index(
            "uq_ontology_object_instances_ontology_key",
            "ontology_id",
            "instance_key",
            unique=True,
        ),
        Index(
            "ix_ontology_object_instances_release_type",
            "release_id",
            "object_type_id",
            "updated_at",
        ),
        Index(
            "ix_ontology_object_instances_properties",
            "properties",
            postgresql_using="gin",
            postgresql_ops={"properties": "jsonb_path_ops"},
        ),
        CheckConstraint(
            sql_in("source", INSTANCE_SOURCES), name="ck_ontology_object_instances_source"
        ),
        {"schema": "ontology", "comment": "本体对象实例表"},
    )

    id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, comment="库内主键，只用于表间关联"
    )
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        nullable=True,
        comment="所属发布ID（关联 ontology_versions.id 主键），为空表示历史未归属实例",
    )
    object_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="快照里的对象类型ID")
    instance_key: Mapped[str] = mapped_column(String(64), comment="对外的实例ID，确定性生成")
    primary_key_value: Mapped[str] = mapped_column(Text, comment="主键原值；复合主键为 JSON 文本")
    properties: Mapped[dict[str, Any]] = _json_object("存储属性")
    computed: Mapped[dict[str, Any]] = _json_object("派生属性的当前值")
    source: Mapped[str] = mapped_column(
        String(16), comment="数据出处：pipeline / manual / import / action / collector"
    )
    external_id: Mapped[str | None] = mapped_column(
        String(255), nullable=True, comment="外部系统ID"
    )
    source_dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="来源数据版本ID（关联 dataset_versions.id 主键）",
    )


class OntologyLinkInstanceRecord(Base):
    """正式关系实例；两端实例必须属于同一本体、同一发布，由写入脚本校验。"""

    __tablename__ = "ontology_link_instances"
    __table_args__ = (
        Index("uq_ontology_link_instances_ontology_key", "ontology_id", "link_key", unique=True),
        Index(
            "ix_ontology_link_instances_release_type_source",
            "release_id",
            "link_type_id",
            "source_instance_id",
        ),
        Index(
            "ix_ontology_link_instances_release_type_target",
            "release_id",
            "link_type_id",
            "target_instance_id",
        ),
        Index("ix_ontology_link_instances_target", "target_instance_id"),
        CheckConstraint(sql_in("source", LINK_SOURCES), name="ck_ontology_link_instances_source"),
        {"schema": "ontology", "comment": "本体关系实例表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="库内主键")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        nullable=True,
        comment="所属发布ID（关联 ontology_versions.id 主键），为空表示历史未归属",
    )
    link_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="快照里的关系类型ID")
    link_key: Mapped[str] = mapped_column(String(64), comment="对外的关系ID，确定性生成")
    source_instance_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_object_instances.id", ondelete="CASCADE"),
        comment="源端实例ID（关联 ontology_object_instances.id 主键）",
    )
    target_instance_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_object_instances.id", ondelete="CASCADE"),
        comment="目标端实例ID（关联 ontology_object_instances.id 主键）",
    )
    properties: Mapped[dict[str, Any]] = _json_object("关系属性")
    source: Mapped[str] = mapped_column(
        String(16), comment="数据出处：pipeline / manual / import / action"
    )
    source_dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="来源数据版本ID（关联 dataset_versions.id 主键）",
    )


class OntologyFactRecord(Base):
    """属性级历史，只追加不修改；实例删了，历史仍在这里。"""

    __tablename__ = "ontology_facts"
    __table_args__ = (
        Index(
            "ix_ontology_facts_subject",
            "ontology_id",
            "subject_key",
            "recorded_at",
            "id",
        ),
        Index(
            "ix_ontology_facts_release_kind",
            "ontology_id",
            "release_id",
            "kind",
            "recorded_at",
        ),
        Index("ix_ontology_facts_recorded_brin", "recorded_at", postgresql_using="brin"),
        CheckConstraint(
            sql_in("subject_kind", FACT_SUBJECT_KINDS), name="ck_ontology_facts_subject_kind"
        ),
        CheckConstraint(sql_in("kind", FACT_KINDS), name="ck_ontology_facts_kind"),
        {"schema": "ontology", "comment": "本体事实流表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="事实ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="写入时的发布ID（关联 ontology_versions.id 主键）",
    )
    subject_kind: Mapped[str] = mapped_column(
        String(16), comment="主语类型：object / link / action_log / sentinel"
    )
    subject_key: Mapped[str] = mapped_column(
        String(64), comment="实例 key、关系 key、动作日志ID（关联 ontology_action_logs.id 主键）或哨兵ID"
    )
    type_id: Mapped[str | None] = mapped_column(
        PGUUID(as_uuid=False), nullable=True, comment="对象类型或关系类型ID"
    )
    kind: Mapped[str] = mapped_column(
        String(16), comment="事实类型：property / derived / link / object / decision / absence"
    )
    property_name: Mapped[str] = mapped_column(String(128), comment="属性名；存在性事实为 exists")
    value: Mapped[Any] = mapped_column(json_type(none_as_null=True), nullable=True, comment="值")
    present: Mapped[bool] = mapped_column(
        Boolean,
        default=True,
        server_default=text("true"),
        comment="false 表示属性被移除，或对象已删除（墓碑）",
    )
    source: Mapped[str] = mapped_column(
        String(200),
        comment=(
            "来源，包括 pipeline、fn:<id>、sentinel://<id>，以及引用主键的 action://<id>（ontology_action_logs.id）、"
            "user://<id>（users.id）和 release://<id>（ontology_versions.id）"
        ),
    )
    actor_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="操作人用户ID（关联 users.id 主键）",
    )
    caused_by: Mapped[str | None] = mapped_column(
        String(64), nullable=True,
        comment="起因，log:<id> 关联 ontology_action_logs.id 主键，fact:<id> 关联 ontology_facts.id 主键",
    )
    supersedes_id: Mapped[int | None] = mapped_column(
        BigInteger, nullable=True, comment="同一条链上的前一条事实ID（关联 ontology_facts.id 主键）"
    )
    derived_from: Mapped[list[Any] | None] = mapped_column(
        json_type(none_as_null=True), nullable=True,
        comment="派生事实的输入事实ID列表（关联 ontology_facts.id 主键）",
    )
    seq: Mapped[int] = mapped_column(
        Integer, comment="同一 (subject_key, kind, property_name) 链内递增"
    )
    source_dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="来源数据版本ID（关联 dataset_versions.id 主键）",
    )
    recorded_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="记录时间"
    )


class OntologyMappingSourceRecord(Base):
    """发布时按快照的 mappings、link_mappings 物化：每个映射的每个数据源一行，记录灌入状态。"""

    __tablename__ = "ontology_mapping_sources"
    __table_args__ = (
        Index(
            "uq_ontology_mapping_sources_release_mapping_role",
            "release_id",
            "mapping_id",
            "role",
            unique=True,
        ),
        CheckConstraint(
            sql_in("mapping_kind", MAPPING_KINDS), name="ck_ontology_mapping_sources_mapping_kind"
        ),
        CheckConstraint(sql_in("role", MAPPING_ROLES), name="ck_ontology_mapping_sources_role"),
        CheckConstraint(
            sql_in("status", MAPPING_SOURCE_STATUSES), name="ck_ontology_mapping_sources_status"
        ),
        {"schema": "ontology", "comment": "本体映射数据源表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    mapping_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="快照里的映射ID")
    mapping_kind: Mapped[str] = mapped_column(String(8), comment="映射类型：object / link")
    role: Mapped[str] = mapped_column(
        String(8), comment="数据集在映射里的角色：object / source / target / edge"
    )
    dataset_id: Mapped[int] = mapped_column(
        ForeignKey("dataset.datasets.id", ondelete="RESTRICT"), index=True,
        comment="数据集ID（关联 datasets.id 主键）",
    )
    auto_apply_on_review: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="成品数据集审核通过后自动灌入"
    )
    auto_apply_on_version: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="人工数据集出新版本后自动灌入"
    )
    status: Mapped[str] = mapped_column(
        String(16), default="pending", comment="灌入状态：pending / applying / applied / failed"
    )
    applied_dataset_version_id: Mapped[int | None] = mapped_column(
        ForeignKey("dataset.dataset_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="最近一次灌入的数据版本ID（关联 dataset_versions.id 主键）",
    )
    last_applied_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最近一次灌入时间"
    )
    last_error: Mapped[str | None] = mapped_column(
        Text, nullable=True, comment="最近一次灌入的错误"
    )


class OntologySentinelRuntimeRecord(Base):
    """内置哨兵的运行开关与扫描水位；定义只读发布快照（D4）。"""

    __tablename__ = "ontology_sentinel_runtimes"
    __table_args__ = (
        Index(
            "uq_ontology_sentinel_runtimes_release_sentinel",
            "release_id",
            "sentinel_id",
            unique=True,
        ),
        {"schema": "ontology", "comment": "本体内置哨兵运行开关表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="快照里的哨兵ID")
    enabled: Mapped[bool] = mapped_column(Boolean, comment="是否启用")
    muted: Mapped[bool] = mapped_column(Boolean, comment="影子模式：只记录不执行")
    enable_generation: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", comment="每次从停用切到启用加 1"
    )
    last_scanned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最近一次成功扫描的时间"
    )


class OntologyActionRuntimeRecord(Base):
    """动作审批闸门：生效值 = 本表 ?? 快照里的 requires_approval；L0 不落库，按绑定哨兵推导。"""

    __tablename__ = "ontology_action_runtimes"
    __table_args__ = (
        Index("uq_ontology_action_runtimes_release_action", "release_id", "action_id", unique=True),
        {"schema": "ontology", "comment": "本体动作审批闸门表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    action_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="快照里的动作ID")
    requires_approval: Mapped[bool] = mapped_column(Boolean, comment="是否需要人工审批")
    changed_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="最近一次切换人用户ID（关联 users.id 主键）",
    )


class OntologyDynamicSentinelRecord(Base):
    """Agent 在会话里创建的哨兵，不进版本快照，绑定到某个发布。"""

    __tablename__ = "ontology_dynamic_sentinels"
    __table_args__ = (
        Index(
            "uq_ontology_dynamic_sentinels_active_sentinel",
            "sentinel_id",
            unique=True,
            postgresql_where=text("is_deleted = false"),
        ),
        CheckConstraint(
            sql_in("status", DYNAMIC_SENTINEL_STATUSES),
            name="ck_ontology_dynamic_sentinels_status",
        ),
        {"schema": "ontology", "comment": "本体助手动态哨兵表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontologies.id", ondelete="CASCADE"), index=True,
        comment="所属本体ID（关联 ontologies.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(
        PGUUID(as_uuid=False), comment="哨兵ID，不能和当前发布快照里的哨兵重复"
    )
    bound_release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="绑定的发布ID（关联 ontology_versions.id 主键）",
    )
    definition: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()), default=dict, comment="与快照里的哨兵同形"
    )
    definition_revision: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", comment="定义修订号，乐观锁"
    )
    status: Mapped[str] = mapped_column(
        String(16), default="disabled", comment="运行状态：online / shadow / disabled"
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="是否启用"
    )
    muted: Mapped[bool] = mapped_column(
        Boolean, default=True, server_default=text("true"), comment="影子模式"
    )
    enable_generation: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", comment="启用代数"
    )
    validation_report: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="契约校验结果",
    )
    last_trial_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="最近一次试跑时间"
    )
    last_trial_release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="最近一次试跑所基于的发布ID（关联 ontology_versions.id 主键）",
    )
    last_trial_revision: Mapped[int | None] = mapped_column(
        Integer, nullable=True, comment="最近一次试跑时的 definition_revision"
    )
    last_trial_report: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="试跑报告",
    )
    retired_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="退役时间"
    )
    session_id: Mapped[int | None] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="SET NULL"),
        nullable=True,
        comment="创建它的 Agent 会话ID（关联 sessions.id 主键）",
    )
    created_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="创建者用户ID（关联 users.id 主键）",
    )


class OntologySentinelMatchRecord(Base):
    """哨兵命中状态：本轮命中集和上一轮比较，得出 entered 和 left。"""

    __tablename__ = "ontology_sentinel_matches"
    __table_args__ = (
        Index(
            "uq_ontology_sentinel_matches_release_sentinel_key",
            "release_id",
            "sentinel_id",
            "match_key",
            unique=True,
        ),
        CheckConstraint(
            sql_in("runtime_status", MATCH_RUNTIME_STATUSES),
            name="ck_ontology_sentinel_matches_runtime_status",
        ),
        {"schema": "ontology", "comment": "本体哨兵命中状态表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="内置或动态哨兵ID")
    match_key: Mapped[str] = mapped_column(String(64), comment="命中组合的哈希")
    match_detail: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="{别名: instance_key}，外加命中时的属性快照",
    )
    runtime_status: Mapped[str] = mapped_column(
        String(24), default="completed", comment="进入或离开时动作的处理进度"
    )
    execution_epoch: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="run_on_all 模式每轮加 1"
    )
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="首次命中时间")
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="最近命中时间")


class OntologySentinelFiringRecord(Base):
    """哨兵触发记录：每次评估写一行。"""

    __tablename__ = "ontology_sentinel_firings"
    __table_args__ = (
        Index(
            "ix_ontology_sentinel_firings_release_created",
            "ontology_id",
            "release_id",
            "created_at",
        ),
        Index(
            "ix_ontology_sentinel_firings_sentinel_created",
            "ontology_id",
            "sentinel_id",
            "created_at",
        ),
        CheckConstraint(
            sql_in("status", FIRING_STATUSES), name="ck_ontology_sentinel_firings_status"
        ),
        {"schema": "ontology", "comment": "本体哨兵触发记录表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="触发ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"), nullable=True,
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="哨兵ID")
    sentinel_name: Mapped[str] = mapped_column(String(200), comment="哨兵名称快照")
    trigger_source: Mapped[str] = mapped_column(
        String(32), comment="触发来源：on_change / schedule / manual / approval"
    )
    status: Mapped[str] = mapped_column(String(16), comment="评估结果")
    match_count: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="命中数"
    )
    matches: Mapped[list[Any]] = _json_array("命中组合：[{别名: instance_key}]")
    entered: Mapped[list[Any]] = _json_array("本次进入的 match_key")
    left_keys: Mapped[list[Any]] = _json_array("本次离开的 match_key，接口字段名为 left")
    action_results: Mapped[list[Any]] = _json_array(
        "动作结果 [{action_id, log_id, status}]，log_id 关联 ontology_action_logs.id 主键"
    )
    error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="错误信息")
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="耗时毫秒")


class OntologyActionLogRecord(Base):
    """动作执行日志：手动执行、哨兵触发、助手调用、审批，都在这里留记录。"""

    __tablename__ = "ontology_action_logs"
    __table_args__ = (
        Index(
            "uq_ontology_action_logs_idempotency",
            "ontology_id",
            "idempotency_key",
            unique=True,
            postgresql_where=text("idempotency_key IS NOT NULL"),
        ),
        Index(
            "ix_ontology_action_logs_release_executed",
            "ontology_id",
            "release_id",
            "executed_at",
        ),
        Index(
            "ix_ontology_action_logs_pending",
            "ontology_id",
            "executed_at",
            postgresql_where=text("status = 'pending'"),
        ),
        Index(
            "ix_ontology_action_logs_action_executed",
            "ontology_id",
            "action_id",
            "executed_at",
        ),
        CheckConstraint(
            sql_in("status", ACTION_LOG_STATUSES), name="ck_ontology_action_logs_status"
        ),
        {"schema": "ontology", "comment": "本体动作执行日志表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="日志ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="执行时的发布ID（关联 ontology_versions.id 主键）",
    )
    action_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="动作ID")
    action_name: Mapped[str] = mapped_column(String(200), comment="动作名称快照")
    object_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="作用的对象类型ID")
    target_instance_key: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="目标实例 key"
    )
    parameters: Mapped[dict[str, Any]] = _json_object("入参")
    status: Mapped[str] = mapped_column(String(16), comment="状态")
    dry_run: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=text("false"), comment="只校验不执行"
    )
    validation_errors: Mapped[list[Any]] = _json_array("校验错误")
    effects: Mapped[list[Any]] = _json_array("实际效果")
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True, comment="错误信息")
    target_snapshot: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)),
        nullable=True,
        comment="目标对象已删除时保留的证据",
    )
    trigger_source: Mapped[str] = mapped_column(
        String(64), comment="触发来源：manual / assistant / sentinel:<id>"
    )
    sentinel_match_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_sentinel_matches.id", ondelete="SET NULL"),
        nullable=True,
        comment="由哨兵命中触发时对应的命中行ID（关联 ontology_sentinel_matches.id 主键）",
    )
    actor_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="发起人用户ID（关联 users.id 主键）",
    )
    session_id: Mapped[int | None] = mapped_column(
        ForeignKey("runtime.sessions.id", ondelete="SET NULL"), nullable=True,
        comment="助手调用时的会话ID（关联 sessions.id 主键）",
    )
    decided_by_user_id: Mapped[int | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"), nullable=True,
        comment="裁决人用户ID（关联 users.id 主键）",
    )
    decided_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="裁决时间"
    )
    decision_reason: Mapped[str | None] = mapped_column(Text, nullable=True, comment="裁决理由")
    related_log_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_action_logs.id", ondelete="SET NULL"),
        nullable=True,
        comment="审批记录与执行日志互相指向（关联 ontology_action_logs.id 主键）",
    )
    idempotency_key: Mapped[str | None] = mapped_column(
        String(128), nullable=True, comment="幂等键；失败或被拒时清空，允许重试"
    )
    executed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), comment="执行时间")
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="耗时毫秒")


class OntologyNotificationRecord(Base):
    """动作写下的站内通知（同参考 Notification）：只有 internal 通道，和动作在同一事务里写入。"""

    __tablename__ = "ontology_notifications"
    __table_args__ = (
        Index(
            "ix_ontology_notifications_release_created",
            "ontology_id",
            "release_id",
            "created_at",
        ),
        CheckConstraint(
            sql_in("status", NOTIFICATION_STATUSES), name="ck_ontology_notifications_status"
        ),
        {"schema": "ontology", "comment": "本体站内通知表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="通知ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="写入时的发布ID（关联 ontology_versions.id 主键）",
    )
    action_log_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_action_logs.id", ondelete="SET NULL"),
        nullable=True,
        comment="写下这条通知的动作日志ID（关联 ontology_action_logs.id 主键）",
    )
    action_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="动作ID")
    sentinel_id: Mapped[str | None] = mapped_column(
        PGUUID(as_uuid=False), nullable=True, comment="由哨兵触发时的哨兵ID"
    )
    channel: Mapped[str] = mapped_column(String(16), comment="通道，第一版只有 internal")
    recipient: Mapped[str] = mapped_column(String(200), comment="收件人")
    subject: Mapped[str] = mapped_column(String(200), comment="主题；规则没配时取动作名")
    body: Mapped[str] = mapped_column(Text, comment="正文")
    related_object_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True, comment="相关实例的业务键（对应 ontology_object_instances.instance_key）"
    )
    status: Mapped[str] = mapped_column(String(16), comment="状态：delivered")


class OntologyCdcOutboxRecord(Base):
    """哨兵的事件源：实例与关系变更由 before_flush 监听在业务事务内写入，另有控制事件。"""

    __tablename__ = "ontology_cdc_outbox"
    __table_args__ = (
        Index(
            "ix_ontology_cdc_outbox_claimable",
            "status",
            "available_at",
            "created_at",
            postgresql_where=text("status IN ('pending', 'retry', 'processing')"),
        ),
        Index("ix_ontology_cdc_outbox_chain", "chain_id"),
        Index(
            "ix_ontology_cdc_outbox_release_status",
            "ontology_id",
            "release_id",
            "status",
            "created_at",
        ),
        Index(
            "uq_ontology_cdc_outbox_dedupe",
            "dedupe_key",
            unique=True,
            postgresql_where=text("dedupe_key IS NOT NULL"),
        ),
        CheckConstraint(
            sql_in("event_kind", OUTBOX_EVENT_KINDS), name="ck_ontology_cdc_outbox_event_kind"
        ),
        CheckConstraint(sql_in("status", OUTBOX_STATUSES), name="ck_ontology_cdc_outbox_status"),
        {"schema": "ontology", "comment": "本体 CDC outbox 表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="事件ID")
    chain_id: Mapped[str] = mapped_column(
        PGUUID(as_uuid=False), comment="因果链ID；灌入时按它同步等待评估完成"
    )
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"),
        nullable=True,
        comment="捕获时的发布ID（关联 ontology_versions.id 主键）",
    )
    event_kind: Mapped[str] = mapped_column(String(24), comment="事件类型")
    type_id: Mapped[str | None] = mapped_column(
        PGUUID(as_uuid=False), nullable=True, comment="变化的对象类型或关系类型ID"
    )
    sentinel_id: Mapped[str | None] = mapped_column(
        PGUUID(as_uuid=False), nullable=True, comment="控制事件指向的哨兵ID"
    )
    changed_keys: Mapped[list[Any]] = _json_array("变化的属性键并集")
    mapping_ids: Mapped[list[Any]] = _json_array("held 事件要等待的映射")
    cascade_depth: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="动作引起的级联深度，上限 8"
    )
    dedupe_key: Mapped[str | None] = mapped_column(
        String(100), nullable=True, comment="控制事件去重：<kind>:<sha256>"
    )
    status: Mapped[str] = mapped_column(String(16), default="pending", comment="状态")
    attempts: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="已尝试次数，上限 4"
    )
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="允许认领的时间"
    )
    claimed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="认领时间，900 秒后可被接管"
    )
    claim_token: Mapped[str | None] = mapped_column(
        String(36), nullable=True, comment="认领令牌，写结果时校验"
    )
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="最近一次错误")
    result: Mapped[dict[str, Any] | None] = mapped_column(
        MutableDict.as_mutable(json_type(none_as_null=True)), nullable=True, comment="评估结果"
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="完成时间"
    )


class OntologySentinelEventRecord(Base):
    """「实例 × 属性键」粒度的变更事件，供 on_pattern 哨兵（CEP）按 id 顺序消费。"""

    __tablename__ = "ontology_sentinel_events"
    __table_args__ = (
        Index(
            "ix_ontology_sentinel_events_instance",
            "ontology_id",
            "object_type_id",
            "instance_key",
            "id",
        ),
        Index("ix_ontology_sentinel_events_property", "instance_key", "property_key", "id"),
        Index("ix_ontology_sentinel_events_occurred", "occurred_at", "id"),
        CheckConstraint(
            sql_in("change_kind", CHANGE_KINDS), name="ck_ontology_sentinel_events_change_kind"
        ),
        CheckConstraint(sql_in("source", EVENT_SOURCES), name="ck_ontology_sentinel_events_source"),
        {"schema": "ontology", "comment": "本体实例变更事件表"},
    )

    id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, comment="自增ID，消费顺序以它为准"
    )
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int | None] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="SET NULL"), nullable=True,
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    object_type_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="对象类型ID")
    instance_key: Mapped[str] = mapped_column(String(64), comment="实例 key")
    change_kind: Mapped[str] = mapped_column(
        String(8), comment="变化类型：created / updated / deleted"
    )
    property_key: Mapped[str] = mapped_column(String(128), comment="属性键；删除事件为 __deleted__")
    old_value: Mapped[Any] = mapped_column(
        json_type(none_as_null=True), nullable=True, comment="旧值"
    )
    new_value: Mapped[Any] = mapped_column(
        json_type(none_as_null=True), nullable=True, comment="新值"
    )
    source: Mapped[str] = mapped_column(
        String(24), default="organic", comment="来源：organic / release_activation"
    )
    cascade_depth: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", comment="级联深度"
    )
    chain_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="因果链ID")
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), comment="发生时间"
    )


class OntologySentinelPatternCursorRecord(Base):
    """每个 on_pattern 哨兵一行，记录已经消费到哪个事件。"""

    __tablename__ = "ontology_sentinel_pattern_cursors"
    __table_args__ = (
        Index(
            "uq_ontology_sentinel_pattern_cursors_release_sentinel",
            "release_id",
            "sentinel_id",
            unique=True,
        ),
        {"schema": "ontology", "comment": "本体哨兵模式消费游标表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="所属发布ID（关联 ontology_versions.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="哨兵ID")
    event_id: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0",
        comment="已消费到的变更事件ID（关联 ontology_sentinel_events.id 主键）",
    )


class OntologySentinelPatternStateRecord(Base):
    """CEP 状态机：按关联键记录走到第几个阶段、截止时间和沿途快照。"""

    __tablename__ = "ontology_sentinel_pattern_states"
    __table_args__ = (
        Index(
            "uq_ontology_sentinel_pattern_states_active",
            "release_id",
            "sentinel_id",
            "correlation_key",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
        Index(
            "ix_ontology_sentinel_pattern_states_deadline",
            "deadline",
            postgresql_where=text("status = 'active'"),
        ),
        CheckConstraint(
            sql_in("status", PATTERN_STATE_STATUSES),
            name="ck_ontology_sentinel_pattern_states_status",
        ),
        {"schema": "ontology", "comment": "本体哨兵模式在途状态表"},
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, comment="ID")
    ontology_id: Mapped[int] = _ontology_fk()
    release_id: Mapped[int] = mapped_column(
        ForeignKey("ontology.ontology_versions.id", ondelete="CASCADE"),
        comment="冻结的发布ID（关联 ontology_versions.id 主键）",
    )
    sentinel_id: Mapped[str] = mapped_column(PGUUID(as_uuid=False), comment="哨兵ID")
    correlation_key: Mapped[str] = mapped_column(String(255), comment="关联键")
    stage_index: Mapped[int] = mapped_column(Integer, comment="当前阶段")
    deadline: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="本阶段的截止时间"
    )
    snapshots: Mapped[dict[str, Any]] = _json_object("各阶段命中时的实例快照")
    status: Mapped[str] = mapped_column(
        String(16), default="active", comment="状态：active / completed"
    )
    definition_revision: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", comment="冻结的定义修订号"
    )
    enable_generation: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", comment="冻结的启用代数"
    )
