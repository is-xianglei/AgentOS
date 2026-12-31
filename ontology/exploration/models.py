"""业务澄清 / 在线配置工作台的领域模型（docs/ontology-exploration-design.html）。

会话、消息、回合、工具执行全部复用 AgentOS 现有运行时；这里只放探索自己的澄清账本。
画布存在 session_contexts.state，不单独建表。
"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    text,
)
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, UUIDPrimaryKey, json_type, sql_in

type QuestionKind = Literal["blocking", "advisory"]
QUESTION_KINDS: tuple[QuestionKind, ...] = ("blocking", "advisory")
QUESTION_STATUSES = ("open", "resolved", "dismissed")
DOCUMENT_STATUSES = ("current", "superseded")
DRAFT_STATUSES = ("pending", "applied", "discarded")


class OntologyExplorationQuestionRecord(Base):
    """澄清账本：跨回合存在的 open 问题，质量门检查 blocking 是否清零。

    与 AskUserQuestion 的分工：AskUserQuestion 停下来等人答、答完继续同一回合；本表只登记
    「可以先假设、但要追踪」的问题，对话可以稍后用 resolve_questions 销账。
    """

    __tablename__ = "ontology_exploration_questions"
    __table_args__ = (
        Index(
            "uq_ontology_exploration_questions_fingerprint",
            "context_id",
            "fingerprint",
            unique=True,
        ),
        CheckConstraint(sql_in("kind", QUESTION_KINDS), name="ck_exploration_questions_kind"),
        CheckConstraint(sql_in("status", QUESTION_STATUSES), name="ck_exploration_questions_status"),
        {"schema": "ontology", "comment": "业务澄清账本：阻塞 / 建议两级问题"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="问题ID")
    context_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.session_contexts.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话上下文ID（关联 session_contexts.id 主键）",
    )
    kind: Mapped[QuestionKind] = mapped_column(
        String(16), comment="级别: blocking 阻塞 / advisory 建议"
    )
    question: Mapped[str] = mapped_column(Text, comment="问题原文")
    fingerprint: Mapped[str] = mapped_column(
        String(64), comment="归一化问题文本的指纹，用于同题去重"
    )
    target: Mapped[dict[str, Any]] = mapped_column(
        "metadata",
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="问题指向的画布元素：kind / id / name",
    )
    options: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="候选答案，前端直接点选",
    )
    suggestion: Mapped[str] = mapped_column(
        Text, default="", server_default="", comment="助手建议答案"
    )
    status: Mapped[str] = mapped_column(
        String(16), default="open", server_default="open", index=True, comment="状态"
    )
    answer: Mapped[str | None] = mapped_column(Text, nullable=True, comment="用户给出的答案")
    resolved_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        comment="销账用户ID（关联 users.id 主键）",
    )
    resolved_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True, comment="销账时间"
    )


class OntologyExplorationDocumentRecord(Base):
    """需求文档版本：同一上下文内版本递增，只有最新一份是 current，旧的转 superseded。

    画布变了但文档没重新生成时，用 canvas_fingerprint 与当前画布指纹比对标成「已过期」；
    强制生成记录 forced 与未过的门，审阅时能看出哪些是兜底内容。
    """

    __tablename__ = "ontology_exploration_documents"
    __table_args__ = (
        Index(
            "uq_ontology_exploration_documents_context_version",
            "context_id",
            "version",
            unique=True,
        ),
        CheckConstraint(sql_in("status", DOCUMENT_STATUSES), name="ck_exploration_documents_status"),
        {"schema": "ontology", "comment": "业务澄清需求文档版本"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="文档ID")
    context_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.session_contexts.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话上下文ID（关联 session_contexts.id 主键）",
    )
    version: Mapped[int] = mapped_column(Integer, comment="同一上下文内的版本号，从 1 递增")
    title: Mapped[str] = mapped_column(String(200), comment="文档标题")
    markdown: Mapped[str] = mapped_column(Text, comment="Markdown 正文")
    canvas_fingerprint: Mapped[str] = mapped_column(
        String(64), comment="生成时的画布指纹；与当前画布不同即已过期"
    )
    status: Mapped[str] = mapped_column(
        String(16),
        default="current",
        server_default="current",
        index=True,
        comment="current 当前版本 / superseded 已被新版本取代",
    )
    forced: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        server_default=text("false"),
        comment="门禁未过时强制生成",
    )
    failed_gates: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="强制生成时未过门的快照",
    )
    created_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="生成者用户ID（关联 users.id 主键）",
    )


class OntologyExplorationDraftRecord(Base):
    """画布到草稿版本的转换结果留档：每次生成一个版本递增的留档，只有最新一份 pending。

    applied 后写 target_version_id 记录写入了哪个草稿版本；discarded 时不删除记录，只改状态。
    created 和 skipped 是逐条解释，前端审阅抽屉展示。
    """

    __tablename__ = "ontology_exploration_drafts"
    __table_args__ = (
        Index(
            "uq_ontology_exploration_drafts_context_version",
            "context_id",
            "version",
            unique=True,
        ),
        CheckConstraint(sql_in("status", DRAFT_STATUSES), name="ck_exploration_drafts_status"),
        {"schema": "ontology", "comment": "业务探索草稿转换结果留档"},
    )

    id: Mapped[UUIDPrimaryKey] = mapped_column(comment="留档ID")
    context_id: Mapped[UUID] = mapped_column(
        ForeignKey("runtime.session_contexts.id", ondelete="CASCADE"),
        index=True,
        comment="所属会话上下文ID（关联 session_contexts.id 主键）",
    )
    version: Mapped[int] = mapped_column(Integer, comment="同一上下文内的版本号，从 1 递增")
    document_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("ontology.ontology_exploration_documents.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="生成时所用的需求文档ID（关联 ontology_exploration_documents.id 主键）",
    )
    canvas_fingerprint: Mapped[str] = mapped_column(
        String(64), comment="生成时的画布指纹"
    )
    document_fingerprint: Mapped[str] = mapped_column(
        String(64), comment="生成时的需求文档指纹"
    )
    snapshot: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="转换得到的快照元素（object_types / link_types / actions / functions / sentinels）",
    )
    compilation: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        server_default=text("'{}'"),
        comment="草稿编译计划、修复尝试、来源绑定、错误定位和覆盖统计",
    )
    id_map: Mapped[dict[str, str]] = mapped_column(
        MutableDict.as_mutable(json_type()),
        default=dict,
        comment="画布元素 seed → UUID 映射，用于重复运行时保持 ID 稳定",
    )
    created_items: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="已生成的元素列表（带来源说明）",
    )
    skipped_items: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="跳过的元素列表（带跳过原因）",
    )
    warnings: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="警告信息（类型退回 / 自动修复）",
    )
    conflicts: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(json_type()),
        default=list,
        comment="冲突项（同名元素跳过说明）",
    )
    status: Mapped[str] = mapped_column(
        String(16),
        default="pending",
        server_default="pending",
        index=True,
        comment="pending 待应用 / applied 已应用 / discarded 已丢弃",
    )
    target_version_id: Mapped[UUID | None] = mapped_column(
        nullable=True,
        index=True,
        comment="应用后写入的本体草稿版本ID（关联 ontology_versions.id 主键）",
    )
    created_by: Mapped[UUID | None] = mapped_column(
        ForeignKey("organization.users.id", ondelete="SET NULL"),
        nullable=True,
        index=True,
        comment="生成者用户ID（关联 users.id 主键）",
    )

