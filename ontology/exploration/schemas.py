"""业务澄清的接口与状态模型。state 存在 session_contexts.state，拒绝未知字段。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from model_service.schemas import ThinkingEffort
from ontology.exploration.mapping_schemas import PendingMapping


class ExplorationState(BaseModel):
    """探索上下文的小工作态：绑定目标 + 画布 + 画布版本 + 未决问题计数。"""

    model_config = ConfigDict(extra="forbid")

    ontology_id: UUID
    ontology_name: str
    version_id: UUID
    version_number: str
    canvas: dict[str, Any] = Field(default_factory=dict)
    canvas_version: int = 0
    open_blocking: int = 0
    open_advisory: int = 0
    pending_mapping: PendingMapping | None = Field(default=None, exclude_if=lambda v: v is None)


class GateIssue(BaseModel):
    code: str
    kind: str
    id: int | str | None = None
    name: str | None = None
    message: str
    field: str | None = None
    target_id: int | str | None = None
    target_name: str | None = None


class GateResult(BaseModel):
    key: str
    label: str
    stage: int
    blocking: list[GateIssue] = Field(default_factory=list)
    advisory: list[GateIssue] = Field(default_factory=list)
    passed: bool


class GateSummary(BaseModel):
    gates: list[GateResult]
    blocking_count: int
    advisory_count: int
    ready: bool
    current_gate: str | None = None
    current_label: str | None = None


class ExplorationDocumentSummary(BaseModel):
    id: UUID
    context_id: UUID
    version: int
    title: str
    status: str
    forced: bool
    stale: bool
    created_at: datetime | None


class ExplorationDocumentItem(ExplorationDocumentSummary):
    markdown: str
    canvas_fingerprint: str
    failed_gates: list[dict[str, Any]] = Field(default_factory=list)


class ExplorationDocumentCreateRequest(BaseModel):
    title: str | None = Field(default=None, max_length=200)
    force: bool = Field(default=False, description="门禁未过时强制生成；会记录未过的门")


class ExplorationDraftSummary(BaseModel):
    id: UUID
    context_id: UUID
    version: int
    document_id: UUID | None
    status: str
    canvas_fingerprint: str
    created_count: int
    skipped_count: int
    warning_count: int
    conflict_count: int
    target_version_id: UUID | None
    stale: bool
    created_at: datetime | None


class ExplorationDraftItem(ExplorationDraftSummary):
    coverage: dict[str, Any] = Field(default_factory=dict)
    diagnostics: list[dict[str, Any]] = Field(default_factory=list)
    model_notes: list[str] = Field(default_factory=list)
    reused_items: list[dict[str, Any]] = Field(default_factory=list)
    snapshot: dict[str, list[dict[str, Any]]] = Field(description="供审阅的转换结果，包含属性与入参")
    created_items: list[dict[str, Any]] = Field(default_factory=list)
    skipped_items: list[dict[str, Any]] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    conflicts: list[dict[str, Any]] = Field(default_factory=list)


class ExplorationDraftCreateRequest(BaseModel):
    document_id: UUID | None = Field(
        default=None,
        description="基于哪份文档生成；省略时用最新 current 文档",
    )
    model_provider_id: UUID | None = Field(
        default=None, description="探索对话当前选中的模型；省略沿用会话，显式 null 跟随默认模型",
    )
    thinking_effort: ThinkingEffort = Field(
        default="fast", description="探索对话当前选择的思考强度；省略沿用会话",
    )


class ExplorationDraftApplyRequest(BaseModel):
    confirm: bool = Field(description="必须为 true 才执行；保护误操作")
    selected_ids: list[str] = Field(
        default_factory=list,
        description="要应用的元素 target_id 白名单；空列表表示全部应用",
    )


class ExplorationSessionCreateRequest(BaseModel):
    draft_version_id: UUID = Field(description="绑定的编辑中草稿版本ID")
    title: str | None = Field(default=None, max_length=200, description="会话标题")


class QuestionItem(BaseModel):
    id: UUID
    kind: Literal["blocking", "advisory"]
    question: str
    target: dict[str, Any]
    options: list[str]
    suggestion: str
    status: str
    answer: str | None
    created_at: datetime | None
    resolved_at: datetime | None


class ContextItem(BaseModel):
    id: UUID
    kind: str
    target_kind: str
    target_id: UUID | None
    status: str
    revision: int
    state_version: int


class ExplorationSessionItem(BaseModel):
    session_id: UUID
    title: str
    context_id: UUID
    status: str
    version_id: UUID | None
    version_number: str | None
    canvas_version: int
    counts: dict[str, int]
    blocking_open: int
    updated_at: datetime | None


class ExplorationSessionDetail(BaseModel):
    session_id: UUID
    title: str
    session_status: str
    editable: bool
    ontology_id: UUID
    ontology_name: str
    version_number: str
    context: ContextItem
    canvas: dict[str, Any]
    counts: dict[str, int]
    blocking_open: int
    readiness: GateSummary
    questions: list[QuestionItem]


class CanvasResponse(BaseModel):
    context_id: UUID
    canvas: dict[str, Any]
    canvas_version: int
    counts: dict[str, int]
    blocking_open: int
    readiness: GateSummary
    editable: bool


type DiagramKind = Literal["er", "flow", "state", "sequence"]


class DiagramResponse(BaseModel):
    mermaid: str = Field(description="从当前业务画布渲染的 Mermaid 图示")
    canvas_version: int = Field(description="用于渲染图示的画布版本")


class ResolveQuestionRequest(BaseModel):
    answer: str = Field(min_length=1, max_length=4000, description="用户给出的答案")
