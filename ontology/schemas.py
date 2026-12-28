"""本体接口的请求与响应 Schema（字段 snake_case，D11；平台资源 ID 为 UUID，D12）。

快照里的七类元素形状由前端定义、整份存取，这里按 dict 透传，结构校验在 ontology/snapshot.py。
"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ontology_runtime.schemas import PortableInstances

Element = dict[str, Any]
OntologyStatus = Literal["draft", "published", "archived"]
WorkspaceMode = Literal["runtime", "draft", "trial", "release", "archived"]


# ------------------------------------------------------------------ 本体与领域


class OntologyCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128, description="本体名称")
    domain: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="兼容旧客户端的领域名称，不存在时自动创建",
    )
    domain_id: UUID | None = Field(default=None, description="现有领域 ID，与领域名称至少提供一项")
    description: str = Field(default="", max_length=4000, description="描述")
    icon: str | None = Field(default=None, max_length=64, description="图标名")
    build_mode: Literal["manual", "import", "assistant"] = Field(default="manual")

    @field_validator("name", "domain", mode="before")
    @classmethod
    def strip_names(cls, value: object) -> object:
        return value.strip() if isinstance(value, str) else value

    @model_validator(mode="after")
    def validate_domain_reference(self) -> OntologyCreateRequest:
        if self.domain_id is None and self.domain is None:
            raise ValueError("请选择所属领域或提供领域名称")
        return self


class OntologyUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=128)
    domain: str | None = Field(default=None, min_length=1, max_length=64)
    domain_id: UUID | None = Field(default=None, description="目标领域 ID")
    description: str | None = Field(default=None, max_length=4000)
    icon: str | None = Field(default=None, max_length=64)
    status: OntologyStatus | None = None


class OntologyListItem(BaseModel):
    id: UUID
    name: str
    domain_id: UUID
    domain: str
    description: str
    icon: str | None
    status: OntologyStatus
    version: str
    current_release_id: UUID | None
    current_release_version: str | None
    build_mode: str
    entity_count: int
    relation_count: int
    action_count: int
    function_count: int
    sentinel_count: int
    projection_status: str
    created_by: str
    created_at: datetime
    updated_at: datetime


class OntologyPage(BaseModel):
    items: list[OntologyListItem]
    total: int
    page: int
    page_size: int


class OntologyDomainItem(BaseModel):
    id: UUID
    name: str
    code: str | None = Field(description="领域编码，未设置时为空")
    description: str
    ontology_count: int = Field(description="使用该领域的本体数")
    created_by: str
    created_at: datetime
    updated_at: datetime


class OntologyDomainCreateRequest(BaseModel):
    # 先去掉首尾空白再校验长度，全空白的名称按缺失处理
    model_config = ConfigDict(str_strip_whitespace=True)

    name: str = Field(min_length=1, max_length=64, description="领域名称，工作区内唯一")
    code: str | None = Field(
        default=None, min_length=1, max_length=32, description="领域编码，工作区内不区分大小写且唯一"
    )
    description: str = Field(default="", max_length=500, description="领域说明")


class OntologyDomainUpdateRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    name: str | None = Field(default=None, min_length=1, max_length=64, description="新名称")
    code: str | None = Field(
        default=None, min_length=1, max_length=32, description="新领域编码，传 null 可清除"
    )
    description: str | None = Field(default=None, max_length=500, description="新说明")


class DomainDeleteResult(BaseModel):
    deleted: bool


class ImportedVersion(BaseModel):
    id: UUID
    version_number: str
    version_label: str


class OntologyImportResult(BaseModel):
    ontology: OntologyListItem
    version: ImportedVersion
    counts: dict[str, int]


class ExportOntologyInfo(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    name: str = Field(min_length=1, max_length=128, pattern=r"\S")
    domain: str = Field(min_length=1, max_length=64, pattern=r"\S")
    description: str = Field(max_length=4000)
    icon: str = Field(max_length=64)
    source_version: str = Field(min_length=1, max_length=32)
    source_status: OntologyStatus


class PortableDataset(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    name: str


class PortableSemantic(BaseModel):
    """携带业务语义及文档同步状态，源会话和本地指纹不跨本体复用。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    document_title: str
    document_md: str
    canvas: dict[str, Any] | None
    semantic_revision: int = Field(ge=0)
    stale_structure_hash: str | None = Field(
        pattern=r"^[0-9a-f]{64}$", description="仅过期文档保留上次同步时的结构指纹",
    )
    updated_at: str | None


class DatasetBinding(PortableDataset):
    target_id: UUID | None


class OntologyImportPreview(BaseModel):
    name: str
    domain: str
    counts: dict[str, int]
    datasets: list[DatasetBinding]
    errors: list[dict[str, Any]]
    warnings: list[str]


class OntologyStructurePackage(BaseModel):
    """AgentOS 已发布的第一版文件只包含四类定义。"""

    model_config = ConfigDict(extra="forbid")

    format: Literal["ontology-structure"]
    format_version: Literal[1]
    exported_at: datetime
    ontology: ExportOntologyInfo
    structure: dict[str, list[Element]]
    canvas_layout: dict[str, Any] | None


class OntologyExportPackage(BaseModel):
    model_config = ConfigDict(extra="forbid")

    format: Literal["ontology-structure"] = "ontology-structure"
    format_version: Literal[2] = 2
    exported_at: datetime
    ontology: ExportOntologyInfo
    structure: dict[str, list[Element]]
    canvas_layout: dict[str, Any] | None
    semantic: PortableSemantic | None
    datasets: list[PortableDataset]
    dynamic_sentinels: list[Element]
    instances: PortableInstances | None = Field(
        description="当前发布的完整实例集。草稿和历史版本没有独立运行态，值为 null",
    )


class OntologyDeleteResult(BaseModel):
    deleted: bool


# ------------------------------------------------------------------ 版本树


class TrialRunItem(BaseModel):
    id: UUID
    version_id: UUID
    revision: int
    snapshot_hash: str
    status: str
    base_release_id: UUID | None
    dataset_versions: list[dict[str, Any]]
    result: dict[str, Any]
    impact_hash: str | None
    created_by: str
    created_at: datetime
    completed_at: datetime | None


class VersionNodeItem(BaseModel):
    id: UUID
    version_number: str
    version_label: str
    description: str
    parent_version_id: UUID | None
    base_release_id: UUID | None
    promoted_from_id: UUID | None
    node_kind: str
    lifecycle_status: str
    revision: int
    snapshot_hash: str
    has_semantic_layer: bool
    semantic_revision: int
    created_by: str
    created_at: datetime
    published_at: datetime | None
    latest_trial: TrialRunItem | None


class VersionTree(BaseModel):
    current_release_id: UUID | None
    current_release_number: str | None
    current_release_version: str | None
    versions: list[VersionNodeItem]


class DraftCreateRequest(BaseModel):
    version_label: str = Field(default="", max_length=100)
    description: str = Field(default="", max_length=4000)
    recovery_mode: Literal["current_release_trial"] | None = Field(
        default=None, description="从历史发布恢复：草稿以当前发布作验证基线"
    )
    expected_current_release_id: UUID | None = Field(
        default=None, description="恢复模式必填：客户端确认过的当前发布 ID"
    )


class VersionDeleteResult(BaseModel):
    id: UUID
    version_number: str


# ------------------------------------------------------------------ 工作区


class OntologyWorkspace(BaseModel):
    id: UUID
    name: str
    description: str
    version: str
    version_id: UUID
    revision: str
    workspace_mode: WorkspaceMode
    editable: bool
    is_current_release: bool
    node_kind: str
    lifecycle_status: str
    published_at: datetime | None
    object_types: list[Element]
    link_types: list[Element]
    actions: list[Element]
    functions: list[Element]
    sentinels: list[Element]
    mappings: list[Element]
    link_mappings: list[Element]
    canvas_layout: dict[str, Any]
    instances: list[Element]
    link_instances: list[Element]
    execution_logs: list[Element]
    trial_run: TrialRunItem | None


class WorkspaceSaveRequest(BaseModel):
    # 必须显式给出；null 表示强制覆盖（同参考：用户在冲突提示里选「强制覆盖」后才传 null）
    base_revision: str | None = Field(min_length=1, max_length=100)
    object_types: list[Element]
    link_types: list[Element]
    actions: list[Element]
    functions: list[Element]
    sentinels: list[Element] | None = None
    mappings: list[Element] | None = None
    link_mappings: list[Element] | None = None


class MappingSaveRequest(BaseModel):
    base_revision: str = Field(min_length=1, max_length=100)
    mappings: list[Element]
    link_mappings: list[Element]


class MappingWorkspace(BaseModel):
    mappings: list[Element]
    link_mappings: list[Element]
    sentinels: list[Element]
    revision: str
    version_id: UUID
    version_number: str
    workspace_mode: WorkspaceMode
    editable: bool
    is_current_release: bool


class CanvasPosition(BaseModel):
    x: float
    y: float


class CanvasLayoutSaveRequest(BaseModel):
    version_id: UUID | None = None
    positions: dict[str, CanvasPosition]


class CanvasLayoutSaveResult(BaseModel):
    version_id: UUID
    positions: dict[str, Any]


# ------------------------------------------------------------------ 语义层


class SemanticLayer(BaseModel):
    document_title: str
    document_md: str
    semantic_revision: int
    updated_at: str | None


class SemanticIssue(BaseModel):
    code: str
    kind: str
    id: str
    name: str
    message: str
    field: str | None = None


class SemanticOverview(BaseModel):
    has_semantic_layer: bool
    document_title: str | None
    document_stale: bool
    canvas_counts: dict[str, int]
    structure_counts: dict[str, int]
    consistency: dict[str, Any]


class VersionSemantic(BaseModel):
    semantic: SemanticLayer | None
    overview: SemanticOverview
    issues: list[SemanticIssue]


class BusinessModelSnapshot(BaseModel):
    session_id: UUID | None
    ontology_id: UUID
    version: int
    updated_at: str | None
    canvas: dict[str, Any]
