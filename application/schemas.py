"""应用接口的请求、响应与保存到修订的运行定义。"""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, StringConstraints

ApplicationVisibility = Literal["private", "workspace"]
ApplicationName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)
]


class StaticBinding(BaseModel):
    kind: Literal["static"]
    data: JsonValue


class ObjectListBinding(BaseModel):
    kind: Literal["object_list"]
    object_type_id: str
    fields: list[str]
    limit: int = Field(gt=0)


class ObjectDetailBinding(BaseModel):
    kind: Literal["object_detail"]
    object_type_id: str
    fields: list[str]


class RelatedObjectsBinding(BaseModel):
    kind: Literal["related_objects"]
    object_type_id: str
    link_type_id: str
    direction: Literal["outgoing", "incoming"]
    fields: list[str]
    limit: int = Field(gt=0)


ApplicationBinding = Annotated[
    StaticBinding | ObjectListBinding | ObjectDetailBinding | RelatedObjectsBinding,
    Field(discriminator="kind"),
]


class ApplicationActionDefinition(BaseModel):
    ontology_action_id: str


class ApplicationDefinition(BaseModel):
    schema_version: Literal[1] = 1
    bindings: dict[str, ApplicationBinding] = Field(default_factory=dict)
    actions: dict[str, ApplicationActionDefinition] = Field(default_factory=dict)


class ApplicationCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: ApplicationName
    description: str = ""
    ontology_release_id: UUID


class ApplicationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    workspace_id: UUID
    developer_user_id: UUID
    name: str
    description: str
    visibility: ApplicationVisibility
    ontology_id: UUID
    ontology_release_id: UUID
    ontology_release_version: str
    draft_revision_id: UUID | None = None
    current_version_id: UUID | None
    updated_at: datetime


class SourceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    content_hash: str
    size_bytes: int


class ApplicationDraftSaveRequest(BaseModel):
    base_revision_id: UUID | None = Field(description="基准草稿修订 ID，首次保存时为 null")
    source_artifact_id: UUID
    ontology_release_id: UUID | None = None
    definition: ApplicationDefinition
    summary: str = ""


class ApplicationDraftRestoreRequest(BaseModel):
    base_revision_id: UUID


class ApplicationDraftResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    application_id: UUID
    revision_number: int
    parent_revision_id: UUID | None
    ontology_release_id: UUID
    source_artifact_id: UUID
    definition: ApplicationDefinition
    summary: str
    created_by_user_id: UUID
    created_at: datetime


class ApplicationBuildResponse(BaseModel):
    """一次应用构建的可轮询状态。"""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    revision_id: UUID | None
    input_hash: str
    status: str
    phase: str | None
    error_code: str | None
    error_message: str | None
    started_at: datetime | None
    finished_at: datetime | None


class ApplicationRuntimeResponse(BaseModel):
    """应用最近构建状态、源码就绪状态及当前可预览版本指针。"""

    application_id: UUID
    latest_build_id: UUID | None
    target_revision_id: UUID | None
    status: str
    phase: str | None
    active_build_id: UUID | None
    candidate_build_id: UUID | None
    error_code: str | None
    error_message: str | None
    source_ready: bool
    latest_build: ApplicationBuildResponse | None


class ApplicationDevelopmentContextRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    session_id: UUID


class Page[T](BaseModel):
    items: list[T]
    total: int
    page: int
    page_size: int
