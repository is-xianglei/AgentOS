"""应用接口的请求、响应与保存到修订的运行定义。"""

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue, PlainSerializer, StringConstraints

DatabaseId = Annotated[int, Field(gt=0, le=2**63 - 1)]
ApplicationId = Annotated[DatabaseId, PlainSerializer(str, return_type=str, when_used="json")]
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
    ontology_release_id: DatabaseId


class ApplicationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: ApplicationId
    workspace_id: int
    developer_user_id: int
    name: str
    description: str
    visibility: ApplicationVisibility
    ontology_id: int
    ontology_release_id: ApplicationId
    ontology_release_version: str
    draft_revision_id: ApplicationId | None = None
    current_version_id: ApplicationId | None
    updated_at: datetime


class SourceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: ApplicationId
    content_hash: str
    size_bytes: int


class ApplicationDraftSaveRequest(BaseModel):
    base_revision_id: DatabaseId | None = Field(description="基准草稿修订 ID，首次保存时为 null")
    source_artifact_id: DatabaseId
    ontology_release_id: DatabaseId | None = None
    definition: ApplicationDefinition
    summary: str = ""


class ApplicationDraftRestoreRequest(BaseModel):
    base_revision_id: DatabaseId


class ApplicationDraftResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: ApplicationId
    application_id: ApplicationId
    revision_number: int
    parent_revision_id: ApplicationId | None
    ontology_release_id: int
    source_artifact_id: ApplicationId
    definition: ApplicationDefinition
    summary: str
    created_by_user_id: int
    created_at: datetime


class ApplicationBuildResponse(BaseModel):
    """一次应用构建的可轮询状态。"""

    model_config = ConfigDict(from_attributes=True)

    id: ApplicationId
    revision_id: ApplicationId | None
    input_hash: str
    status: str
    phase: str | None
    error_code: str | None
    error_message: str | None
    started_at: datetime | None
    finished_at: datetime | None


class ApplicationRuntimeResponse(BaseModel):
    """应用最近构建状态、源码就绪状态及当前可预览版本指针。"""

    application_id: ApplicationId
    latest_build_id: ApplicationId | None
    target_revision_id: ApplicationId | None
    status: str
    phase: str | None
    active_build_id: ApplicationId | None
    candidate_build_id: ApplicationId | None
    error_code: str | None
    error_message: str | None
    source_ready: bool
    latest_build: ApplicationBuildResponse | None


class ApplicationDevelopmentContextRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    session_id: DatabaseId


class Page[T](BaseModel):
    items: list[T]
    total: int
    page: int
    page_size: int
