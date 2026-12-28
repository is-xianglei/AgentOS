"""应用接口的请求、响应与版本发布契约。"""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from application.build_diagnostics import ApplicationBuildDiagnostic
from application.definition import ApplicationDefinition
from session.schemas import SessionResponse
from user.schemas import UserBrief

ApplicationVisibility = Literal["private", "workspace"]
ApplicationName = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=80)
]
ApplicationDescription = Annotated[str, StringConstraints(max_length=100)]


VersionNumber = Annotated[
    str,
    StringConstraints(
        max_length=32, pattern=r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$"
    ),
]
ReleaseIds = Annotated[list[UUID], Field(min_length=1)]
VersionType = Literal["draft", "release"]


class ApplicationCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: ApplicationName
    description: ApplicationDescription = ""
    ontology_release_ids: ReleaseIds


class ApplicationDeleteResult(BaseModel):
    deleted: bool = Field(description="是否已删除")


class ApplicationOntologyBinding(BaseModel):
    ontology_id: UUID
    ontology_name: str
    ontology_release_id: UUID
    version_number: str


class ApplicationResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    workspace_id: UUID
    developer_user_id: UUID
    developer_user: UserBrief | None
    name: str
    description: str
    visibility: ApplicationVisibility
    current_version_id: UUID | None
    current_version_number: str | None = Field(description="当前发布版本号，未发布时为空")
    created_at: datetime
    updated_at: datetime
    can_develop: bool
    application_version_id: UUID
    version_number: str | None
    edit_sequence: int
    version_type: VersionType
    build_id: UUID
    ontology_bindings: list[ApplicationOntologyBinding]


class ApplicationWindowResponse(BaseModel):
    application_name: str
    session_id: UUID


class ApplicationSessionGroupResponse(BaseModel):
    """应用会话侧栏使用的非空应用分组。"""

    application: ApplicationResponse
    sessions: list[SessionResponse] = Field(min_length=1, description="全部可见的应用会话")
    session_count: int = Field(ge=1, description="当前用户可见的应用会话数量")


class SourceResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    content_hash: str
    size_bytes: int


class ApplicationDevelopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version_number: VersionNumber | None = None
    ontology_release_ids: ReleaseIds | None = Field(
        default=None,
        description="省略时继承源版本绑定。指定时须为源版本的每个本体各选一个发布版。",
    )


class ApplicationDraftSaveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_edit_sequence: int = Field(ge=0)
    source_artifact_id: UUID
    template_release_id: UUID
    ontology_release_ids: ReleaseIds
    definition: ApplicationDefinition


class ApplicationVersionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    application_id: UUID
    version_type: VersionType
    version_number: str | None
    base_version_id: UUID | None
    edit_sequence: int
    template_release_id: UUID
    source_artifact_id: UUID
    definition: ApplicationDefinition
    build_id: UUID | None
    ontology_bindings: list[ApplicationOntologyBinding] = Field(default_factory=list)
    release_notes: str | None
    published_by_user_id: UUID | None
    published_at: datetime | None
    created_at: datetime
    updated_at: datetime


class ApplicationPublishRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    application_version_id: UUID
    expected_edit_sequence: int = Field(ge=0)
    build_id: UUID
    version_number: VersionNumber
    release_notes: str = ""
    visibility: ApplicationVisibility
    expected_current_version_id: UUID | None
    client_request_id: UUID


class ApplicationRollbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    expected_current_version_id: UUID
    reason: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    client_request_id: UUID


class ApplicationReleaseEventResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    id: UUID
    application_id: UUID
    event_type: Literal["publish", "rollback"]
    from_version_id: UUID | None
    to_version_id: UUID
    from_visibility: ApplicationVisibility
    to_visibility: ApplicationVisibility
    operator_user_id: UUID
    reason: str
    client_request_id: UUID
    created_at: datetime


class ApplicationConfirmRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    success: bool = Field(strict=True)


class ApplicationBuildResponse(BaseModel):
    """一次应用构建的可轮询状态。"""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    application_version_id: UUID
    edit_sequence: int
    input_hash: str
    status: str
    phase: str | None
    error_code: str | None
    error_message: str | None
    diagnostics: list[ApplicationBuildDiagnostic] = Field(default_factory=list)
    started_at: datetime | None
    finished_at: datetime | None


class ApplicationRuntimeResponse(BaseModel):
    """应用最近构建状态、源码就绪状态及当前可预览版本指针。"""

    application_id: UUID
    latest_build_id: UUID | None
    application_version_id: UUID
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
