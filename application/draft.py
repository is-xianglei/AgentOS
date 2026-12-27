"""应用开发上下文和草稿编辑约束。"""

from dataclasses import dataclass
from uuid import UUID

from application.definition import ApplicationDefinition
from application.models import ApplicationVersionRecord
from core.errors import AgentException


@dataclass(frozen=True)
class ApplicationDevelopmentContext:
    """主 Agent 可编辑应用的最小上下文。"""

    application_id: UUID
    name: str
    description: str
    application_version_id: UUID
    template_version: str
    runtime_sdk_version: str
    edit_sequence: int
    latest_build_id: UUID | None
    ontology_release_ids: tuple[UUID, ...]
    definition: ApplicationDefinition
    protected_files: tuple[str, ...]


def check_draft(version: ApplicationVersionRecord, expected: int | None = None) -> None:
    if version.version_type != "draft":
        raise AgentException.message(
            "正式版本已冻结，请基于该版本创建草稿",
            status_code=409,
            error_code="application_version_frozen",
        )
    if expected is not None and version.edit_sequence != expected:
        details = {"current_edit_sequence": version.edit_sequence}
        raise AgentException.message(
            "草稿已被其他会话修改，请重新读取",
            details,
            status_code=409,
            error_code="application_edit_conflict",
        )
