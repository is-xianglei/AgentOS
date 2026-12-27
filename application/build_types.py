"""应用构建与验收所需的不可变输入。"""

from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

BUILD_TOPIC = "application.build"


@dataclass(frozen=True)
class VerificationSnapshot:
    """从同一版草稿读取的源码及模板基线。"""

    application_id: UUID
    version_id: UUID
    source: bytes = field(repr=False)
    sdk_version: str
    sdk_hash: str
    protected_files: tuple[str, ...]


@dataclass(frozen=True)
class BuildClaim:
    """跨事务执行一次构建所需的不可变认领信息。"""

    application_id: UUID
    workspace_id: UUID
    build_id: UUID
    application_version_id: UUID
    edit_sequence: int
    template_release_id: UUID
    source_artifact_id: UUID
    token: UUID
    toolchain: dict[str, Any]
