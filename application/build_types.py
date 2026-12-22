"""应用构建 Worker 与数据仓储共用的不可变认领信息。"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

BUILD_TOPIC = "application.build"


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
