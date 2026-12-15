"""应用构建 Worker 与数据仓储共用的不可变认领信息。"""

from dataclasses import dataclass
from typing import Any
from uuid import UUID


@dataclass(frozen=True)
class BuildClaim:
    """跨事务执行一次构建所需的不可变认领信息。"""

    application_id: int
    workspace_id: int
    build_id: int
    revision_id: int | None
    token: UUID
    toolchain: dict[str, Any]
