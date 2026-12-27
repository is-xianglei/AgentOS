"""工具调用身份、权限档位与幂等键。"""

from dataclasses import dataclass
from enum import Enum
from typing import Literal
from uuid import UUID

ToolProfile = Literal[
    "lead",
    "user_agent",
    "workflow_node",
    "subagent",
    "teammate",
    "orchestrator",
    # 默认 Agent 委派给用户自建 Agent 时，被委派方使用的档位。
    "delegate",
]


class ShellAccess(str, Enum):
    """shell 访问级别。值用于落库与日志,保持稳定。"""

    FULL = "full"
    READ_ONLY = "read_only"
    TMP_WRITABLE = "tmp_writable"


@dataclass(frozen=True)
class ToolCallKey:
    """工具效果账本的幂等键：同一键至多一条调用记录。"""

    run_id: UUID
    caller_key: str
    tool_use_id: str
