"""记忆条目的可见范围，始终在工作区和用户的私有空间内生效。"""

from dataclasses import dataclass
from typing import Literal
from uuid import UUID

MemoryScopeKind = Literal["user", "application", "session", "unassigned"]


@dataclass(frozen=True)
class MemoryScope:
    """范围由服务端从轮次绑定确定，模型和消息文本不能指定目标 ID。"""

    kind: MemoryScopeKind
    target_id: UUID | None = None

    def __post_init__(self) -> None:
        if self.kind in ("application", "session"):
            if self.target_id is None:
                raise ValueError("应用或会话记忆缺少范围目标")
        elif self.kind not in ("user", "unassigned") or self.target_id is not None:
            raise ValueError("记忆范围无效")

    @classmethod
    def for_turn(
        cls, session_id: UUID, context_id: UUID | None, application_id: UUID | None,
    ) -> MemoryScope:
        """仅无绑定的轮次使用普通会话范围。绑定无法解析时只允许个人偏好。"""
        if context_id is None:
            return cls("session", session_id)
        if application_id is not None:
            return cls("application", application_id)
        return USER_SCOPE


USER_SCOPE = MemoryScope("user")
UNASSIGNED_SCOPE = MemoryScope("unassigned")
