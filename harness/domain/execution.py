"""会话默认执行对象和单次发言的执行选择。"""

from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

from core.errors import AgentException

type ExecutionKind = Literal["agent", "team", "workflow"]


@dataclass(frozen=True)
class ExecutionTarget:
    """唯一执行对象。系统默认主 Agent 用 None 表示。"""

    type: ExecutionKind
    id: UUID

    @classmethod
    def from_ids(
        cls,
        agent_id: UUID | None,
        workflow_id: UUID | None,
        team_definition_id: UUID | None,
    ) -> ExecutionTarget | None:
        if agent_id is not None and workflow_id is not None:
            raise AgentException.message("同一次请求不能同时指定Agent和Workflow", status_code=400)
        if team_definition_id is not None:
            if agent_id is not None or workflow_id is not None:
                raise AgentException.message(
                    "同一次请求不能同时指定Team和Agent或Workflow", status_code=400
                )
            return cls("team", team_definition_id)
        if workflow_id is not None:
            return cls("workflow", workflow_id)
        if agent_id is not None:
            return cls("agent", agent_id)
        return None

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> ExecutionTarget | None:
        if data is None:
            return None
        kind = data.get("type")
        if kind not in ("agent", "team", "workflow"):
            raise AgentException.message("执行对象类型无效", status_code=409)
        try:
            return cls(kind, UUID(str(data["id"])))
        except (KeyError, ValueError) as exc:
            raise AgentException.message("执行对象 ID 无效", status_code=409) from exc

    def to_dict(self) -> dict[str, str]:
        return {"type": self.type, "id": str(self.id)}


@dataclass(frozen=True)
class ExecutionRouting:
    """会话默认值与本次实际执行对象独立，@ 只指定当前发言的执行对象。"""

    default: ExecutionTarget | None
    target: ExecutionTarget | None
    explicit_default: bool = False
    mentioned: bool = False
    legacy: bool = False

    @property
    def temporary(self) -> bool:
        return self.target != self.default

    def snapshot(self) -> dict[str, Any] | None:
        """保留实际执行对象和用户的显式选择，供队列隔离及重复提交比对。"""
        data: dict[str, Any] = self.target.to_dict() if self.target else {}
        if self.temporary:
            data["temporary"] = True
        if self.mentioned:
            data["mentioned"] = True
        if self.explicit_default:
            data["default"] = self.default.to_dict() if self.default else None
        if self.legacy:
            data["legacy"] = True
        return data or None

    def matches_input(self, stored: dict[str, Any] | None) -> bool:
        """隐式沿用默认值的请求重试时，默认对象可能已经变更，仍跟随原任务。"""
        saved = stored or {}
        if self.mentioned != bool(saved.get("mentioned")):
            return False
        if self.explicit_default != ("default" in saved):
            return False
        if self.explicit_default and ExecutionTarget.from_dict(saved["default"]) != self.default:
            return False
        if self.mentioned or self.legacy or saved.get("legacy"):
            return self.target == ExecutionTarget.from_dict(stored)
        return True
