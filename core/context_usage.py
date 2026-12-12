"""主 Agent 单次模型调用的上下文窗口快照。"""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal


class ContextCategory(StrEnum):
    SYSTEM_PROMPT = "system_prompt"
    TOOLS = "tools"
    SKILLS = "skills"
    MCP = "mcp"
    CONVERSATION = "conversation"
    MEMORY = "memory"


@dataclass(frozen=True)
class ContextCapacity:
    tokens: int
    source: Literal["endpoint_config", "endpoint_metadata", "official_api", "official_docs"]


@dataclass(frozen=True)
class ContextMeasurement:
    """计数接口或模型元数据提供的一部分快照，可独立于生成流完成。"""

    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    input_is_estimated: bool = True
    input_breakdown: tuple[tuple[ContextCategory, int], ...] | None = None


@dataclass(frozen=True)
class ContextWindow:
    model_id: str
    phase: Literal["assembling", "generating", "tool_running", "completed"]
    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens_so_far: int | None = None
    is_estimated: bool = True
    input_breakdown: tuple[tuple[ContextCategory, int], ...] | None = None

    def to_dict(self, updated_at: datetime) -> dict[str, Any]:
        """以已知输入和输出加总，分项保留估算标记。"""
        total = self.input_tokens
        if total is not None:
            total += self.output_tokens_so_far or 0

        categories = []
        if total is not None and self.input_breakdown is not None:
            breakdown = dict(self.input_breakdown)
            conversation = total - sum(breakdown.values())
            # 基线估算与实际用量可能因模型格式不同而不一致，不发布无法平衡的分项。
            if conversation >= (self.output_tokens_so_far or 0):
                breakdown[ContextCategory.CONVERSATION] = conversation
                for category in ContextCategory:
                    categories.append({
                        "key": category.value,
                        "tokens": breakdown.get(category, 0),
                        "is_estimated": True,
                    })
        return {
            "model_id": self.model_id,
            "capacity_tokens": self.capacity.tokens if self.capacity else None,
            "capacity_source": self.capacity.source if self.capacity else None,
            "input_tokens": self.input_tokens,
            "output_tokens_so_far": self.output_tokens_so_far,
            "total_tokens": total,
            "is_estimated": self.is_estimated,
            "phase": self.phase,
            "categories": categories,
            "updated_at": updated_at.isoformat(),
        }
