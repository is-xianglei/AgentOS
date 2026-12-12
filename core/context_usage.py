"""主 Agent 单次模型调用的上下文窗口快照。"""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

type ContextCapacitySource = Literal[
    "endpoint_config", "endpoint_metadata", "official_api", "official_docs"
]
type ContextPhase = Literal["assembling", "generating", "tool_running", "completed"]


class ContextCategory(StrEnum):
    SYSTEM_PROMPT = "system_prompt"
    TOOLS = "tools"
    SKILLS = "skills"
    MCP = "mcp"
    CONVERSATION = "conversation"
    MEMORY = "memory"


type ContextBreakdown = tuple[tuple[ContextCategory, int], ...]


@dataclass(frozen=True)
class ContextCapacity:
    tokens: int
    source: ContextCapacitySource


@dataclass(frozen=True)
class ContextMeasurement:
    """计数接口或模型元数据提供的一部分快照，可独立于生成流完成。"""

    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    input_is_estimated: bool = True
    input_breakdown: ContextBreakdown | None = None


@dataclass(frozen=True)
class ContextWindow:
    model_id: str
    phase: ContextPhase
    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens_so_far: int | None = None
    is_estimated: bool = True
    input_breakdown: ContextBreakdown | None = None
    local_input_breakdown: ContextBreakdown | None = None

    def _input_categories(self, input_tokens: int) -> dict[ContextCategory, int] | None:
        """优先使用可与本次输入总量对齐的供应商探针分项。"""
        if self.input_breakdown is not None:
            measured = dict(self.input_breakdown)
            if sum(measured.values()) <= input_tokens:
                return measured

        if self.local_input_breakdown is None:
            return None
        estimated = dict(self.local_input_breakdown)
        estimated_total = sum(estimated.values())
        if estimated_total <= input_tokens:
            return estimated
        return {key: tokens * input_tokens // estimated_total for key, tokens in estimated.items()}

    def to_dict(self, updated_at: datetime) -> dict[str, Any]:
        """以已知输入和输出加总，分项保留估算标记。"""
        total = None
        categories = []
        if self.input_tokens is not None:
            total = self.input_tokens + (self.output_tokens_so_far or 0)
            breakdown = self._input_categories(self.input_tokens)
            if breakdown is not None:
                # 将未归类输入、取整余量及本次输出都归入对话。
                conversation = breakdown.get(ContextCategory.CONVERSATION, 0)
                breakdown[ContextCategory.CONVERSATION] = conversation + total - sum(
                    breakdown.values()
                )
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
