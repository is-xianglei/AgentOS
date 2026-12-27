"""主 Agent 单次模型调用的上下文预算、测量与窗口快照。"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

type ContextCapacitySource = Literal["official_api", "endpoint_metadata"]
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


def compact_threshold(capacity: ContextCapacity | None) -> int:
    """容量未知时沿用保守的触发值，不能将它用作窗口容量或输出上限。"""
    if capacity is None:
        return 50_000
    return max(1, capacity.tokens * 3 // 4)


def restore_context_window(window: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """恢复历史用量时只信任模型元数据，旧配置和静态规格不能决定窗口或压缩阈值。"""
    if not isinstance(window, Mapping):
        return None
    source = window.get("capacity_source")
    tokens = window.get("capacity_tokens")
    capacity = None
    if source in ("official_api", "endpoint_metadata") and type(tokens) is int and tokens > 0:
        capacity = ContextCapacity(tokens, source)
    return {
        **window,
        "capacity_tokens": capacity.tokens if capacity else None,
        "capacity_source": capacity.source if capacity else None,
        "compact_threshold_tokens": compact_threshold(capacity),
    }


@dataclass(frozen=True)
class ContextMeasurement:
    """计数接口或模型元数据提供的一部分快照，可独立于生成流完成。"""

    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    input_is_estimated: bool = True


@dataclass(frozen=True)
class ContextBudget:
    """只对本次完整输入有效。图片无法计数时，文本估算仍可用于提前发现超限。"""

    capacity: ContextCapacity | None
    breakdown: ContextBreakdown
    has_images: bool = False
    measured_input_tokens: int | None = None
    count_attempted: bool = False
    capacity_checked: bool = True

    @property
    def input_tokens(self) -> int:
        if self.measured_input_tokens is not None:
            return self.measured_input_tokens
        return sum(tokens for _, tokens in self.breakdown)

    @property
    def exhausted(self) -> bool:
        """已知容量不足以再生成一个 token 时，不能发出这次请求。"""
        return self.capacity is not None and self.input_tokens >= self.capacity.tokens

    def window(self, model_id: str, phase: ContextPhase) -> ContextWindow:
        """无图片计数时隐藏不完整的总量。压缩预览始终标注估算。"""
        tokens: int | None = self.input_tokens
        if self.has_images and self.measured_input_tokens is None:
            tokens = None
        return ContextWindow(
            model_id=model_id,
            phase=phase,
            capacity=self.capacity,
            input_tokens=tokens,
            output_tokens_so_far=0,
            is_estimated=phase == "completed" or self.measured_input_tokens is None,
            local_input_breakdown=self.breakdown,
        )


@dataclass(frozen=True)
class ContextWindow:
    model_id: str
    phase: ContextPhase
    capacity: ContextCapacity | None = None
    input_tokens: int | None = None
    output_tokens_so_far: int | None = None
    is_estimated: bool = True
    local_input_breakdown: ContextBreakdown | None = None

    def _categories(self, total: int) -> list[dict[str, Any]]:
        """按同一次调用的本地分项分配输入，未归类输入、取整余量及输出都归入对话。"""
        if self.local_input_breakdown is None or self.input_tokens is None:
            return []
        breakdown = dict(self.local_input_breakdown)
        estimated = sum(breakdown.values())
        if estimated > self.input_tokens:
            for key, tokens in breakdown.items():
                breakdown[key] = tokens * self.input_tokens // estimated
        conversation = breakdown.get(ContextCategory.CONVERSATION, 0)
        breakdown[ContextCategory.CONVERSATION] = conversation + total - sum(breakdown.values())
        return [
            {"key": key.value, "tokens": breakdown.get(key, 0), "is_estimated": True}
            for key in ContextCategory
        ]

    def to_dict(self, updated_at: datetime) -> dict[str, Any]:
        """输入未知时不把仅有的输出当作总量。"""
        total = None
        if self.input_tokens is not None:
            total = self.input_tokens + (self.output_tokens_so_far or 0)
        return {
            "model_id": self.model_id,
            "capacity_tokens": self.capacity.tokens if self.capacity else None,
            "capacity_source": self.capacity.source if self.capacity else None,
            "compact_threshold_tokens": compact_threshold(self.capacity),
            "input_tokens": self.input_tokens,
            "output_tokens_so_far": self.output_tokens_so_far,
            "total_tokens": total,
            "is_estimated": self.is_estimated,
            "phase": self.phase,
            "categories": self._categories(total) if total is not None else [],
            "updated_at": updated_at.isoformat(),
        }
