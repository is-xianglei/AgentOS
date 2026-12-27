"""一次生成的用量拆分。未知项保持为空，不复用窗口展示时的补零结果。"""

from dataclasses import dataclass


@dataclass(frozen=True, kw_only=True)
class UsageCounts:
    input_tokens: int | None
    uncached_input_tokens: int | None
    cache_read_tokens: int | None
    cache_creation_tokens: int | None
    output_tokens: int | None
    reasoning_tokens: int | None
    reported_total_tokens: int | None
    total_tokens: int | None

    @classmethod
    def from_counts(
        cls,
        *,
        input_count: int | None,
        includes_cache: bool,
        cache_read: int | None,
        cache_creation: int | None,
        output: int | None,
        reasoning: int | None,
        reported_total: int | None,
    ) -> UsageCounts:
        """含缓存的输入只做拆分，独立计费的输入分项只相加一次。"""
        if includes_cache:
            total_input = input_count
            uncached = None
            if total_input is not None:
                if cache_read is not None and cache_read > total_input:
                    cache_read = None
                if cache_creation is not None and cache_creation > total_input:
                    cache_creation = None
                elif cache_read is not None:
                    # 未另列缓存写入的协议只区分读取和普通输入。
                    remainder = total_input - cache_read - (cache_creation or 0)
                    if remainder >= 0:
                        uncached = remainder
        else:
            uncached = input_count
            total_input = None
            if uncached is not None and cache_read is not None and cache_creation is not None:
                total_input = uncached + cache_read + cache_creation

        if output is not None and reasoning is not None and reasoning > output:
            reasoning = None
        total: int | None
        if total_input is not None and output is not None:
            total = total_input + output
        elif reported_total is not None:
            total = reported_total
        else:
            parts: tuple[int | None, ...] = (uncached, cache_read, cache_creation)
            if total_input is not None:
                parts = (total_input,)
            known = [value for value in (*parts, output) if value is not None]
            total = sum(known) if known else None

        return cls(
            input_tokens=total_input,
            uncached_input_tokens=uncached,
            cache_read_tokens=cache_read,
            cache_creation_tokens=cache_creation,
            output_tokens=output,
            reasoning_tokens=reasoning,
            reported_total_tokens=reported_total,
            total_tokens=total,
        )
