"""把 provider 中立流事件装配成对外协议 StreamEvent 的装配器。"""

import json
import logging
import time
from collections.abc import AsyncIterator, Callable, Iterable
from dataclasses import replace
from typing import Any
from uuid import UUID

from core.context_usage import ContextPhase, ContextWindow
from core.errors import AgentException
from core.events import Attribution, StreamEvent
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult

logger = logging.getLogger(__name__)

# tool_calls.tool_use_id 的列宽；改写出的 ID 不超过它。
TOOL_USE_ID_MAX_LENGTH = 128
# 增量按字节累积，避免每个 delta 都触发事件持久化或从头扫描全文。
_USAGE_INTERVAL_SECONDS = 0.25


def _complete_window(
    window: ContextWindow,
    result: ModelTurnResult,
    provider: str | None,
    output_bytes: int,
) -> ContextWindow:
    """终局按字段校准，供应商只返回一项时继续保留另一项的估算。"""
    usage = result.usage
    phase: ContextPhase = "tool_running" if result.tool_calls else "completed"
    input_tokens = usage.context_input_tokens(provider) if usage is not None else None
    output_tokens = usage.output_tokens if usage is not None and usage.output_tokens_known else None
    # 兼容端点可能把缺失的用量填成零。确有生成内容时应保留估计，空回复仍允许零输出。
    if output_tokens == 0 and (
        output_bytes
        or result.text
        or result.tool_calls
        or any(block.text for block in result.thinking)
    ):
        output_tokens = None
    precise = input_tokens is not None and output_tokens is not None
    if input_tokens is None:
        input_tokens = window.input_tokens
    if output_tokens is None:
        # 终局可能包含没有 delta 的文本或工具参数。起始 usage 与增量有重叠，取大值。
        final_bytes = len(result.text.encode())
        final_bytes += sum(len(block.text.encode()) for block in result.thinking)
        final_bytes = max(output_bytes, final_bytes)
        for call in result.tool_calls:
            text = json.dumps(call.to_dict(), ensure_ascii=False, separators=(",", ":"))
            final_bytes += len(text.encode())
        output_tokens = max((final_bytes + 3) // 4, window.output_tokens_so_far or 0)
    return replace(
        window,
        phase=phase,
        input_tokens=input_tokens,
        output_tokens_so_far=output_tokens,
        is_estimated=not precise,
    )


class ToolUseIds:
    """一次运行里已经用过的 tool_use ID：模型给出重复的 ID 时改写成本运行内唯一的。

    账本键 (run_id, caller_key, tool_use_id) 要求同一发起方在同一运行的多轮调用之间 ID 不重复
    ；部分 OpenAI 兼容网关每次响应都从 call_0 编号，测试替身也常复用
    固定 ID，所以不能只靠网关。改写在事件发出之前完成，事件流、落库消息与工具结果用的是同一个 ID。
    """

    def __init__(self) -> None:
        self._used: set[str] = set()

    def reserve(self, ids: Iterable[str]) -> None:
        """登记本运行此前已经落库的 ID（续跑、恢复时从历史读出）。"""
        self._used.update(ids)

    def claim(self, tool_use_id: str) -> str:
        """登记一个模型给出的 ID，返回本运行内唯一的 ID（没有重复时原样返回）。"""
        if tool_use_id not in self._used:
            self._used.add(tool_use_id)
            return tool_use_id
        base = tool_use_id[: TOOL_USE_ID_MAX_LENGTH - 8]
        suffix = 1
        while f"{base}_{suffix}" in self._used:
            suffix += 1
        unique = f"{base}_{suffix}"
        self._used.add(unique)
        logger.warning(
            "模型给出了本运行内重复的工具调用 ID，已改写，原 ID=%s 新 ID=%s",
            tool_use_id,
            unique,
        )
        return unique


class TurnEventAssembler:
    """把 provider 中立事件装配成对外协议 StreamEvent,每个事件带上构造时给的归属。

    一个产出者的一次执行一个实例(主线每次执行新建一个,子运行每次 run 建一个),跨其中多次 stream()
    调用存活——这是它存在的唯一理由:block index 需在这个范围内递增。

    block index 语义(AgentOS 块级协议的唯一定义处):
    - index 由本装配器统一分配,从 0 单调递增、在本装配器内唯一;消费方按 (segment, index)(主线,
      每次执行先发 turn_start 让 segment 加 1)或 (sub_run_id, index)(子运行)定位块。
      不透传任何 provider 的原始 index。
    - provider 事件里的 block_ref 仅是单次 stream() 调用内的局部序号,
      由本装配器映射为全局 index,消费方永远看不到 block_ref。

    块边界语义:
    - block_start / block_stop 严格成对,消费方规则统一为「见 block_stop 即收尾」。
    - tool_use 块也成对:TOOL_USE 事件产出后由本装配器补发 block_stop,
      前端无需为 tool_use 写特例。

    turn_start / turn_end / tool_result / interaction_request / error 仍由
    runtime 自己 emit,装配器只负责「LLM 一次调用产出的内容块」这一段。
    """

    def __init__(
        self,
        origin: Attribution,
        session_id: UUID,
        *,
        turn_id: UUID | None,
        source_of: Callable[[str], str | None] | None = None,
    ) -> None:
        self._origin = origin
        self._session_id = session_id
        # 仅供日志串链:设为必填关键字参数,避免新增调用点静默漏传导致链路断点。
        self._turn_id = turn_id
        # 按工具名查来源(MCP 工具为 "mcp:{server_key}"),写进 tool_use 的 ToolInfo.source;
        # 不传或内置工具查出 None 时事件不变。
        self._source_of = source_of
        # 跨 consume 调用累加的游标,保证 index 在本装配器内连号。
        self._next_index = 0
        # 本运行已用过的 tool_use ID,跨 consume 调用累加,重复的在发出事件前改写。
        self.tool_ids = ToolUseIds()
        # 单次 consume 内按 TOOL_USE 事件顺序记下的 (模型给的 ID, 实际 ID),终局结果据此对齐。
        self._renamed: list[tuple[str, str]] = []
        # 单次 consume 的调用内状态，进入 consume 时重置。
        self._ref_to_index: dict[int, int] = {}
        self._open: set[int] = set()
        self._last_result: ModelTurnResult | None = None
        self.last_context_window: dict[str, Any] | None = None

    @property
    def last_result(self) -> ModelTurnResult:
        """最近一次 consume 收到的终局结果;尚未消费任何流时抛错。

        返回空结果会被 runtime 读成「无 tool_calls」导致 ReAct 静默截断,故必须抛。
        """
        if self._last_result is None:
            raise AgentException.message("尚未消费任何 LLM 流,无终局结果可读")
        return self._last_result

    async def consume(
        self,
        stream: AsyncIterator[ModelStreamEvent],
        *,
        context_window: ContextWindow | None = None,
        provider: str | None = None,
    ) -> AsyncIterator[StreamEvent]:
        """消费一次 stream() 调用的完整中立事件流,产出协议事件。

        包住整个流而非逐事件 stamp:装配器需要「一次调用」的边界才能把
        block_ref 映射到全局 index,一次 consume 天然就是这个边界。
        流中途抛异常时不吞、不补 block_stop(中断态补收尾会让前端误判块完整),
        原样向上抛,转 error 事件是 runtime 外层的既有职责。
        """
        self._ref_to_index = {}
        self._open = set()
        self._last_result = None
        self.last_context_window = None
        self._renamed = []
        # TTFT 观测:起点与标志位都是单次 consume 的局部变量,不挂 self,
        # 避免污染装配器唯一的跨调用状态(块 index)。
        stream_started_at = time.perf_counter()
        first_delta_logged = False
        output_bytes = 0
        last_usage_time = stream_started_at
        input_estimated = context_window is None or context_window.is_estimated

        if context_window is not None:
            yield StreamEvent.context_usage(self._session_id, context_window)
        async for event in stream:
            if event.kind is ModelEventKind.CONTEXT_MEASUREMENT:
                measured = event.context_measurement
                if context_window is not None and measured is not None:
                    updated = context_window
                    if measured.capacity is not None and updated.capacity is None:
                        updated = replace(updated, capacity=measured.capacity)
                    if measured.input_tokens is not None:
                        input_estimated = measured.input_is_estimated
                        updated = replace(
                            updated, input_tokens=measured.input_tokens, phase="generating",
                        )
                    if measured.output_tokens is not None:
                        updated = replace(
                            updated,
                            output_tokens_so_far=max(
                                measured.output_tokens, updated.output_tokens_so_far or 0,
                            ),
                        )
                    updated = replace(updated, is_estimated=input_estimated or output_bytes > 0)
                    if updated != context_window:
                        context_window = updated
                        yield StreamEvent.context_usage(self._session_id, context_window)
                continue
            if (
                context_window is not None
                and context_window.phase == "assembling"
                and event.kind is not ModelEventKind.TURN_RESULT
            ):
                context_window = replace(context_window, phase="generating")
                yield StreamEvent.context_usage(self._session_id, context_window)
            delta = event.kind in {ModelEventKind.TEXT_DELTA, ModelEventKind.THINKING_DELTA}
            if context_window is not None and delta:
                output_bytes += len(event.text.encode())
                now = time.perf_counter()
                if now - last_usage_time >= _USAGE_INTERVAL_SECONDS:
                    last_usage_time = now
                    tokens = (output_bytes + 3) // 4
                    if tokens > (context_window.output_tokens_so_far or 0):
                        context_window = replace(
                            context_window, output_tokens_so_far=tokens, is_estimated=True,
                        )
                        yield StreamEvent.context_usage(self._session_id, context_window)
            if not first_delta_logged and delta:
                first_delta_logged = True
                # 只记首个增量的 TTFT;delta 为高频事件,后续不再计时、不打日志。
                logger.info(
                    "LLM 流首个 token 到达",
                    extra={
                        "session_id": self._session_id,
                        "turn_id": str(self._turn_id) if self._turn_id else None,
                        "ttft_ms": round((time.perf_counter() - stream_started_at) * 1000, 2),
                    },
                )

            if event.kind is ModelEventKind.BLOCK_START:
                if event.block_ref is None or event.block_type is None:
                    raise AgentException.message(
                        "LLM 流的 BLOCK_START 事件缺少 block_ref 或 block_type",
                        {"provider_block_ref": event.block_ref},
                    )

                index = self._next_index
                self._next_index += 1
                self._ref_to_index[event.block_ref] = index
                self._open.add(index)
                yield StreamEvent.block_start(
                    self._origin, self._session_id, index, event.block_type
                )
                continue

            if event.kind is ModelEventKind.TEXT_DELTA:
                yield StreamEvent.text_delta(
                    self._origin, self._session_id, self._require_index(event), event.text
                )
                continue

            if event.kind is ModelEventKind.THINKING_DELTA:
                yield StreamEvent.thinking_delta(
                    self._origin, self._session_id, self._require_index(event), event.text
                )
                continue

            if event.kind is ModelEventKind.TOOL_USE:
                index = self._require_index(event)
                if event.tool is None:
                    raise AgentException.message(
                        "LLM 流的 TOOL_USE 事件缺少工具信息",
                        {"block_ref": event.block_ref},
                    )
                tool = event.tool
                unique_id = self.tool_ids.claim(tool.id)
                self._renamed.append((tool.id, unique_id))
                if unique_id != tool.id:
                    tool = replace(tool, id=unique_id)
                if self._source_of is not None:
                    source = self._source_of(tool.name)
                    if source is not None:
                        tool = replace(tool, source=source)
                yield StreamEvent.tool_use(self._origin, self._session_id, index, tool)
                # provider 不为 tool_use 块发 BLOCK_STOP,这里紧随其后补发,保持块边界成对。
                self._open.discard(index)
                yield StreamEvent.block_stop(self._origin, self._session_id, index)
                continue

            if event.kind is ModelEventKind.BLOCK_STOP:
                closing_index = None
                if event.block_ref is not None:
                    closing_index = self._ref_to_index.get(event.block_ref)

                if closing_index is None:
                    # 关一个从没开过的块不损失信息,不值得炸掉整个 turn;
                    # 但照发会让前端收到 index 对不上的孤儿 stop,故丢弃并留日志。
                    logger.warning(
                        "LLM 流出现无映射的 BLOCK_STOP,已丢弃,block_ref=%s",
                        event.block_ref,
                    )
                    continue
                self._open.discard(closing_index)
                yield StreamEvent.block_stop(self._origin, self._session_id, closing_index)
                continue

            if event.kind is ModelEventKind.TURN_RESULT:
                if event.result is None:
                    raise AgentException.message("LLM 流的 TURN_RESULT 事件缺少终局结果")
                self._last_result = self._align_tool_ids(event.result)
                continue

            # 无静默兜底:未知事件种类说明 provider 实现有错,必须立刻暴露。
            raise AgentException.message(
                "未知的 LLM 流事件种类",
                {"kind": str(event.kind)},
            )

        if self._last_result is None:
            raise AgentException.message("LLM 流未产出终局结果")

        # 内容已完整送达,此时抛错等于丢结果;但静默补齐会掩盖 provider 缺陷,留日志。
        if self._open:
            logger.warning(
                "LLM 流结束仍有未关闭内容块,已补发 block_stop,provider 遗留块数=%d",
                len(self._open),
            )
            for index in sorted(self._open):
                yield StreamEvent.block_stop(self._origin, self._session_id, index)
            self._open.clear()

        if context_window is not None:
            final_window = _complete_window(context_window, self._last_result, provider, output_bytes)
            final_event = StreamEvent.context_usage(self._session_id, final_window)
            # 与 SSE 共享同一次采样及其时间戳，随 assistant 消息在一个事务中保存。
            self.last_context_window = final_event.to_dict()["context_window"]
            yield final_event

    def _align_tool_ids(self, result: ModelTurnResult) -> ModelTurnResult:
        """终局结果里的工具调用按出现顺序对上已发出的 tool_use 事件，ID 与事件一致。

        没有对应事件的调用（provider 只在终局结果里给出）同样登记，保证本运行内唯一。
        """
        pending = list(self._renamed)
        calls = []
        changed = False
        for call in result.tool_calls:
            unique_id: str | None = None
            for position, (original, assigned) in enumerate(pending):
                if original == call.id:
                    unique_id = assigned
                    del pending[position]
                    break
            if unique_id is None:
                unique_id = self.tool_ids.claim(call.id)
            if unique_id != call.id:
                call = replace(call, id=unique_id)
                changed = True
            calls.append(call)
        if not changed:
            return result
        return replace(result, tool_calls=calls)

    def _require_index(self, event: ModelStreamEvent) -> int:
        """查 block_ref 的全局 index 映射;无映射时抛错(丢弃等于静默丢内容)。"""
        index = None
        if event.block_ref is not None:
            index = self._ref_to_index.get(event.block_ref)

        if index is None:
            raise AgentException.message(
                "LLM 流事件的 block_ref 无对应的已开启内容块",
                {"kind": event.kind.value, "block_ref": event.block_ref},
            )
        return index
