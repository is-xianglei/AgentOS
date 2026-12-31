"""生成一次助手消息所需的模型调用与流式事件整理。"""

import logging
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import Any
from uuid import UUID, uuid7

from core.context_usage import ContextWindow
from core.errors import AgentException
from core.event_bus import RunBus
from core.events import BlockType
from harness.app.context_budget import assess_context, fit_output
from harness.app.loop import StepResult
from harness.app.ports import (
    Effort,
    ModelClient,
    ModelEventKind,
    ModelOutputLimitError,
    ModelSettings,
    ModelStreamEvent,
    ModelToolArgumentsError,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.context import Context, PromptBlock
from harness.domain.messages import AssistantMessage
from harness.domain.output_guard import InvalidToolOutput, ToolMarkupGuard
from harness.domain.prompts.model_retry import INVALID_TOOL_ARGUMENTS, OUTPUT_LIMIT_RETRY
from runtime.stream_assembler import TurnEventAssembler

logger = logging.getLogger(__name__)


async def _replay(events: list[ModelStreamEvent]) -> AsyncGenerator[ModelStreamEvent]:
    for event in events:
        yield event


async def _guard_output(
    stream: AsyncIterator[ModelStreamEvent], *, allow_tools: bool,
) -> AsyncGenerator[ModelStreamEvent]:
    """可疑片段在检查通过前不送入 SSE。终局文本与增量可能不同，必须各自检查。"""
    guard = ToolMarkupGuard()
    pending: list[ModelStreamEvent] = []
    async for event in stream:
        if event.kind is ModelEventKind.TEXT_DELTA:
            guard.feed(event.text)
        if event.kind is ModelEventKind.TURN_RESULT and event.result is not None:
            guard.feed("", final=True)
            ToolMarkupGuard().feed(event.result.text, final=True)
        if not allow_tools and (
            event.kind is ModelEventKind.TOOL_USE or (event.result and event.result.tool_calls)
        ):
            raise InvalidToolOutput("禁用工具的收尾请求返回了工具调用，已停止发布")
        if guard.pending:
            pending.append(event)
            continue
        for item in pending:
            yield item
        pending.clear()
        yield event


def _step_result(result: ModelTurnResult) -> StepResult:
    message = AssistantMessage.from_turn(result.text, result.tool_calls, result.thinking)
    return StepResult(llm_result=result, assistant_blocks=message.to_content())


class AgentStep:
    """主 Agent、子代理、队友和 Workflow 共用的单步执行器，实现 ModelStep 端口。"""

    def __init__(
        self,
        llm: ModelClient | ResolvedModel,
        assembler: TurnEventAssembler,
        emit: Callable[[Any], Awaitable[None]],
        *,
        report_context_usage: bool = False,
        retry_bus: RunBus | None = None,
        turn_id: UUID | None = None,
        guard_tool_markup: bool = False,
    ) -> None:
        if isinstance(llm, ResolvedModel):
            self._model = llm
        else:
            self._model = ResolvedModel.from_client(llm)
        self._assembler = assembler
        self._emit = emit
        self._report_context_usage = report_context_usage
        self._retry_bus = retry_bus
        self._turn_id = turn_id
        self._guard_tool_markup = guard_tool_markup
        self.defer_answer: bool = False
        self._pending_answer: tuple[list[ModelStreamEvent], ContextWindow | None] | None = None

    async def run(self, context: Context[None], settings: ModelSettings) -> StepResult:
        """主 Agent 能撤回失败的模型输出，并对无效工具参数重新生成一次。"""
        bus = self._retry_bus
        watermark = await bus.model_attempt_watermark() if bus is not None else None
        attempt = 1
        # 每一轮工具循环独立计量，只有本轮内的显式纠错才共享逻辑调用 ID。
        usage = settings.usage
        logical_call_id = uuid7() if usage is not None else None
        while True:
            if usage is not None:
                attempt_usage = replace(usage, logical_call_id=logical_call_id, attempt_no=attempt)
                settings = replace(settings, usage=attempt_usage)
            try:
                return await self._generate(context, settings)
            except InvalidToolOutput as exc:
                if bus is not None and watermark is not None and not self.defer_answer:
                    await bus.discard_model_attempt(watermark)
                raise AgentException.message(str(exc)) from exc
            except ModelOutputLimitError as exc:
                logger.warning(
                    "模型输出达到上限，准备重新生成工具调用",
                    extra={
                        "turn_id": self._turn_id,
                        "provider": self._model.client.provider,
                        "model": settings.model_id,
                        "tool_name": exc.tool_name,
                        "tool_call_id": exc.tool_call_id,
                        "arguments_source": exc.arguments_source,
                        "argument_type": exc.argument_type,
                        "argument_length": exc.argument_length,
                        "status": exc.status,
                        "reason": exc.reason,
                        "attempt": attempt,
                    },
                )
                if bus is None or watermark is None:
                    raise
                if not self.defer_answer:
                    await bus.discard_model_attempt(watermark)
                if attempt == 2:
                    raise
                instruction = context.instruction
                if isinstance(instruction, tuple):
                    instruction = (*instruction, PromptBlock(OUTPUT_LIMIT_RETRY))
                elif instruction:
                    instruction = f"{instruction}\n\n{OUTPUT_LIMIT_RETRY}"
                else:
                    instruction = OUTPUT_LIMIT_RETRY
                context = replace(context, instruction=instruction)
                settings = replace(settings, effort=Effort.FAST, budget=None)
                attempt += 1
            except ModelToolArgumentsError as exc:
                logger.warning(
                    "模型返回的工具参数无法解析",
                    extra={
                        "turn_id": self._turn_id,
                        "provider": self._model.client.provider,
                        "model": settings.model_id,
                        "tool_name": exc.tool_name,
                        "tool_call_id": exc.tool_call_id,
                        "arguments_source": exc.arguments_source,
                        "argument_length": exc.argument_length,
                        "argument_type": exc.argument_type,
                        "error_position": exc.error_position,
                        "attempt": attempt,
                    },
                )
                if bus is None or watermark is None:
                    raise
                if not self.defer_answer:
                    await bus.discard_model_attempt(watermark)
                if attempt == 2:
                    raise
                instruction = context.instruction
                if isinstance(instruction, tuple):
                    instruction = (*instruction, PromptBlock(INVALID_TOOL_ARGUMENTS))
                elif instruction:
                    instruction = f"{instruction}\n\n{INVALID_TOOL_ARGUMENTS}"
                else:
                    instruction = INVALID_TOOL_ARGUMENTS
                context = replace(context, instruction=instruction)
                settings = replace(settings, budget=None)
                attempt += 1

    async def _generate(self, context: Context[None], settings: ModelSettings) -> StepResult:
        window = None
        if self._report_context_usage and settings.model_id:
            budget = settings.budget
            if budget is None:
                # 纠错重试修改了指令或思考档位，必须对新请求重新计数、限制输出。
                budget = await assess_context(context, self._model, settings)
            settings = fit_output(settings, budget)
            settings = replace(settings, report_context_usage=True)
            window = budget.window(settings.model_id, "assembling")
        stream = self._model.client.stream(context, settings)
        async with AsyncExitStack() as stack:
            if isinstance(stream, AsyncGenerator):
                stack.push_async_callback(stream.aclose)
            if self._guard_tool_markup:
                stream = _guard_output(stream, allow_tools=bool(context.tools))
            if self.defer_answer:
                # 只有终局才知道是否带工具。装配前暂存，过期候选和失败重试均不消耗块编号或水位。
                events = [event async for event in stream]
                if not events or events[-1].kind is not ModelEventKind.TURN_RESULT:
                    raise AgentException.message("LLM 流未产出终局结果")
                result = events[-1].result
                if result is None:
                    raise AgentException.message("LLM 流的 TURN_RESULT 事件缺少终局结果")
                if not context.tools and (
                    result.tool_calls or any(e.kind is ModelEventKind.TOOL_USE for e in events)
                ):
                    raise AgentException.message("禁用工具的收尾请求返回了工具调用，已停止发布")
                if not result.tool_calls:
                    self._pending_answer = events, window
                    return _step_result(result)
                stream = _replay(events)
            await self._publish(stream, window)
        return _step_result(self._assembler.last_result)

    def discard_answer(self) -> None:
        """收到新材料或需要续跑时，候选不进入事件流和会话历史。"""
        assert self._pending_answer is not None
        self._pending_answer = None

    async def publish_answer(self, *, replacement: str | None = None) -> StepResult:
        """仅发布已核实的答复，返回同一份内容供落库。保留原调用用量和停止原因。"""
        assert self._pending_answer is not None
        events, window = self._pending_answer
        self._pending_answer = None
        result = events[-1].result
        assert result is not None
        streamed = "".join(e.text for e in events if e.kind is ModelEventKind.TEXT_DELTA)
        if replacement is not None or streamed != result.text:
            # 阻塞时连同原推理一起丢弃。仅在终局返回正文的端点也要让 SSE 和历史一致。
            if replacement is not None:
                result = replace(result, text=replacement, thinking=[])
            events = [e for e in events if e.kind is ModelEventKind.CONTEXT_MEASUREMENT]
            events += [
                ModelStreamEvent(
                    ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
                ),
                ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=result.text),
                ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0),
                ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result),
            ]
        await self._publish(_replay(events), window)
        return _step_result(self._assembler.last_result)

    async def _publish(
        self, stream: AsyncIterator[ModelStreamEvent], window: ContextWindow | None,
    ) -> None:
        async for event in self._assembler.consume(
            stream,
            context_window=window,
            provider=self._model.client.provider if window is not None else None,
        ):
            await self._emit(event)
