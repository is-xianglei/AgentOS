"""生成一次助手消息所需的模型调用与流式事件整理。"""

import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import Any
from uuid import UUID

from core.context_usage import ContextCapacity, ContextWindow
from core.event_bus import RunBus
from harness.app.loop import StepResult
from harness.app.ports import (
    Effort,
    ModelClient,
    ModelOutputLimitError,
    ModelSettings,
    ModelToolArgumentsError,
)
from harness.domain.context import Context, PromptBlock, estimate_context_input
from harness.domain.messages import AssistantMessage
from harness.domain.prompts.model_retry import INVALID_TOOL_ARGUMENTS, OUTPUT_LIMIT_RETRY
from runtime.stream_assembler import TurnEventAssembler

logger = logging.getLogger(__name__)


class AgentStep:
    """跨主 Agent、SubAgent、teammate、Workflow 节点复用的单步执行器，满足循环骨架的 ModelStep 端口。"""

    def __init__(
        self,
        llm: ModelClient,
        assembler: TurnEventAssembler,
        emit: Callable[[Any], Awaitable[None]],
        *,
        report_context_usage: bool = False,
        context_length: int | None = None,
        retry_bus: RunBus | None = None,
        turn_id: UUID | None = None,
    ) -> None:
        self._llm = llm
        self._assembler = assembler
        self._emit = emit
        self._report_context_usage = report_context_usage
        self._context_length = context_length
        self._retry_bus = retry_bus
        self._turn_id = turn_id

    async def run(self, context: Context[None], settings: ModelSettings) -> StepResult:
        """主 Agent 能撤回失败的模型输出，并对无效工具参数重新生成一次。"""
        bus = self._retry_bus
        watermark = await bus.model_attempt_watermark() if bus is not None else None
        attempt = 1
        while True:
            try:
                return await self._generate(context, settings)
            except ModelOutputLimitError as exc:
                logger.warning(
                    "模型输出达到上限，准备重新生成工具调用",
                    extra={
                        "turn_id": self._turn_id,
                        "provider": self._llm.provider,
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
                settings = replace(settings, effort=Effort.FAST)
                attempt += 1
            except ModelToolArgumentsError as exc:
                logger.warning(
                    "模型返回的工具参数无法解析",
                    extra={
                        "turn_id": self._turn_id,
                        "provider": self._llm.provider,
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
                attempt += 1

    async def _generate(self, context: Context[None], settings: ModelSettings) -> StepResult:
        window = None
        if self._report_context_usage and settings.model_id:
            capacity = None
            if self._context_length is not None and self._context_length > 0:
                capacity = ContextCapacity(self._context_length, "endpoint_config")
            settings = replace(
                settings,
                report_context_usage=True,
                context_length=capacity.tokens if capacity is not None else None,
            )
            breakdown, _ = estimate_context_input(context)
            window = ContextWindow(
                model_id=settings.model_id,
                phase="assembling",
                capacity=capacity,
                local_input_breakdown=breakdown,
            )
        stream = self._llm.stream(context, settings)
        async with AsyncExitStack() as stack:
            if isinstance(stream, AsyncGenerator):
                stack.push_async_callback(stream.aclose)
            async for event in self._assembler.consume(
                stream,
                context_window=window,
                provider=self._llm.provider if window is not None else None,
            ):
                await self._emit(event)
        result = self._assembler.last_result
        return StepResult(
            llm_result=result,
            assistant_blocks=AssistantMessage.from_turn(
                result.text,
                result.tool_calls,
                result.thinking,
            ).to_content(),
        )
