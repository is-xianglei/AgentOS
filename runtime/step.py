"""Agent 单步执行原语。

AgentStep 只负责一次模型调用：把角色组装好的 Context 交给 LLM，消费
TurnEventAssembler 产出的对外事件，并把终局结果转换成可持久化的中立
assistant blocks。ReAct 是否继续、工具如何执行、数据库如何提交由上层负责。
"""

from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import AsyncExitStack
from dataclasses import replace
from typing import Any

from core.context_usage import ContextCapacity, ContextWindow
from harness.app.loop import StepResult
from harness.app.ports import ModelClient, ModelSettings
from harness.domain.context import Context, estimate_context_input
from harness.domain.messages import AssistantMessage
from runtime.stream_assembler import TurnEventAssembler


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
    ) -> None:
        self._llm = llm
        self._assembler = assembler
        self._emit = emit
        self._report_context_usage = report_context_usage
        self._context_length = context_length

    async def run(self, context: Context[None], settings: ModelSettings) -> StepResult:
        """执行一次 LLM 流并返回终局结果。

        ``emit`` 由调用方提供，因此 AgentStep 不依赖具体的 StreamBus；主 Agent、
        子代理和 Workflow 可以共享同一实现，同时保留各自的事件归属和生命周期。
        """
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
