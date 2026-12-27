"""上下文预算、分项估算、收益基线和模型终局的回归测试。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from core.context_usage import ContextBudget, ContextCapacity, ContextCategory, compact_threshold
from core.errors import AgentException
from harness.app.compaction import ContextCompaction
from harness.app.context_budget import assess_context, fit_output
from harness.app.ports import (
    ModelCallError,
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
    ResolvedModel,
)
from harness.domain.context import Context, PromptBlock, ToolSpec, estimate_context_input
from harness.domain.messages import ArtifactReference, ToolResult, UserMessage
from harness.domain.prompts.compaction import COMPRESSED_PREFIX
from harness.domain.roles.compactor import Compactor


def test_history_and_window_share_estimate_without_tool_audit_fields() -> None:
    compactor = Compactor()
    message = ToolResult("tool-1", "Bash", {"script": "x" * 40_000}, "完成")
    history: list[dict[str, Any]] = [{"role": "tool", "content": message.to_content()}]
    cleaned = replace(message, arguments={}, tool_name="other")
    context = Context[None](instruction=None, messages=(cleaned,))
    categories, _ = estimate_context_input(context)
    assert compactor.estimate_tokens(history) == dict(categories)[ContextCategory.CONVERSATION]
    request = compactor.context(history).messages[0]
    assert isinstance(request, UserMessage)
    prompt = request.text
    assert "tool-1" in prompt and "完成" in prompt
    assert "input_args" not in prompt and "tool_name" not in prompt
    assert history[0]["content"]["input_args"] == message.arguments
    english = [{"role": "user", "content": "a" * 4000}]
    chinese = [{"role": "user", "content": "字" * 2000}]
    assert compactor.estimate_tokens(english) < compactor.estimate_tokens(chinese)


def test_micro_compaction_preserves_reference_tools_and_recent_results() -> None:
    history: list[dict[str, Any]] = []
    for index, name in enumerate(["Read", "read_artifact", "Bash", "Bash", "Bash", "Bash"]):
        result = ToolResult(str(index), name, {}, "x" * 12_000)
        history.append({"role": "tool", "content": result.to_content()})
    compressed = Compactor().micro_compact(history)
    assert compressed[:2] == history[:2]
    assert len(compressed[2]["content"]["output"]) < 500
    assert len(history[2]["content"]["output"]) == 12_000
    assert compressed[-3:] == history[-3:]


@pytest.mark.parametrize("measured", [None, 39, 20_000])
def test_categories_remain_nonnegative_and_sum_to_total(measured: int | None) -> None:
    sections = ((ContextCategory.SYSTEM_PROMPT, "系统"), (ContextCategory.SKILLS, "技能"))
    tools = (ToolSpec("Read", "读文件"), ToolSpec("lookup", "搜索", source="mcp:docs"))
    context = Context[None](
        instruction=(PromptBlock("系统\n\n技能", sections=sections),),
        messages=(UserMessage("召回\n\n问题"),),
        recalled_memory="召回",
        tools=tools,
    )
    breakdown, has_images = estimate_context_input(context)
    assert not has_images and all(value > 0 for _, value in breakdown)
    budget = ContextBudget(None, breakdown, measured_input_tokens=measured)
    window = replace(budget.window("model", "generating"), output_tokens_so_far=17)
    wire = window.to_dict(datetime.now(UTC))
    assert wire["capacity_tokens"] is None
    assert wire["compact_threshold_tokens"] == 50_000
    assert sum(item["tokens"] for item in wire["categories"]) == wire["total_tokens"]
    assert all(item["tokens"] >= 0 and item["is_estimated"] for item in wire["categories"])


def test_budget_uses_effective_model_and_reserves_output_only_with_known_capacity() -> None:
    fetch = AsyncMock(return_value=ContextCapacity(1000, "endpoint_metadata"))
    count = AsyncMock(return_value=830)
    model = ResolvedModel(Mock(), ModelSettings("default"), count_input=count, fetch_capacity=fetch)
    settings = ModelSettings("session-override", max_tokens=2000)
    context = Context[None]("x" * 1000, (UserMessage("a" * 1800),))
    budget = asyncio.run(assess_context(context, model, settings))
    fetch.assert_awaited_once_with("session-override")
    count.assert_awaited_once_with(context, settings)
    assert budget.input_tokens == 830
    assert compact_threshold(budget.capacity) == 750
    assert fit_output(settings, budget).max_tokens == 170
    assert fit_output(replace(settings, max_tokens=64), budget).max_tokens == 64
    assert fit_output(settings, replace(budget, capacity=None)).max_tokens == 2000
    assert settings.budget is None
    assert settings.max_tokens == 2000
    with pytest.raises(AgentException, match="占满") as caught:
        fit_output(settings, replace(budget, measured_input_tokens=1000))
    assert caught.value.error_code == "context_window_exhausted"


def test_short_text_reads_model_capacity_without_waiting_for_input_count() -> None:
    fetch = AsyncMock(return_value=ContextCapacity(8000, "endpoint_metadata"))
    count = AsyncMock()
    model = ResolvedModel(
        Mock(), ModelSettings("agent"), fetch_capacity=fetch, count_input=count,
    )
    context = Context[None](None, (UserMessage("你好"),))
    budget = asyncio.run(assess_context(context, model, model.settings))
    assert budget.capacity == ContextCapacity(8000, "endpoint_metadata")
    assert budget.input_tokens > 0
    assert not budget.count_attempted
    assert budget.window("agent", "assembling").is_estimated
    fetch.assert_awaited_once_with("agent")
    count.assert_not_awaited()


def test_image_count_failure_never_presents_partial_text_as_full_window() -> None:
    count = AsyncMock(side_effect=TimeoutError)
    model = ResolvedModel(Mock(), ModelSettings("image"), count_input=count)
    image = ArtifactReference(uuid4(), "图.png", "image/png", data=b"image")
    context = Context[None](None, (UserMessage("看图", (image,)),))
    budget = asyncio.run(assess_context(context, model, model.settings))
    assert budget.count_attempted
    assert budget.input_tokens > 0
    window = budget.window("image", "assembling").to_dict(datetime.now(UTC))
    assert window["input_tokens"] is None and window["total_tokens"] is None
    assert window["categories"] == [] and window["is_estimated"]


class _Summarizer:
    model = "summarizer"

    def __init__(self, result: ModelTurnResult | None) -> None:
        self.result = result
        self.requests: list[ModelSettings] = []

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.requests.append(settings)
        if self.result is not None:
            yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=self.result)


@pytest.mark.parametrize(
    "result",
    [
        None,
        ModelTurnResult(text="  ", stop_reason="stop"),
        ModelTurnResult(text=f"  {COMPRESSED_PREFIX.strip()} ", stop_reason="stop"),
        ModelTurnResult(text="摘要", stop_reason="length"),
        ModelTurnResult(text="摘要", stop_reason="max_tokens"),
        ModelTurnResult(text="摘要", stop_reason="content_filter"),
        ModelTurnResult(text="摘要", stop_reason=None),
        ModelTurnResult(text="字" * 2000, stop_reason="end_turn"),
    ],
)
def test_invalid_or_longer_summary_cannot_replace_history(result: ModelTurnResult | None) -> None:
    async def scenario() -> None:
        history = [{"role": "user", "content": "a" * 4000}]
        llm = _Summarizer(result)
        compaction = ContextCompaction(Mock(model=llm.model, stream=llm.stream))
        budget = ContextBudget(ContextCapacity(1200, "official_api"), (), measured_input_tokens=950)
        session_id, through = uuid4(), uuid4()
        prepare = AsyncMock(side_effect=lambda context: context)
        for watermark in (None, through, through):
            candidate = await compaction.maybe_compact(
                session_id, history, watermark, budget=budget, prepare_context=prepare,
            )
            assert candidate is None
        assert len(llm.requests) == 1
        if result is None or result.stop_reason != "end_turn":
            with pytest.raises(AgentException) as caught:
                await compaction.summarize(history, prepare_context=prepare)
            assert caught.value.status_code == 502
        else:
            assert await compaction.summarize(history, prepare_context=prepare) is None

    asyncio.run(scenario())


def test_summary_failure_preserves_history_and_never_exposes_upstream_response(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        history = [{"role": "user", "content": "x" * 4000}]
        failure = ModelCallError("模拟上游内部详情", sdk_error_type="UpstreamError", status_code=503)
        client = Mock(model="compact", stream=Mock(side_effect=failure))
        compaction = ContextCompaction(client)
        prepare = AsyncMock(side_effect=lambda context: context)
        budget = ContextBudget(None, (), measured_input_tokens=60_000)
        result = await compaction.maybe_compact(
            uuid4(), history, uuid4(), budget=budget, prepare_context=prepare,
        )
        assert result is None
        with pytest.raises(AgentException) as error:
            await compaction.summarize(history, prepare_context=prepare)
        assert error.value.status_code == 502 and error.value.__cause__ is failure
        assert error.value.error_code == "compact_model_failed"
        assert str(failure) not in str(error.value)
        assert str(failure) not in caplog.text

    asyncio.run(scenario())


def test_compactor_uses_its_own_model_capacity_and_keeps_source_if_too_large() -> None:
    async def scenario() -> None:
        llm = _Summarizer(ModelTurnResult(text="摘要", stop_reason="end_turn"))
        compaction = ContextCompaction()
        client = Mock(model=llm.model, stream=llm.stream)
        fetch = AsyncMock(return_value=ContextCapacity(100, "endpoint_metadata"))
        model = ResolvedModel(client, ModelSettings("small", max_tokens=2000), fetch_capacity=fetch)
        compaction.model = model
        history = [{"role": "user", "content": "a" * 4000}]
        prepare = AsyncMock(side_effect=lambda context: context)
        with pytest.raises(AgentException) as caught:
            await compaction.summarize(history, prepare_context=prepare)
        assert caught.value.error_code == "compact_context_exhausted"
        assert await compaction.summarize(history, prepare_context=prepare, automatic=True) is None
        assert not llm.requests
        fetch.assert_awaited_with("small")
        fetch.return_value = ContextCapacity(1300, "endpoint_metadata")
        candidate = await compaction.summarize(history, prepare_context=prepare)
        assert candidate is not None and candidate.tokens_before > candidate.tokens_after
        request = llm.requests[0]
        assert request.budget is not None
        assert request.max_tokens == 1300 - request.budget.input_tokens

    asyncio.run(scenario())
