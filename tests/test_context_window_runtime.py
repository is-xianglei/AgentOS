"""主循环请求预算、流式窗口、重试、持久化边界的回归测试。"""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import pytest

from core.context_usage import ContextCapacity, ContextMeasurement, ContextWindow
from core.errors import AgentException
from core.events import MAIN, BlockType, StreamEvent, Usage
from harness.app.compaction import ContextCompaction
from harness.app.context_budget import assess_context
from harness.app.loop import LoopRound
from harness.app.ports import (
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelToolArgumentsError,
    ModelTurnResult,
    ResolvedModel,
)
from harness.bootstrap import builtin_harness
from harness.domain.context import Context
from harness.domain.messages import ArtifactReference, ToolCall, UserMessage
from harness.domain.roles.assistant import Assistant
from runtime import lead_loop, stream_assembler
from runtime.lead_loop import LeadLoopPolicy
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.turn_config import TurnConfiguration
from session.service import TurnContext


def test_generating_usage_is_throttled_and_terminal_usage_corrects_estimates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = 0.0
    monkeypatch.setattr(stream_assembler, "time", SimpleNamespace(perf_counter=lambda: clock))

    async def stream() -> AsyncIterator[ModelStreamEvent]:
        nonlocal clock
        yield ModelStreamEvent(
            ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.THINKING,
        )
        for _ in range(100):
            yield ModelStreamEvent(ModelEventKind.THINKING_DELTA, block_ref=0, text="想")
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        yield ModelStreamEvent(
            ModelEventKind.BLOCK_START, block_ref=1, block_type=BlockType.TEXT,
        )
        clock = 0.3
        yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=1, text="1234")
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=1)
        usage = Usage(input_tokens=56, output_tokens=33, cache_read_input_tokens=44)
        result = ModelTurnResult(text="1234", usage=usage, stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def scenario() -> None:
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=uuid4())
        initial = ContextWindow("model", "assembling", input_tokens=62, output_tokens_so_far=0)
        events = assembler.consume(stream(), context_window=initial, provider="openai")
        windows = [
            event.to_dict()["context_window"] async for event in events if event.context_window
        ]
        assert [window["phase"] for window in windows] == [
            "assembling", "generating", "generating", "completed",
        ]
        assert windows[-2]["output_tokens_so_far"] == 76
        assert windows[-2]["is_estimated"]
        assert windows[-1]["total_tokens"] == 89
        assert not windows[-1]["is_estimated"]
        assert windows[-1] == assembler.last_context_window

        async def broken() -> AsyncIterator[ModelStreamEvent]:
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=1, text="无效")
            raise RuntimeError()

        with pytest.raises(AgentException, match="无对应的已开启内容块"):
            _ = [event async for event in assembler.consume(broken(), context_window=initial)]
        assert assembler.last_context_window is None

    asyncio.run(scenario())


@pytest.mark.parametrize("usage", [None, Usage(5000, 0)])
def test_missing_output_includes_tool_arguments_and_does_not_double_count_message_start(
    usage: Usage | None,
) -> None:
    async def stream() -> AsyncIterator[ModelStreamEvent]:
        measurement = ContextMeasurement(
            input_tokens=5000, output_tokens=1, input_is_estimated=False,
        )
        yield ModelStreamEvent(ModelEventKind.CONTEXT_MEASUREMENT, context_measurement=measurement)
        tool = ToolCall("use-1", "Bash", {"script": "x" * 800})
        result = ModelTurnResult(text="结果", tool_calls=[tool], usage=usage)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def scenario() -> None:
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=uuid4())
        window = ContextWindow("model", "assembling", input_tokens=10)
        events = assembler.consume(stream(), context_window=window, provider="anthropic")
        final = [event async for event in events][-1].to_dict()["context_window"]
        assert final["phase"] == "tool_running"
        assert final["input_tokens"] == 5000
        assert 200 < final["output_tokens_so_far"] < 230
        assert final["total_tokens"] == final["output_tokens_so_far"] + 5000
        assert final["is_estimated"]

    asyncio.run(scenario())


@pytest.mark.parametrize("text,estimated", [("", False), ("已生成", True)])
def test_zero_completion_tokens_are_only_precise_for_empty_replies(
    text: str, estimated: bool,
) -> None:
    result = ModelTurnResult(text=text, usage=Usage(150, 0), stop_reason="stop")
    initial = ContextWindow("model", "assembling", input_tokens=80)
    final = stream_assembler._complete_window(initial, result, "openai", 0)
    assert final.input_tokens == 150
    assert final.output_tokens_so_far == (len(text.encode()) + 3) // 4
    assert final.is_estimated is estimated


def test_changed_retry_prompt_invalidates_input_count_and_output_limit() -> None:
    settings_seen = []

    async def generate(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        settings_seen.append(settings)
        if len(settings_seen) == 1:
            raise ModelToolArgumentsError(
                tool_name="Bash", tool_call_id="t", arguments_source="out",
                error_position=0, argument_length=10,
            )
        assert isinstance(context.instruction, str)
        assert "未执行该批工具" in context.instruction
        result = ModelTurnResult(text="成功", stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def scenario() -> None:
        client = Mock(provider="openai", stream=generate)
        count = AsyncMock(side_effect=[700, 840])
        settings = ModelSettings("example", max_tokens=500)
        fetch = AsyncMock(return_value=ContextCapacity(1000, "endpoint_metadata"))
        model = ResolvedModel(client, settings, fetch_capacity=fetch, count_input=count)
        context = Context[None]("用户指令", (UserMessage("a" * 2500),))
        budget = await assess_context(context, model, settings)
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=uuid4())
        bus = AsyncMock()
        step = AgentStep(
            model, assembler, bus.emit, report_context_usage=True, retry_bus=bus,
        )
        await step.run(context, replace(settings, budget=budget))
        assert count.await_count == 2
        assert [item.max_tokens for item in settings_seen] == [300, 160]
        assert [item.budget.input_tokens for item in settings_seen if item.budget] == [700, 840]
        bus.discard_model_attempt.assert_awaited_once()
        assert assembler.last_context_window is not None
        assert assembler.last_context_window["input_tokens"] == 840

    asyncio.run(scenario())


@pytest.mark.parametrize("final,after", [(False, 320), (True, 320), (False, 850), (False, None)])
def test_lead_compacts_only_history_and_rechecks_full_request(
    monkeypatch: pytest.MonkeyPatch, final: bool, after: int | None,
) -> None:
    session_id, turn_id = uuid4(), uuid4()
    artifact = ArtifactReference(uuid4(), "photo.png", "image/png")
    history = UserMessage("原历史" * 100, (artifact,))
    # 第二次计数超时时，本地估算已超限，仍须保留压缩前实测能容纳的请求。
    current = UserMessage("本轮原文" + ("x" * 4200 if after is None else ""))
    source = TurnContext(
        history=[{"role": "user", "content": history.to_content()}],
        current=[{"role": "user", "content": current.to_content()}],
        through_message_id=uuid4(),
        snapshot_id=uuid4(),
    )
    loaded = replace(artifact, data=b"image")
    resolved = replace(history, artifacts=(loaded,))
    load = AsyncMock(return_value=(resolved, current))
    save, append = AsyncMock(return_value=True), AsyncMock(return_value=uuid4())
    monkeypatch.setattr(lead_loop, "AsyncSessionLocal", MagicMock())
    monkeypatch.setattr(lead_loop, "load_turn_context", AsyncMock(return_value=source))
    monkeypatch.setattr(lead_loop, "read_active_plan", AsyncMock(return_value=None))
    monkeypatch.setattr(lead_loop, "load_model_artifacts", load)
    monkeypatch.setattr(lead_loop, "save_turn_snapshot", save)
    monkeypatch.setattr(lead_loop, "append_turn_message", append)
    count = AsyncMock(side_effect=[800, after])
    measured = ContextCapacity(1000, "official_api")

    async def summarize(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        message = context.messages[0]
        assert isinstance(message, UserMessage)
        assert message.artifacts[0] is loaded
        assert "本轮原文" not in message.text
        result = ModelTurnResult(text="历史摘要", stop_reason="stop")
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def reply(
        context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        assert settings.max_tokens == (680 if after == 320 else 200)
        result = ModelTurnResult(text="回答", stop_reason="stop", usage=Usage(500, 60))
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    async def scenario() -> None:
        client = Mock(provider="openai", stream=reply)
        model = ResolvedModel(
            client, ModelSettings("base", max_tokens=950),
            fetch_capacity=AsyncMock(return_value=measured), count_input=count,
        )
        configuration = TurnConfiguration.for_lead(
            None, tools=builtin_harness().tools.only("Read"), subagents=None, model=model,
        )
        compaction = ContextCompaction(Mock(model="compact", stream=summarize))
        session = Mock(id=session_id, model_name="actual")
        bus = SimpleNamespace(flush=AsyncMock(), folded_offset=35, emit=AsyncMock())
        execution = Mock(
            configuration=configuration, compaction=compaction, team=None,
            run=SimpleNamespace(workspace_id=uuid4(), user_id=uuid4()), bus=bus,
        )
        assembler = TurnEventAssembler(MAIN, session_id, turn_id=turn_id)
        step = AgentStep(model, assembler, bus.emit, report_context_usage=True)
        policy = LeadLoopPolicy(
            execution, session=session, turn=Mock(id=turn_id), rendered_memories=None,
            role=Assistant(today=date(2026, 1, 1)), budget=Mock(),
            assembler=assembler, step=step,
        )
        if final:
            await policy._finalize_without_tools()
        else:
            request = await policy.load_context(LoopRound(0))
            result = await step.run(request.context, request.settings)
            await policy.record_assistant(LoopRound(0), result)
        load.assert_awaited_once()
        assert count.await_count == 2
        original, revised = [call.args[0] for call in count.await_args_list]
        assert original.messages[-1] is current and revised.messages[-1] is current
        assert bool(original.tools) == (not final)
        assert revised.messages[0].artifacts[0] is loaded
        if after == 320:
            save.assert_awaited_once()
            assert save.await_args is not None
            assert save.await_args.args[2] == source.snapshot_id
            assert save.await_args.args[-1] == source.through_message_id
            assert "data" not in save.await_args.args[3][0]["content"][-1]
        else:
            save.assert_not_awaited()
        frames: list[StreamEvent] = [call.args[0] for call in bus.emit.await_args_list]
        windows = [frame.to_dict()["context_window"] for frame in frames if frame.context_window]
        assert windows[0]["input_tokens"] == (320 if after == 320 else 800)
        assert windows[0]["compact_threshold_tokens"] == 750
        assert windows[-1]["total_tokens"] == 560
        assert windows[-1]["model_id"] == "actual"
        assert append.await_args is not None
        assert append.await_args.kwargs["context_window"] == windows[-1]
        assert append.await_args.kwargs["stream_offset"] == 35

    asyncio.run(scenario())
