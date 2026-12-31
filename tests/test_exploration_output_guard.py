"""探索会话流式输出的结构化工具与正文隔离。"""

import asyncio
from collections.abc import AsyncGenerator
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest

from core.errors import AgentException
from core.event_bus import RunBus
from core.events import MAIN, BlockType, EventType, ToolInfo
from harness.app.ports import (
    ModelClient,
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
)
from harness.domain.context import Context, ToolSpec
from harness.domain.messages import ToolCall
from ontology.exploration.service import require_kind
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler

SETTINGS = ModelSettings(model_id="test")
FINAL: Context[None] = Context(instruction=None, messages=())
TOOL = ToolSpec(name="query", description="读取数据")
ACTIVE: Context[None] = Context(instruction=None, messages=(), tools=(TOOL,))
MARKUP = '<｜｜DSML｜｜ calls>\n<｜｜DSML｜｜ invoke name="query">\n</｜｜DSML｜｜ calls>'


def _step(
    deltas: list[str],
    result: ModelTurnResult,
    *,
    enabled: bool = True,
    tool: bool = False,
) -> tuple[AgentStep, AsyncMock]:
    bus = AsyncMock(spec=RunBus)
    bus.model_attempt_watermark.return_value = 17
    assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=uuid4())
    client = Mock(spec=ModelClient)

    async def stream() -> AsyncGenerator[ModelStreamEvent]:
        yield ModelStreamEvent(ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT)
        for delta in deltas:
            yield ModelStreamEvent(ModelEventKind.TEXT_DELTA, block_ref=0, text=delta)
        yield ModelStreamEvent(ModelEventKind.BLOCK_STOP, block_ref=0)
        if tool:
            yield ModelStreamEvent(
                ModelEventKind.BLOCK_START, block_ref=1, block_type=BlockType.TOOL_USE
            )
            info = ToolInfo("c1", "query", input={})
            yield ModelStreamEvent(ModelEventKind.TOOL_USE, block_ref=1, tool=info)
        yield ModelStreamEvent(ModelEventKind.TURN_RESULT, result=result)

    client.stream.return_value = stream()
    if enabled:
        step = AgentStep(client, assembler, bus.emit, retry_bus=bus, guard_tool_markup=True)
    else:
        step = AgentStep(client, assembler, bus.emit, retry_bus=bus)
    return step, bus


@pytest.mark.parametrize(
    "marker",
    [
        MARKUP,
        "  <||DSML|| calls>",
        '<|CALLS|invoke name="query">',
        '<function_calls>\r\n   <invoke name="query">\r\n</function_calls>',
        '<tool_calls><invoke name="query"></invoke></tool_calls>',
    ],
)
def test_raw_invocations_are_never_sent_even_with_single_character_deltas(marker: str) -> None:
    assert require_kind().guard_tool_markup
    deltas = ["进度\n", *marker]
    step, bus = _step(deltas, ModelTurnResult(text="终局没有这段调用"))
    with pytest.raises(AgentException, match="未执行") as caught:
        asyncio.run(step.run(FINAL, SETTINGS))
    assert "query" not in str(caught.value)
    events = [call.args[0] for call in bus.emit.await_args_list]
    assert "".join(event.text or "" for event in events).strip() == "进度"
    assert not any(event.tool for event in events)
    bus.discard_model_attempt.assert_awaited_once_with(17)


@pytest.mark.parametrize("deferred", [False, True])
def test_final_only_markup_does_not_become_history_or_deferred_answer(deferred: bool) -> None:
    result = ModelTurnResult(text=f"此前已核实。\n{MARKUP}", tool_calls=[ToolCall("c1", "query")])
    step, bus = _step(["此前已核实。"], result)
    step.defer_answer = deferred
    with pytest.raises(AgentException, match="未执行"):
        asyncio.run(step.run(ACTIVE, SETTINGS))
    if deferred:
        bus.emit.assert_not_awaited()
        bus.discard_model_attempt.assert_not_awaited()
    else:
        bus.discard_model_attempt.assert_awaited_once_with(17)


@pytest.mark.parametrize(
    "answer",
    [
        "比较条件 A < B，文本中出现 <｜｜DSML｜｜ calls>。",
        "示例\n```xml\n" + MARKUP + "\n```",
        "~~~html\n" + MARKUP + "\n~~~",
        "    <｜｜DSML｜｜ calls>\n    <｜｜DSML｜｜ invoke name='x'>",
        "`<｜｜DSML｜｜ calls>`",
        "<div>正常内容</div>",
        "A\n<tool_calls> 是一个示例节点",
        "任意文本\n  < 30",
    ],
)
def test_authorized_examples_and_ordinary_prose_preserve_deltas(answer: str) -> None:
    step, bus = _step(list(answer), ModelTurnResult(text=answer))
    reply = asyncio.run(step.run(ACTIVE, SETTINGS))
    assert reply.text == answer
    assert reply.assistant_blocks == [{"kind": "text", "text": answer}]
    events = [call.args[0] for call in bus.emit.await_args_list]
    assert [event.text for event in events if event.type is EventType.TEXT_DELTA] == list(answer)
    bus.discard_model_attempt.assert_not_awaited()


def test_default_context_does_not_filter_markup() -> None:
    step, bus = _step([MARKUP], ModelTurnResult(text=MARKUP), enabled=False)
    reply = asyncio.run(step.run(FINAL, SETTINGS))
    assert reply.text == MARKUP
    bus.discard_model_attempt.assert_not_awaited()


@pytest.mark.parametrize("tool", [True, False])
def test_structured_tools_only_run_with_tools_enabled(tool: bool) -> None:
    result = ModelTurnResult(text="核实中", tool_calls=[ToolCall("c1", "query")])
    step, bus = _step([result.text], result, tool=tool)
    with pytest.raises(AgentException, match="禁用工具"):
        asyncio.run(step.run(FINAL, SETTINGS))
    assert not any(call.args[0].tool for call in bus.emit.await_args_list)
    step, bus = _step([result.text], result, tool=tool)
    reply = asyncio.run(step.run(ACTIVE, SETTINGS))
    assert reply.tool_calls == result.tool_calls
    bus.discard_model_attempt.assert_not_awaited()
