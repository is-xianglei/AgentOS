"""验证坏工具参数只重试生成，且在线订阅与重连都能撤回失败输出。"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import aclosing
from uuid import uuid4

import pytest

from core.event_bus import RunStreamBus
from core.events import MAIN, BlockType, RunEvent, StreamEvent, ToolInfo
from core.run_events import START_CURSOR, LocalRunEventStore
from core.run_state import TurnState, restore
from harness.app.loop import LoopExit, LoopPolicy, LoopRound, ModelRequest, StepResult, run_react_loop
from harness.app.ports import (
    Effort,
    ModelEventKind,
    ModelOutputLimitError,
    ModelSettings,
    ModelStreamEvent,
    ModelToolArgumentsError,
    ModelTurnResult,
)
from harness.domain.context import Context, PromptBlock
from harness.domain.messages import ToolCall, UserMessage
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler
from runtime.turn_follow import _capture_state, _tail


class _Offsets:
    def __init__(self) -> None:
        self.offset = 0

    async def take(self) -> int:
        self.offset += 1
        return self.offset


class _Responses:
    provider = "openai"

    def __init__(self, *, always_invalid: bool) -> None:
        self.always_invalid = always_invalid
        self.contexts: list[Context[None]] = []

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        invalid = len(self.contexts) == 1 or self.always_invalid
        yield ModelStreamEvent(
            kind=ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
        )
        text = "废弃输出" if invalid else "有效输出"
        yield ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=0, text=text)
        yield ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=0)
        yield ModelStreamEvent(
            kind=ModelEventKind.BLOCK_START, block_ref=1, block_type=BlockType.TOOL_USE,
        )
        if invalid:
            raise ModelToolArgumentsError(
                tool_name="upsert_elements",
                tool_call_id="invalid",
                arguments_source="response.completed",
                error_position=12,
                argument_length=20,
            )
        call = ToolCall("valid", "upsert_elements", {"kind": "objects"})
        yield ModelStreamEvent(
            kind=ModelEventKind.TOOL_USE,
            block_ref=1,
            tool=ToolInfo(id=call.id, name=call.tool_name, input=call.arguments),
        )
        yield ModelStreamEvent(
            kind=ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text=text, tool_calls=[call]),
        )


class _OutputLimitResponses:
    provider = "openai"

    def __init__(self) -> None:
        self.settings: list[ModelSettings] = []
        self.contexts: list[Context[None]] = []

    async def stream(
        self, context: Context[None], settings: ModelSettings,
    ) -> AsyncIterator[ModelStreamEvent]:
        self.contexts.append(context)
        self.settings.append(settings)
        attempt = len(self.contexts)
        yield ModelStreamEvent(
            kind=ModelEventKind.BLOCK_START, block_ref=0, block_type=BlockType.TEXT,
        )
        text = "截断输出" if attempt == 1 else "恢复输出"
        yield ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=0, text=text)
        yield ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=0)
        yield ModelStreamEvent(
            kind=ModelEventKind.BLOCK_START, block_ref=1, block_type=BlockType.TOOL_USE,
        )
        if attempt == 1:
            raise ModelOutputLimitError(
                reason="max_output_tokens",
                tool_name="upsert_elements",
                tool_call_id="truncated",
                arguments_source="response.completed",
                argument_length=8,
                argument_type="str",
                status="incomplete",
            )
        call = ToolCall("recovered", "upsert_elements", {"kind": "objects"})
        yield ModelStreamEvent(
            kind=ModelEventKind.TOOL_USE,
            block_ref=1,
            tool=ToolInfo(id=call.id, name=call.tool_name, input=call.arguments),
        )
        yield ModelStreamEvent(
            kind=ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text=text, tool_calls=[call]),
        )


class _Policy(LoopPolicy[str]):
    def __init__(self, request: ModelRequest) -> None:
        self.request = request
        self.recorded: list[StepResult] = []
        self.executed: list[str] = []
        self.rounds = 0

    async def before_round(self, loop_round: LoopRound) -> None:
        self.rounds += 1

    async def load_context(self, loop_round: LoopRound) -> ModelRequest:
        return self.request

    async def record_assistant(self, loop_round: LoopRound, reply: StepResult) -> None:
        self.recorded.append(reply)

    async def on_no_tool_calls(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str]:
        return LoopExit("没有工具")

    async def execute_tools(self, loop_round: LoopRound, reply: StepResult) -> LoopExit[str]:
        self.executed.extend(call.id for call in reply.tool_calls)
        return LoopExit("执行完成")

    async def flush(self) -> None:
        return None

    async def on_exhausted(self) -> str:
        return "达到上限"


@pytest.mark.parametrize("always_invalid", [False, True])
def test_main_step_retries_and_withdraws_only_failed_output(always_invalid: bool) -> None:
    async def scenario() -> None:
        session_id, turn_id = uuid4(), uuid4()
        key = str(turn_id)
        store = LocalRunEventStore(maxlen=256)
        bus = RunStreamBus(store, key, _Offsets(), TurnState())
        await bus.emit(RunEvent.run_started(key, session_id))
        await bus.emit(StreamEvent.turn_start(MAIN, session_id))
        await bus.emit(StreamEvent.block_start(MAIN, session_id, 50, BlockType.TEXT))
        await bus.emit(StreamEvent.text_delta(MAIN, session_id, 50, "已提交内容"))
        await bus.emit(StreamEvent.block_stop(MAIN, session_id, 50))

        llm = _Responses(always_invalid=always_invalid)
        assembler = TurnEventAssembler(MAIN, session_id, turn_id=turn_id)
        step = AgentStep(llm, assembler, bus.emit, retry_bus=bus, turn_id=turn_id)
        context = Context[None](
            instruction=(PromptBlock("业务指令", cache_breakpoint=True),),
            messages=(UserMessage(text="原请求"),),
        )
        policy = _Policy(ModelRequest(context, ModelSettings(model_id="deepseek-flash")))
        if always_invalid:
            with pytest.raises(ModelToolArgumentsError):
                await run_react_loop(policy, step, max_rounds=1)
            assert policy.recorded == []
            assert policy.executed == []
        else:
            assert await run_react_loop(policy, step, max_rounds=1) == "执行完成"
            assert len(policy.recorded) == 1
            assert policy.executed == ["valid"]

        assert policy.rounds == 1
        original, retried = llm.contexts
        assert original is context
        assert retried.messages == original.messages
        assert isinstance(retried.instruction, tuple)
        assert retried.instruction[0] == context.instruction[0]
        assert "未执行该批工具" in retried.instruction[-1].text

        status = "failed" if always_invalid else "completed"
        await bus.close()
        await bus.write_terminal(RunEvent.run_end(key, status))
        capture = await store.capture(key)
        projection = restore(capture.projection, [event for _, event in capture.entries])
        texts = [block.text for block in projection.main.blocks if block.text]
        assert texts == (["已提交内容"] if always_invalid else ["已提交内容", "有效输出"])
        assert all(block.closed for block in projection.main.blocks)

        async def idle(_turn_id):
            return None

        live_frames = [frame async for frame in _tail(store, turn_id, START_CURSOR, 0, idle)]
        snapshots = [frame for frame in live_frames if frame["type"] == "run_snapshot"]
        assert len(snapshots) == (2 if always_invalid else 1)
        for snapshot in snapshots:
            assert [block["text"] for block in snapshot["state"]["main"]["blocks"]] == ["已提交内容"]
        assert live_frames[-1]["status"] == status

    asyncio.run(scenario())


def test_main_step_retries_output_limit_with_fast_effort() -> None:
    async def scenario() -> None:
        session_id, turn_id = uuid4(), uuid4()
        key = str(turn_id)
        store = LocalRunEventStore(maxlen=256)
        bus = RunStreamBus(store, key, _Offsets(), TurnState())
        await bus.emit(RunEvent.run_started(key, session_id))
        await bus.emit(StreamEvent.turn_start(MAIN, session_id))

        llm = _OutputLimitResponses()
        assembler = TurnEventAssembler(MAIN, session_id, turn_id=turn_id)
        step = AgentStep(llm, assembler, bus.emit, retry_bus=bus, turn_id=turn_id)
        context = Context[None](
            instruction=(PromptBlock("业务指令", cache_breakpoint=True),),
            messages=(UserMessage(text="原请求"),),
        )
        policy = _Policy(ModelRequest(context, ModelSettings(model_id="deepseek-flash")))

        assert await run_react_loop(policy, step, max_rounds=1) == "执行完成"
        assert policy.executed == ["recovered"]
        assert len(policy.recorded) == 1
        assert len(llm.settings) == 2
        assert llm.settings[0].effort is None
        assert llm.settings[1].effort is Effort.FAST
        retried_instruction = llm.contexts[1].instruction
        assert isinstance(retried_instruction, tuple)
        assert "上一轮在生成工具调用前达到输出上限" in retried_instruction[-1].text

        await bus.close()
        await bus.write_terminal(RunEvent.run_end(key, "completed"))
        capture = await store.capture(key)
        projection = restore(capture.projection, [event for _, event in capture.entries])
        texts = [block.text for block in projection.main.blocks if block.text]
        assert texts == ["恢复输出"]
        assert all(block.closed for block in projection.main.blocks)

    asyncio.run(scenario())


def test_discard_preserves_held_events_and_recovers_after_stream_trim() -> None:
    async def scenario() -> None:
        session_id, turn_id = uuid4(), uuid4()
        key = str(turn_id)
        store = LocalRunEventStore(maxlen=4)
        bus = RunStreamBus(store, key, _Offsets(), TurnState())
        await bus.emit(RunEvent.run_started(key, session_id))
        original_cursor = await store.last_cursor(key)
        assert original_cursor is not None
        reserved_offset = await bus.reserve()
        await bus.emit(StreamEvent.block_start(MAIN, session_id, 10, BlockType.TEXT))
        await bus.emit(StreamEvent.text_delta(MAIN, session_id, 10, "此前已完成"))
        await bus.emit(StreamEvent.block_stop(MAIN, session_id, 10))
        watermark = await bus.model_attempt_watermark()
        assert watermark > bus.folded_offset

        await bus.emit(StreamEvent.block_start(MAIN, session_id, 11, BlockType.TEXT))
        await bus.emit(StreamEvent.text_delta(MAIN, session_id, 11, "本次失败"))
        await bus.discard_model_attempt(watermark)
        await bus.release(reserved_offset)
        await bus.close()
        await bus.write_terminal(RunEvent.run_end(key, "failed"))

        state, _, exists = await _capture_state(store, turn_id)
        assert exists
        assert [block.text for block in state.main.blocks] == ["此前已完成"]
        assert state.main.blocks[0].closed
        assert state.run_end is not None
        assert state.run_end["status"] == "failed"

        async def idle(_turn_id):
            return None

        async with aclosing(_tail(store, turn_id, original_cursor, 1, idle)) as frames:
            snapshot = await anext(frames)
            assert snapshot["type"] == "run_snapshot"
            assert snapshot["state"] == state.to_dict()

    asyncio.run(scenario())
