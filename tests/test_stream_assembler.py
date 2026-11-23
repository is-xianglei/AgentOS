"""TurnEventAssembler 单元测试(Phase 1)。

用手写 ModelStreamEvent 序列驱动,不碰网络。覆盖 design.md 第十一节边界情况表
的全部装配器职责项;表中「tool_use 入参 JSON 解析失败」一项属 Anthropic
适配器职责,由 test_stream_baseline.py 覆盖。
"""

import logging
from collections.abc import AsyncIterator
from typing import Any

import pytest

from core.errors import AgentException
from core.events import MAIN, BlockType, SubRun, ToolInfo, Usage
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.domain.messages import ToolCall
from runtime.stream_assembler import TurnEventAssembler

pytestmark = pytest.mark.anyio

_SID = 42


def _block_start(ref: int, block_type: BlockType = BlockType.TEXT) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.BLOCK_START, block_ref=ref, block_type=block_type)


def _text(ref: int, text: str) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.TEXT_DELTA, block_ref=ref, text=text)


def _thinking(ref: int, text: str) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.THINKING_DELTA, block_ref=ref, text=text)


def _tool_use(ref: int, tool: ToolInfo) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.TOOL_USE, block_ref=ref, tool=tool)


def _block_stop(ref: int) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.BLOCK_STOP, block_ref=ref)


def _turn_result(**kwargs: Any) -> ModelStreamEvent:
    return ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=ModelTurnResult(**kwargs))


_TOOL = ToolInfo(id="toolu_01", name="file_read", input={"path": "a.txt"})


async def _feed(events: list[ModelStreamEvent]) -> AsyncIterator[ModelStreamEvent]:
    """把手写事件列表包装成异步流。"""
    for event in events:
        yield event


async def _collect(
    assembler: TurnEventAssembler, events: list[ModelStreamEvent]
) -> list[dict[str, Any]]:
    """经装配器消费一段流,收集协议事件并序列化。"""
    return [ev.to_dict() async for ev in assembler.consume(_feed(events))]


def _ev(event_type: str, **payload: Any) -> dict[str, Any]:
    """构造期望协议事件 dict(主线帧不带归属,序列不含 turn_start)。"""
    return {"type": event_type, "session_id": _SID, **payload}


def _new_assembler() -> TurnEventAssembler:
    return TurnEventAssembler(MAIN, _SID, turn_id=None)


async def test_text_block_roundtrip() -> None:
    """规则 1/2/4/5:start→delta→stop 正常装配,TURN_RESULT 不产出协议事件。"""
    assembler = _new_assembler()
    events = await _collect(
        assembler,
        [
            _block_start(0),
            _text(0, "你好"),
            _text(0, "世界"),
            _block_stop(0),
            _turn_result(text="你好世界", stop_reason="end_turn"),
        ],
    )
    assert events == [
        _ev("block_start", block={"index": 0, "block_type": "text"}),
        _ev("text_delta", block={"index": 0}, text="你好"),
        _ev("text_delta", block={"index": 0}, text="世界"),
        _ev("block_stop", block={"index": 0}),
    ]
    assert assembler.last_result.text == "你好世界"
    assert assembler.last_result.stop_reason == "end_turn"


async def test_tool_use_block_gets_paired_block_stop() -> None:
    """规则 3(R4.2 方案 A):TOOL_USE 事件后由装配器补发 block_stop,块成对。"""
    assembler = _new_assembler()
    events = await _collect(
        assembler,
        [
            _block_start(0, BlockType.TOOL_USE),
            _tool_use(0, _TOOL),
            _turn_result(stop_reason="tool_use"),
        ],
    )
    assert events == [
        _ev("block_start", block={"index": 0, "block_type": "tool_use"}),
        _ev(
            "tool_use",
            block={"index": 0},
            tool={"id": "toolu_01", "name": "file_read", "input": {"path": "a.txt"}},
        ),
        _ev("block_stop", block={"index": 0}),
    ]


async def test_index_increases_across_consume_calls() -> None:
    """R4.1:turn 内多次 consume(多轮 tool use)时 index 全局递增不重复。"""
    assembler = _new_assembler()
    first = await _collect(
        assembler,
        [
            _block_start(0),
            _text(0, "调用工具"),
            _block_stop(0),
            _block_start(1, BlockType.TOOL_USE),
            _tool_use(1, _TOOL),
            _turn_result(stop_reason="tool_use"),
        ],
    )
    # 第二次调用 provider 的 block_ref 又从 0 开始,但全局 index 接着连号。
    second = await _collect(
        assembler,
        [
            _block_start(0),
            _text(0, "最终答复"),
            _block_stop(0),
            _turn_result(text="最终答复", stop_reason="end_turn"),
        ],
    )
    first_indexes = [e["block"]["index"] for e in first if e["type"] == "block_start"]
    second_indexes = [e["block"]["index"] for e in second if e["type"] == "block_start"]
    assert first_indexes == [0, 1]
    assert second_indexes == [2]
    assert len(set(first_indexes + second_indexes)) == 3
    # 第二次的 last_result 覆写第一次的。
    assert assembler.last_result.text == "最终答复"


async def test_missing_turn_result_raises() -> None:
    """规则 7:流结束仍未见 TURN_RESULT,抛中文 AgentException。"""
    assembler = _new_assembler()
    with pytest.raises(AgentException, match="未产出终局结果"):
        await _collect(assembler, [_block_start(0), _text(0, "残流"), _block_stop(0)])


async def test_empty_stream_raises() -> None:
    """规则 7 边界:空流同样视为缺 TURN_RESULT。"""
    assembler = _new_assembler()
    with pytest.raises(AgentException, match="未产出终局结果"):
        await _collect(assembler, [])


async def test_last_result_before_consume_raises() -> None:
    """未 consume 就读 last_result 抛错,不返回空结果(避免静默截断 ReAct)。"""
    assembler = _new_assembler()
    with pytest.raises(AgentException, match="尚未消费任何 LLM 流"):
        _ = assembler.last_result


async def test_unmapped_delta_raises() -> None:
    """规则 8 前半:delta / tool_use 的 block_ref 无映射时抛错(丢弃等于丢内容)。"""
    for orphan in (_text(9, "孤儿"), _thinking(9, "孤儿"), _tool_use(9, _TOOL)):
        assembler = _new_assembler()
        with pytest.raises(AgentException, match="无对应的已开启内容块"):
            await _collect(assembler, [orphan, _turn_result()])


async def test_unmapped_block_stop_is_dropped_with_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """规则 8 后半:BLOCK_STOP 无映射时 warning 后丢弃,不炸 turn、不产出孤儿 stop。"""
    assembler = _new_assembler()
    with caplog.at_level(logging.WARNING, logger="runtime.stream_assembler"):
        events = await _collect(
            assembler,
            [
                _block_start(0),
                _text(0, "正文"),
                _block_stop(7),
                _block_stop(0),
                _turn_result(text="正文"),
            ],
        )
    assert events == [
        _ev("block_start", block={"index": 0, "block_type": "text"}),
        _ev("text_delta", block={"index": 0}, text="正文"),
        _ev("block_stop", block={"index": 0}),
    ]
    assert any("无映射的 BLOCK_STOP" in r.message for r in caplog.records)


async def test_dangling_open_blocks_closed_with_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """规则 6:流正常结束但仍有未关闭块,按开启顺序补发 block_stop 并记 warning。"""
    assembler = _new_assembler()
    with caplog.at_level(logging.WARNING, logger="runtime.stream_assembler"):
        events = await _collect(
            assembler,
            [
                _block_start(0),
                _text(0, "没等到 stop"),
                _block_start(1, BlockType.THINKING),
                _turn_result(text="没等到 stop"),
            ],
        )
    assert [e["type"] for e in events] == [
        "block_start",
        "text_delta",
        "block_start",
        "block_stop",
        "block_stop",
    ]
    # 按开启顺序补发:先 0 后 1。
    assert [e["block"]["index"] for e in events[-2:]] == [0, 1]
    assert any("未关闭内容块" in r.message for r in caplog.records)


async def test_stream_exception_propagates_without_padding() -> None:
    """流中途抛异常:装配器不吞、不补 block_stop,原样向上抛。"""

    class _Boom(RuntimeError):
        pass

    async def _broken() -> AsyncIterator[ModelStreamEvent]:
        yield _block_start(0)
        yield _text(0, "半截")
        raise _Boom("连接断了")

    assembler = _new_assembler()
    got: list[dict[str, Any]] = []
    with pytest.raises(_Boom):
        async for ev in assembler.consume(_broken()):
            got.append(ev.to_dict())
    # 只收到中断前的事件,无补发的 block_stop。
    assert [e["type"] for e in got] == ["block_start", "text_delta"]


async def test_turn_result_without_payload_raises() -> None:
    """TURN_RESULT 事件缺 result 载荷属 provider 实现错误,立即抛错。"""
    assembler = _new_assembler()
    bad = ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=None)
    with pytest.raises(AgentException, match="缺少终局结果"):
        await _collect(assembler, [bad])


async def test_concurrent_producers_have_independent_indexes() -> None:
    """多产出者并发:各持独立装配器,index 在各自装配器内唯一,各自从 0 起;子运行帧带外层字段。"""
    main = TurnEventAssembler(MAIN, _SID, turn_id=None)
    origin = SubRun("toolu_parent", "run-1", None, "Explore")
    sub = TurnEventAssembler(origin, _SID, turn_id=None)
    seq = [
        _block_start(0),
        _text(0, "各自独立"),
        _block_stop(0),
        _turn_result(text="各自独立"),
    ]
    main_events = await _collect(main, seq)
    sub_events = await _collect(sub, seq)
    assert main_events[0]["block"]["index"] == 0
    assert sub_events[0]["block"]["index"] == 0
    assert main_events[0] == {
        "type": "block_start",
        "session_id": _SID,
        "block": {"index": 0, "block_type": "text"},
    }
    assert sub_events[0] == {
        "type": "subagent_event",
        "sub_type": "block_start",
        "session_id": _SID,
        "parent_id": "toolu_parent",
        "sub_run_id": "run-1",
        "agent_id": None,
        "agent_name": "Explore",
        "block": {"index": 0, "block_type": "text"},
    }
    assert [list(event) for event in sub_events] == [
        ["type", "sub_type", "session_id", "parent_id", "sub_run_id", "agent_id", "agent_name"]
        + [key for key in main_event if key not in ("type", "session_id")]
        for main_event in main_events
    ]


async def test_usage_carried_in_turn_result() -> None:
    """usage / stop_reason 经 ModelTurnResult 透出,供 runtime 构造 turn_end。"""
    assembler = _new_assembler()
    usage = Usage(input_tokens=120, output_tokens=7)
    await _collect(
        assembler,
        [
            _block_start(0),
            _text(0, "完"),
            _block_stop(0),
            _turn_result(text="完", stop_reason="end_turn", usage=usage),
        ],
    )
    assert assembler.last_result.usage == usage


# ---------- 运行内 tool_use ID 唯一（docs/short-transaction-design.md §7.1） ----------


def _call_zero_response(*names: str) -> list[ModelStreamEvent]:
    """模拟每次响应都从 call_0 编号的网关：同一响应里按 call_0、call_1… 给 ID。"""
    events: list[ModelStreamEvent] = []
    calls = []
    for ref, name in enumerate(names):
        tool = ToolInfo(id=f"call_{ref}", name=name, input={"n": ref})
        events += [_block_start(ref, BlockType.TOOL_USE), _tool_use(ref, tool)]
        calls.append(ToolCall(id=tool.id, tool_name=name, arguments={"n": ref}))
    events.append(_turn_result(tool_calls=calls, stop_reason="tool_use"))
    return events


def _tool_ids(events: list[dict[str, Any]]) -> list[str]:
    return [event["tool"]["id"] for event in events if event["type"] == "tool_use"]


async def test_gateway_numbering_from_call_zero_is_rewritten_across_calls() -> None:
    """每次响应都从 call_0 编号：第二轮起重复的 ID 在发出事件前改写，终局结果与事件一致、整轮唯一。"""
    assembler = _new_assembler()
    first = await _collect(assembler, _call_zero_response("echo", "Weather"))
    first_result = [call.id for call in assembler.last_result.tool_calls]
    second = await _collect(assembler, _call_zero_response("echo", "Weather"))
    second_result = [call.id for call in assembler.last_result.tool_calls]

    assert _tool_ids(first) == first_result == ["call_0", "call_1"]
    assert _tool_ids(second) == second_result == ["call_0_1", "call_1_1"]
    # 入参与工具名不受改写影响。
    assert [call.tool_name for call in assembler.last_result.tool_calls] == ["echo", "Weather"]
    assert [call.arguments for call in assembler.last_result.tool_calls] == [{"n": 0}, {"n": 1}]


async def test_duplicate_id_within_one_response_is_rewritten() -> None:
    """同一响应里两个调用同 ID：第二个改写，终局结果按出现顺序对上事件。"""
    assembler = _new_assembler()
    tool = ToolInfo(id="dup", name="echo", input={})
    events = await _collect(
        assembler,
        [
            _block_start(0, BlockType.TOOL_USE),
            _tool_use(0, tool),
            _block_start(1, BlockType.TOOL_USE),
            _tool_use(1, tool),
            _turn_result(
                tool_calls=[
                    ToolCall(id="dup", tool_name="echo"),
                    ToolCall(id="dup", tool_name="echo"),
                ],
                stop_reason="tool_use",
            ),
        ],
    )
    assert _tool_ids(events) == ["dup", "dup_1"]
    assert [call.id for call in assembler.last_result.tool_calls] == ["dup", "dup_1"]


async def test_reserved_ids_from_history_are_not_reused() -> None:
    """续跑或恢复时历史里已有的 ID 先登记，新响应撞上的同样改写；没撞上的原样保留。"""
    assembler = _new_assembler()
    assembler.tool_ids.reserve(["call_0", "call_0_1"])
    events = await _collect(assembler, _call_zero_response("echo", "Weather"))
    assert _tool_ids(events) == ["call_0_2", "call_1"]
    assert [call.id for call in assembler.last_result.tool_calls] == ["call_0_2", "call_1"]


async def test_tool_ids_tracked_per_assembler() -> None:
    """登记跟着装配器（一次运行一个），另一次运行从头开始。"""
    first = _new_assembler()
    await _collect(first, _call_zero_response("echo"))
    other = _new_assembler()
    events = await _collect(other, _call_zero_response("echo"))
    assert _tool_ids(events) == ["call_0"]
