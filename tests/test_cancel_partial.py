"""取消时还原主线未落库消息的纯函数测试:按事件流构造 TurnState,不依赖数据库。"""

import json
from typing import Any

import pytest

from core.events import (
    MAIN,
    BlockType,
    InteractionInfo,
    RunEvent,
    StreamEvent,
    SubRun,
    ToolInfo,
)
from core.run_state import TurnState, fold_all, restore
from harness.domain.prompts.runs import CANCELLED_TOOL_OUTPUT
from runtime.cancel_partial import extract_unsaved_messages
from session.service import MessageDraft, drafts_after

_SID = 7


class _Script:
    """按顺序给事件分配 sequence,产出与订阅方读到的 JSON 同形的 dict。"""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def add(self, event: Any) -> None:
        event.sequence = len(self.events) + 1
        self.events.append(json.loads(json.dumps(event.to_dict(), default=str)))

    def run_started(self) -> None:
        self.add(RunEvent.run_started("t", _SID))

    def run_end(self, status: str) -> None:
        self.add(RunEvent.run_end("t", status))

    def turn_start(self, origin=MAIN, task: str | None = None) -> None:
        self.add(StreamEvent.turn_start(origin, _SID, task=task))

    def text(self, index: int, *chunks: str, close: bool = True, origin=MAIN) -> None:
        self.add(StreamEvent.block_start(origin, _SID, index, BlockType.TEXT))
        for chunk in chunks:
            self.add(StreamEvent.text_delta(origin, _SID, index, chunk))
        if close:
            self.add(StreamEvent.block_stop(origin, _SID, index))

    def thinking(self, index: int, text: str, *, close: bool) -> None:
        self.add(StreamEvent.block_start(MAIN, _SID, index, BlockType.THINKING))
        self.add(StreamEvent.thinking_delta(MAIN, _SID, index, text))
        if close:
            self.add(StreamEvent.block_stop(MAIN, _SID, index))

    def tool_use(self, index: int, tool_id: str, *, complete: bool = True, origin=MAIN) -> None:
        self.add(StreamEvent.block_start(origin, _SID, index, BlockType.TOOL_USE))
        if complete:
            info = ToolInfo(id=tool_id, name="Read", input={"path": f"{tool_id}.txt"})
            self.add(StreamEvent.tool_use(origin, _SID, index, info))
            self.add(StreamEvent.block_stop(origin, _SID, index))

    def tool_result(
        self, tool_id: str, output: str, *, is_error: bool = False, origin=MAIN
    ) -> None:
        info = ToolInfo(id=tool_id, name="Read", output=output, is_error=is_error)
        self.add(StreamEvent.tool_result(origin, _SID, info))

    def state(self) -> TurnState:
        return fold_all(TurnState(), self.events)


def _contents(drafts) -> list[tuple[str, Any]]:
    return [(draft.role, draft.content) for draft in drafts]


def _tool(tool_id: str, output: str, *, is_error: bool = False) -> tuple[str, dict]:
    return (
        "tool",
        {
            "tool_use_id": tool_id,
            "tool_name": "Read",
            "input_args": {"path": f"{tool_id}.txt"},
            "output": output,
            "is_error": is_error,
        },
    )


def _use(tool_id: str) -> dict:
    return {"kind": "tool_use", "id": tool_id, "name": "Read", "input": {"path": f"{tool_id}.txt"}}


def _mid_text() -> _Script:
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "已经写了", "一半", close=False)
    return script


def _mid_tool() -> _Script:
    """第一次调用的工具已完成,第二次调用的工具执行中被取消。"""
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "先读文件")
    script.tool_use(1, "a")
    script.tool_result("a", "内容A")
    script.text(2, "再读一个")
    script.tool_use(3, "b")
    return script


def _parallel() -> _Script:
    """同一次响应里两个工具调用,第一个已完成、第二个执行中被取消。"""
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "并行读取")
    script.tool_use(1, "a")
    script.tool_use(2, "b")
    script.tool_result("a", "内容A")
    return script


def _half_tool_use() -> _Script:
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "准备调用")
    script.tool_use(1, "a", complete=False)
    return script


def test_cancel_mid_text_keeps_streamed_text() -> None:
    drafts = extract_unsaved_messages(_mid_text().state())

    assert _contents(drafts) == [("assistant", [{"kind": "text", "text": "已经写了一半"}])]


def test_cancel_during_tool_execution_pairs_every_tool_use() -> None:
    drafts = extract_unsaved_messages(_mid_tool().state())

    assert _contents(drafts) == [
        ("assistant", [{"kind": "text", "text": "先读文件"}, _use("a")]),
        _tool("a", "内容A"),
        ("assistant", [{"kind": "text", "text": "再读一个"}, _use("b")]),
        _tool("b", CANCELLED_TOOL_OUTPUT, is_error=True),
    ]


def test_parallel_tool_uses_stay_in_one_assistant_message() -> None:
    drafts = extract_unsaved_messages(_parallel().state())

    assert _contents(drafts) == [
        ("assistant", [{"kind": "text", "text": "并行读取"}, _use("a"), _use("b")]),
        _tool("a", "内容A"),
        _tool("b", CANCELLED_TOOL_OUTPUT, is_error=True),
    ]


def test_drafts_carry_the_first_block_offset_of_their_model_call() -> None:
    """每条草稿带它那次模型调用最早的建块 offset（工具结果随所属调用），收尾时与落库水位比较。"""
    script = _mid_tool()
    first_call = next(e["sequence"] for e in script.events if e["type"] == "block_start")
    second_call = [e["sequence"] for e in script.events if e["type"] == "block_start"][2]

    drafts = extract_unsaved_messages(script.state())

    assert [draft.offset for draft in drafts] == [first_call, first_call, second_call, second_call]


def test_watermark_keeps_only_the_model_call_still_in_flight() -> None:
    """第一次调用的消息与工具结果已落库（水位停在工具结果上），只剩第二次调用在途。"""
    script = _mid_tool()
    watermark = next(e["sequence"] for e in script.events if e["type"] == "tool_result")
    drafts = extract_unsaved_messages(script.state())

    assert _contents(drafts_after(drafts, watermark)) == [
        ("assistant", [{"kind": "text", "text": "再读一个"}, _use("b")]),
        _tool("b", CANCELLED_TOOL_OUTPUT, is_error=True),
    ]
    assert drafts_after(drafts, 0) == drafts
    # 没有 offset 的草稿无从判断是否已落库，丢弃。
    assert drafts_after([MessageDraft("assistant", [])], 0) == []


def test_half_streamed_tool_use_is_dropped() -> None:
    drafts = extract_unsaved_messages(_half_tool_use().state())

    assert _contents(drafts) == [("assistant", [{"kind": "text", "text": "准备调用"}])]


def test_no_new_text_creates_no_message() -> None:
    script = _Script()
    script.run_started()
    script.turn_start()
    script.thinking(0, "思考到一半", close=False)
    script.text(1, "  \n", close=False)
    script.tool_use(2, "a", complete=False)

    assert extract_unsaved_messages(script.state()) == []
    empty = _Script()
    empty.run_started()
    assert extract_unsaved_messages(empty.state()) == []


def test_thinking_is_never_saved() -> None:
    script = _Script()
    script.run_started()
    script.turn_start()
    script.thinking(0, "完整的思考", close=True)
    script.text(1, "正文", close=False)
    script.thinking(2, "没想完", close=False)

    drafts = extract_unsaved_messages(script.state())

    assert _contents(drafts) == [("assistant", [{"kind": "text", "text": "正文"}])]


def _awaiting_then_resumed() -> _Script:
    """第一次执行挂起等待交互(已提交),恢复执行写入工具结果后继续输出。"""
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "需要确认")
    script.tool_use(1, "q")
    info = InteractionInfo(
        request_id="r", suspension_id="s", kind="tool_approval", schema_version=1,
        request_payload={},
    )
    script.add(StreamEvent.interaction_request(MAIN, _SID, info))
    script.run_end("awaiting_interaction")
    script.run_started()
    script.tool_result("q", "已批准")
    return script


def test_resume_excludes_blocks_of_committed_execution() -> None:
    resumed = _awaiting_then_resumed()
    # 恢复后尚未开始新的 LLM 调用就被取消:挂起前的块与恢复时的工具结果都已提交。
    assert extract_unsaved_messages(resumed.state()) == []

    resumed.turn_start()
    resumed.text(0, "批准后继续", close=False)
    drafts = extract_unsaved_messages(resumed.state())
    assert _contents(drafts) == [("assistant", [{"kind": "text", "text": "批准后继续"}])]


def test_only_main_blocks_are_restored() -> None:
    """子运行的内容不进消息历史:取消时只还原主线的块,子运行的半截文本与工具调用都不补写。"""
    script = _Script()
    script.run_started()
    script.turn_start()
    script.text(0, "派发子代理")
    script.tool_use(1, "agent")
    sub = SubRun("agent", "run-1", None, "Explore")
    script.turn_start(sub, task="探索")
    script.tool_use(0, "s1", origin=sub)
    script.tool_result("s1", "子运行读到的", origin=sub)
    script.text(1, "子代理的输出", close=False, origin=sub)

    drafts = extract_unsaved_messages(script.state())

    assert _contents(drafts) == [
        ("assistant", [{"kind": "text", "text": "派发子代理"}, _use("agent")]),
        _tool("agent", CANCELLED_TOOL_OUTPUT, is_error=True),
    ]


def test_projection_plus_tail_matches_full_fold() -> None:
    script = _mid_tool()
    head, tail = script.events[:6], script.events[6:]
    projection = fold_all(TurnState(), head).to_dict()

    restored = restore(json.loads(json.dumps(projection)), tail)

    assert extract_unsaved_messages(restored) == extract_unsaved_messages(script.state())


def test_legacy_projection_without_sequence_restores_nothing() -> None:
    data = _mid_text().state().to_dict()
    for block in data["main"]["blocks"]:
        block.pop("sequence")

    assert extract_unsaved_messages(TurnState.from_dict(data)) == []


@pytest.mark.parametrize("factory", [_mid_text, _mid_tool, _parallel, _half_tool_use])
def test_restored_history_encodes_for_both_providers(factory, assert_replayable) -> None:
    drafts = extract_unsaved_messages(factory().state())
    messages = [
        {"role": "user", "content": "第一问"},
        *({"role": draft.role, "content": draft.content} for draft in drafts),
        {"role": "user", "content": "第二问"},
    ]

    assert_replayable(messages)
