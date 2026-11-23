"""DeltaCoalescer:合并规则(同一归属、同一 block、同一种增量才合并,键为 (type, sub_run_id 或 MAIN, index))
与刷新时机。"""

from core.delta_coalescer import DELTA_FLUSH_CHARS, DELTA_FLUSH_INTERVAL_SECONDS, DeltaCoalescer
from core.events import MAIN, StreamEvent, SubRun, ToolInfo

_SID = 1
_STEP = DELTA_FLUSH_INTERVAL_SECONDS / 10


def _sub(sub_run_id: str, parent_id: str = "tu-1") -> SubRun:
    return SubRun(parent_id, sub_run_id, None, "Explore")


def _text(index: int, text: str, origin=MAIN) -> StreamEvent:
    return StreamEvent.text_delta(origin, _SID, index, text)


def _texts(events) -> list[tuple[str, str | None]]:
    return [(event.type.value, event.text) for event in events]


def test_first_delta_is_emitted_immediately_then_buffered() -> None:
    coalescer = DeltaCoalescer(clock=lambda: 0.0)

    assert _texts(coalescer.feed(_text(0, "你"), now=0.0)) == [("text_delta", "你")]
    assert coalescer.feed(_text(0, "好"), now=_STEP) == []
    assert coalescer.feed(_text(0, "呀"), now=2 * _STEP) == []
    assert coalescer.deadline() == DELTA_FLUSH_INTERVAL_SECONDS
    assert _texts(coalescer.drain(now=3 * _STEP)) == [("text_delta", "好呀")]


def test_interval_and_size_trigger_flush() -> None:
    coalescer = DeltaCoalescer()
    coalescer.feed(_text(0, "a"), now=0.0)

    assert coalescer.feed(_text(0, "b"), now=_STEP) == []
    flushed = coalescer.feed(_text(0, "c"), now=DELTA_FLUSH_INTERVAL_SECONDS + _STEP)
    assert _texts(flushed) == [("text_delta", "bc")]

    big = "x" * DELTA_FLUSH_CHARS
    assert _texts(coalescer.feed(_text(0, big), now=DELTA_FLUSH_INTERVAL_SECONDS + 2 * _STEP)) == [
        ("text_delta", big)
    ]


def test_other_event_flushes_buffer_first_in_order() -> None:
    coalescer = DeltaCoalescer()
    coalescer.feed(_text(0, "a"), now=0.0)
    coalescer.feed(_text(0, "b"), now=_STEP)
    stop = StreamEvent.block_stop(MAIN, _SID, 0)

    out = coalescer.feed(stop, now=2 * _STEP)

    assert [event.type.value for event in out] == ["text_delta", "block_stop"]
    assert out[0].text == "b" and out[1] is stop


def _origin_key(event: StreamEvent) -> str:
    origin = event.origin
    return "main" if origin is MAIN else origin.sub_run_id


def test_merge_key_is_type_subrun_and_index() -> None:
    """主线与子运行 index 相同不合并;两个子运行 index 相同不合并;同一子运行的 text 与 thinking 不合并;
    外层字段除 sub_run_id 外都相同也照样分路(合并键只看 sub_run_id)。"""
    coalescer = DeltaCoalescer()
    sub_a = _sub("run-a")
    sub_b = _sub("run-b")
    coalescer.feed(_text(0, "lead"), now=0.0)

    assert coalescer.feed(_text(0, "x", sub_a), now=_STEP) == []
    out_b = coalescer.feed(_text(0, "y", sub_b), now=2 * _STEP)
    out_index = coalescer.feed(_text(1, "z", sub_b), now=3 * _STEP)
    thinking = StreamEvent.thinking_delta(sub_b, _SID, 1, "想")
    out_kind = coalescer.feed(thinking, now=4 * _STEP)
    out_main = coalescer.feed(_text(1, "主线", MAIN), now=5 * _STEP)
    out_back = coalescer.feed(_text(1, "子运行", sub_b), now=6 * _STEP)

    assert [(_origin_key(e), e.text) for e in out_b] == [("run-a", "x")]
    assert [(_origin_key(e), e.block.index, e.text) for e in out_index] == [("run-b", 0, "y")]
    assert [(e.type.value, e.text) for e in out_kind] == [("text_delta", "z")]
    assert [(e.type.value, _origin_key(e), e.text) for e in out_main] == [
        ("thinking_delta", "run-b", "想")
    ]
    assert [(_origin_key(e), e.block.index, e.text) for e in out_back] == [("main", 1, "主线")]


def test_merged_event_keeps_attribution_and_drops_empty_text() -> None:
    coalescer = DeltaCoalescer()
    sub = SubRun("member:3", "run-a", 3, "审稿人")
    coalescer.feed(StreamEvent.text_delta(sub, _SID, 2, "a"), now=0.0)
    coalescer.feed(StreamEvent.text_delta(sub, _SID, 2, "b"), now=_STEP)

    assert coalescer.feed(StreamEvent.text_delta(sub, _SID, 2, ""), now=2 * _STEP) == []
    (merged,) = coalescer.flush_due(now=DELTA_FLUSH_INTERVAL_SECONDS + _STEP)
    assert merged.origin == sub and merged.block.index == 2
    assert merged.text == "b" and merged.sequence is None
    assert merged.to_dict()["parent_id"] == "member:3"
    assert coalescer.flush_due(now=10.0) == []


def test_tool_events_pass_through_untouched() -> None:
    coalescer = DeltaCoalescer()
    tool = StreamEvent.tool_use(MAIN, _SID, 0, ToolInfo(id="t", name="Read", input={}))

    assert coalescer.feed(tool, now=0.0) == [tool]
    assert coalescer.deadline() is None
