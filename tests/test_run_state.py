"""reducer:对每个切分点 k,fold(全部事件) == fold(k 处快照经 JSON 往返, 其后事件)。

事件全部用真实工厂构造并经 JSON 往返,形状与订阅方从 Stream 读到的一致。主线帧不带归属,子运行帧是
subagent_event 外层(docs/stream-attribution-design.md 第 3、6 节);每个场景都进切分点参数化。
"""

import json
from typing import Any

import pytest

from core.events import (
    MAIN,
    BlockType,
    ErrorInfo,
    InteractionInfo,
    RunEvent,
    RuntimeEvent,
    StreamEvent,
    SubRun,
    ToolInfo,
    Usage,
    WorkflowPhase,
    WorkflowProgressInfo,
    WorkflowProgressStatus,
)
from core.run_state import TurnState, fold, fold_all, restore

_SID = 7
_TURN = "turn-reducer"
_RUNNING, _DONE = WorkflowProgressStatus.RUNNING, WorkflowProgressStatus.DONE
_FATAL = ErrorInfo(code="SUBAGENT_RUN_FAILED", message="子代理失败", fatal=True)


def _seq(*events: Any, start: int = 1) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for offset, event in enumerate(events, start=start):
        event.sequence = offset
        out.append(json.loads(json.dumps(event.to_dict(), ensure_ascii=False, default=str)))
    return out


def _text_block(origin: Any, index: int, *parts: str) -> list[Any]:
    return [
        StreamEvent.block_start(origin, _SID, index, BlockType.TEXT),
        *(StreamEvent.text_delta(origin, _SID, index, part) for part in parts),
        StreamEvent.block_stop(origin, _SID, index),
    ]


def _tool_block(origin: Any, index: int, tool_id: str, name: str = "Read") -> list[Any]:
    return [
        StreamEvent.block_start(origin, _SID, index, BlockType.TOOL_USE),
        StreamEvent.tool_use(origin, _SID, index, ToolInfo(id=tool_id, name=name, input={})),
        StreamEvent.block_stop(origin, _SID, index),
    ]


def _result(origin: Any, tool_id: str, output: str, name: str = "Read") -> Any:
    info = ToolInfo(id=tool_id, name=name, output=output, is_error=False)
    return StreamEvent.tool_result(origin, _SID, info)


def _member(agent_id: int, sub_run_id: str, name: str) -> SubRun:
    return SubRun(f"member:{agent_id}", sub_run_id, agent_id, name)


def _member_progress(status: WorkflowProgressStatus, agent_id: int) -> Any:
    info = WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER,
        status=status,
        agent_id=agent_id,
        member_name="成员",
        member_id=f"member:{agent_id}",
    )
    return StreamEvent.workflow_progress(MAIN, _SID, info)


def _merging_event(status: WorkflowProgressStatus) -> Any:
    info = WorkflowProgressInfo(WorkflowPhase.MERGING, status)
    return StreamEvent.workflow_progress(MAIN, _SID, info)


def _plain_text() -> list[dict[str, Any]]:
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        RuntimeEvent.session_ready(_SID, "标题", "running"),
        StreamEvent.turn_start(MAIN, _SID),
        *_text_block(MAIN, 0, "你好", "，世界"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", Usage(input_tokens=3, output_tokens=4)),
        RunEvent.run_end(_TURN, "completed"),
    )


def _thinking() -> list[dict[str, Any]]:
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.block_start(MAIN, _SID, 0, BlockType.THINKING),
        StreamEvent.thinking_delta(MAIN, _SID, 0, "先想"),
        StreamEvent.thinking_delta(MAIN, _SID, 0, "再答"),
        StreamEvent.block_stop(MAIN, _SID, 0),
        *_text_block(MAIN, 1, "答案"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _tool_call() -> list[dict[str, Any]]:
    tool = ToolInfo(id="tu-1", name="Read", input={"path": "a.md"})
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.block_start(MAIN, _SID, 0, BlockType.TOOL_USE),
        StreamEvent.tool_use(MAIN, _SID, 0, tool),
        StreamEvent.block_stop(MAIN, _SID, 0),
        _result(MAIN, "tu-1", "内容"),
        *_text_block(MAIN, 1, "读完了"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _interaction() -> list[dict[str, Any]]:
    """交互挂起后恢复:第二次执行的块 index 从 0 重新编号,tool_result 回挂到上一 segment。"""
    tool = ToolInfo(id="tu-ask", name="Bash", input={"cmd": "ls"})
    request = InteractionInfo(
        request_id="req-1", suspension_id="sus-1", kind="tool_approval", request_payload={"a": 1}
    )
    first = _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_text_block(MAIN, 0, "需要执行命令"),
        StreamEvent.block_start(MAIN, _SID, 1, BlockType.TOOL_USE),
        StreamEvent.tool_use(MAIN, _SID, 1, tool),
        StreamEvent.block_stop(MAIN, _SID, 1),
        StreamEvent.interaction_request(MAIN, _SID, request),
        RunEvent.run_end(_TURN, "awaiting_interaction"),
    )
    second = _seq(
        RunEvent.run_started(_TURN, _SID),
        RuntimeEvent.session_ready(_SID, "标题", "running"),
        _result(MAIN, "tu-ask", "ok", "Bash"),
        StreamEvent.turn_start(MAIN, _SID),
        *_text_block(MAIN, 0, "命令完成"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
        start=len(first) + 70,  # 预留未用的 offset 留下间隙,offset 不要求连续稠密
    )
    return first + second


def _subagent() -> list[dict[str, Any]]:
    """主 Agent 派一个内置子代理:子运行的块与主线的块都从 index 0 编,各在自己的 lane 里。"""
    sub = SubRun("tu-a", "run-9", None, "Explore")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_tool_block(MAIN, 0, "tu-a", "Agent"),
        StreamEvent.turn_start(sub, _SID, task="找文件"),
        *_text_block(sub, 0, "子代理", "报告"),
        StreamEvent.turn_end(sub, _SID, "end_turn", Usage(input_tokens=5, output_tokens=6)),
        _result(MAIN, "tu-a", "报告", "Agent"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _parallel_workflow() -> list[dict[str, Any]]:
    """并行成员交错写事件流,两个成员都有 index 0 的块,汇总在主线上同样从 index 0 编。"""
    a = _member(1, "run-a", "甲")
    b = _member(2, "run-b", "乙")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        _member_progress(_RUNNING, 1),
        _member_progress(_RUNNING, 2),
        StreamEvent.turn_start(a, _SID, task="问题"),
        StreamEvent.turn_start(b, _SID, task="问题"),
        StreamEvent.block_start(a, _SID, 0, BlockType.TEXT),
        StreamEvent.block_start(b, _SID, 0, BlockType.TEXT),
        StreamEvent.text_delta(b, _SID, 0, "乙"),
        StreamEvent.text_delta(a, _SID, 0, "甲"),
        StreamEvent.block_stop(a, _SID, 0),
        StreamEvent.block_stop(b, _SID, 0),
        StreamEvent.turn_end(b, _SID, "end_turn", None),
        _member_progress(_DONE, 2),
        StreamEvent.turn_end(a, _SID, "end_turn", None),
        _member_progress(_DONE, 1),
        _merging_event(_RUNNING),
        *_text_block(MAIN, 0, "汇总"),
        _merging_event(_DONE),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _sibling_duplicate_tool_ids() -> list[dict[str, Any]]:
    """并行成员的模型都从 call_0 编工具 ID,结果交错到达:每个结果只挂自己子运行里的块。"""
    a = _member(1, "run-a", "甲")
    b = _member(2, "run-b", "乙")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        _member_progress(_RUNNING, 1),
        _member_progress(_RUNNING, 2),
        StreamEvent.turn_start(a, _SID, task="问题"),
        StreamEvent.turn_start(b, _SID, task="问题"),
        *_tool_block(a, 0, "call_0"),
        *_tool_block(b, 0, "call_0"),
        _result(a, "call_0", "甲的结果"),
        _result(b, "call_0", "乙的结果"),
        StreamEvent.turn_end(a, _SID, "end_turn", None),
        StreamEvent.turn_end(b, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _subrun_tool_id_equal_to_main() -> list[dict[str, Any]]:
    """子运行里的工具 ID 恰好与主线父卡的 tool.id 相同:两边的结果各挂各的,不串挂。"""
    sub = SubRun("tu-x", "run-9", None, "general-purpose")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_tool_block(MAIN, 0, "tu-x", "Agent"),
        StreamEvent.turn_start(sub, _SID, task="查"),
        *_tool_block(sub, 0, "tu-x"),
        _result(sub, "tu-x", "子运行读到的"),
        StreamEvent.turn_end(sub, _SID, "end_turn", None),
        _result(MAIN, "tu-x", "子代理的报告", "Agent"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _subrun_head_truncated() -> list[dict[str, Any]]:
    """Stream 头部被裁剪:第一帧是子运行的增量,没有 turn_start,也没有父卡。"""
    sub = SubRun("tu-a", "run-9", None, "Explore")
    return _seq(
        StreamEvent.text_delta(sub, _SID, 1, "半截"),
        StreamEvent.block_stop(sub, _SID, 1),
        StreamEvent.turn_end(sub, _SID, "end_turn", None),
        _result(MAIN, "tu-a", "报告", "Agent"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
        start=30,
    )


def _subrun_error() -> list[dict[str, Any]]:
    """子运行失败:它的 error 进它自己的 errors 并收口,主线另发自己的 error。"""
    sub = SubRun("tu-a", "run-9", None, "Explore")
    failed = ToolInfo(id="tu-a", name="Agent", output="子代理失败", is_error=True)
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_tool_block(MAIN, 0, "tu-a", "Agent"),
        StreamEvent.turn_start(sub, _SID, task="找文件"),
        *_text_block(sub, 0, "找到一半"),
        StreamEvent.error_event(sub, _SID, _FATAL),
        StreamEvent.tool_result(MAIN, _SID, failed),
        StreamEvent.error_event(
            MAIN, _SID, ErrorInfo(code="TURN_FAILED", message="回合失败", fatal=True)
        ),
        RunEvent.run_end(_TURN, "failed"),
    )


def _cancelled_mid_subrun() -> list[dict[str, Any]]:
    """子运行正在输出时用户点停止:子运行与父卡都没有收尾帧,run_end 收口子运行。"""
    sub = SubRun("tu-a", "run-9", None, "Explore")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_tool_block(MAIN, 0, "tu-a", "Agent"),
        StreamEvent.turn_start(sub, _SID, task="找文件"),
        StreamEvent.block_start(sub, _SID, 0, BlockType.TEXT),
        StreamEvent.text_delta(sub, _SID, 0, "找到一半"),
        RunEvent.run_end(_TURN, "interrupted", cancelled=True),
    )


def _progress(phase: WorkflowPhase, status: WorkflowProgressStatus, agent_id: int | None) -> Any:
    info = WorkflowProgressInfo(phase=phase, status=status, agent_id=agent_id, member_name="成员")
    return StreamEvent.workflow_progress(MAIN, _SID, info)


def _routing_workflow() -> list[dict[str, Any]]:
    """路由模式:routing 节点按 phase 去重(done 带被选成员的 agent_id 但不带 member_id),成员节点按 member_id。"""
    chosen = _member(12, "run-201", "审稿人")
    routing = WorkflowPhase.ROUTING
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        _progress(routing, _RUNNING, None),
        _progress(routing, _DONE, 12),
        _member_progress(_RUNNING, 12),
        StreamEvent.turn_start(chosen, _SID, task="问题"),
        *_text_block(chosen, 0, "审完"),
        StreamEvent.turn_end(chosen, _SID, "end_turn", None),
        _member_progress(_DONE, 12),
        *_text_block(MAIN, 0, "审完"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _tasks_and_error() -> list[dict[str, Any]]:
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        RuntimeEvent.task_snapshot(_SID, [], "baseline"),
        StreamEvent.turn_start(MAIN, _SID),
        RuntimeEvent.task_snapshot(_SID, [{"id": 1, "subject": "任务一"}], "created"),
        *_text_block(MAIN, 0, "半截"),
        StreamEvent.error_event(
            MAIN, _SID, ErrorInfo(code="LLM_FAILED", message="模型失败", fatal=True)
        ),
        RunEvent.run_end(_TURN, "failed"),
    )


def _resumed_parallel_workflow(*, with_lanes: bool = True) -> list[dict[str, Any]]:
    """并行成员交错写事件流：乙先流出半截，甲随后完成（结束水位 9）；执行在乙半路死掉，续跑以新的运行重跑乙。

    with_lanes=False 时 run_resumed 不带 sub_run_watermarks,子运行一律按回合的水位丢弃。
    """
    first = _member(1, "run-1", "甲")
    second = _member(2, "run-2", "乙")
    rerun = _member(2, "run-3", "乙")
    lanes = {"run-1": 9, "run-2": 0} if with_lanes else None
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.turn_start(second, _SID, task="问题"),
        StreamEvent.block_start(second, _SID, 0, BlockType.TEXT),
        StreamEvent.text_delta(second, _SID, 0, "乙的半截"),
        StreamEvent.turn_start(first, _SID, task="问题"),
        *_text_block(first, 0, "甲的结论"),
        StreamEvent.turn_end(first, _SID, "end_turn", None),
        RunEvent.run_started(_TURN, _SID),
        RunEvent.run_resumed(_TURN, attempt=2, watermark=9, sub_run_watermarks=lanes),
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.turn_start(rerun, _SID, task="问题"),
        *_text_block(rerun, 0, "乙重跑的结论"),
        StreamEvent.turn_end(rerun, _SID, "end_turn", None),
        *_text_block(MAIN, 0, "汇总"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _lead_resume_settled_subrun() -> list[dict[str, Any]]:
    """主 Agent 续跑(不带 sub_run_watermarks):子运行已成功、父调用结果没提交就中断(水位停在父卡);
    续跑对账直接补发父卡的结果,子运行流出的块都在回合水位之后、被丢掉,项保留(空壳)。"""
    sub = SubRun("toolu_01A", "run-31", None, "Explore")
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        *_text_block(MAIN, 0, "我派一个子代理去查"),
        *_tool_block(MAIN, 1, "toolu_01A", "Agent"),
        StreamEvent.turn_start(sub, _SID, task="查"),
        *_tool_block(sub, 0, "toolu_S1", "Grep"),
        _result(sub, "toolu_S1", "命中", "Grep"),
        *_text_block(sub, 1, "共 12 处"),
        StreamEvent.turn_end(sub, _SID, "end_turn", None),
        RunEvent.run_started(_TURN, _SID),
        RunEvent.run_resumed(_TURN, attempt=2, watermark=8),
        RuntimeEvent.session_ready(_SID, "标题", "running"),
        _result(MAIN, "toolu_01A", "共 12 处", "Agent"),
        StreamEvent.turn_start(MAIN, _SID),
        *_text_block(MAIN, 0, "查完了"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


def _input_claimed() -> list[dict[str, Any]]:
    """排队的发言在第二个轮次边界被认领（消息 21、落库水位即 input_claimed 的 sequence 6）；之后在模型调用中途崩溃续跑。"""
    return _seq(
        RunEvent.run_started(_TURN, _SID),
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.tool_use(MAIN, _SID, 0, ToolInfo(id="t1", name="echo", input={"text": "a"})),
        StreamEvent.block_stop(MAIN, _SID, 0),
        StreamEvent.tool_result(MAIN, _SID, ToolInfo(id="t1", name="echo", output="a")),
        RuntimeEvent.input_claimed(_SID, _TURN, 21, [8, 9], ["c-8", None]),
        *_text_block(MAIN, 1, "半截"),
        RunEvent.run_started(_TURN, _SID),
        RunEvent.run_resumed(_TURN, attempt=2, watermark=6),
        *_text_block(MAIN, 1, "重新答完"),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
        RunEvent.run_end(_TURN, "completed"),
    )


SEQUENCES = {
    "input_claimed": _input_claimed,
    "plain_text": _plain_text,
    "thinking": _thinking,
    "tool_call": _tool_call,
    "interaction": _interaction,
    "subagent": _subagent,
    "parallel_workflow": _parallel_workflow,
    "sibling_duplicate_tool_ids": _sibling_duplicate_tool_ids,
    "subrun_tool_id_equal_to_main": _subrun_tool_id_equal_to_main,
    "subrun_head_truncated": _subrun_head_truncated,
    "subrun_error": _subrun_error,
    "cancelled_mid_subrun": _cancelled_mid_subrun,
    "routing_workflow": _routing_workflow,
    "resumed_parallel_workflow": _resumed_parallel_workflow,
    "resumed_without_sub_run_watermarks": lambda: _resumed_parallel_workflow(with_lanes=False),
    "lead_resume_settled_subrun": _lead_resume_settled_subrun,
    "tasks_and_error": _tasks_and_error,
}


def _roundtrip(state: TurnState) -> TurnState:
    return TurnState.from_dict(json.loads(json.dumps(state.to_dict(), ensure_ascii=False)))


def _sub_runs(state: TurnState) -> dict[str, Any]:
    return {run.sub_run_id: run for run in state.sub_runs}


@pytest.mark.parametrize("name", sorted(SEQUENCES))
def test_snapshot_at_every_split_point_equals_full_fold(name: str) -> None:
    events = SEQUENCES[name]()
    full = fold_all(TurnState(), events)

    assert _roundtrip(full) == full
    for k in range(len(events) + 1):
        snapshot = _roundtrip(fold_all(TurnState(), events[:k]))
        assert fold_all(snapshot, events[k:]) == full, f"切分点 {k}"
        # restore 与订阅方一致:projection 之后还带着已折叠过的事件,也不会重复折叠。
        assert restore(snapshot.to_dict(), events) == full, f"restore 切分点 {k}"


def test_plain_text_state_shape() -> None:
    state = fold_all(TurnState(), _plain_text()).to_dict()

    assert state["status"] == "completed" and state["truncated"] is False
    assert state["session"]["title"] == "标题"
    main = state["main"]
    assert main["in_turn"] is False and main["usage"]["output_tokens"] == 4
    assert [(b["kind"], b["text"], b["closed"]) for b in main["blocks"]] == [
        ("text", "你好，世界", True)
    ]
    assert state["sub_runs"] == [] and state["errors"] == []


def test_snapshot_round_trip_main_and_sub_runs() -> None:
    """快照键序固定;main 与 sub_runs 经 JSON 往返后与折叠结果相等。"""
    state = fold_all(TurnState(), _subagent())
    data = state.to_dict()

    assert list(data) == [
        "turn_id",
        "session_id",
        "status",
        "cancelled",
        "execution_start_offset",
        "run_end",
        "last_offset",
        "truncated",
        "session",
        "tasks",
        "interaction",
        "workflow",
        "errors",
        "main",
        "sub_runs",
        "inputs",
    ]
    assert list(data["main"]) == ["segment", "in_turn", "usage", "stop_reason", "blocks"]
    (run,) = data["sub_runs"]
    assert list(run) == [
        "sub_run_id",
        "parent_id",
        "agent_id",
        "agent_name",
        "task",
        "in_turn",
        "usage",
        "stop_reason",
        "errors",
        "blocks",
    ]
    assert {key: run[key] for key in list(run)[:6]} == {
        "sub_run_id": "run-9",
        "parent_id": "tu-a",
        "agent_id": None,
        "agent_name": "Explore",
        "task": "找文件",
        "in_turn": False,
    }
    assert run["stop_reason"] == "end_turn" and run["usage"]["output_tokens"] == 6
    assert _roundtrip(state) == state


def test_subrun_blocks_carry_no_segment() -> None:
    data = fold_all(TurnState(), _subagent()).to_dict()

    (main_block,) = data["main"]["blocks"]
    assert list(main_block) == [
        "segment",
        "index",
        "kind",
        "text",
        "closed",
        "tool",
        "result",
        "sequence",
        "result_sequence",
    ]
    (sub_block,) = data["sub_runs"][0]["blocks"]
    assert list(sub_block) == list(main_block)[1:]
    assert (sub_block["index"], sub_block["text"], sub_block["closed"]) == (0, "子代理报告", True)
    # 父卡的结果挂在主线自己的块上。
    assert main_block["result"]["output"] == "报告"


def test_interaction_resume_keeps_segments_and_attaches_result() -> None:
    events = _interaction()
    suspended = fold_all(TurnState(), events[:10])
    assert suspended.status == "awaiting_interaction"
    assert suspended.interaction is not None and suspended.interaction["kind"] == "tool_approval"

    state = fold_all(TurnState(), events)
    assert state.status == "completed" and state.interaction is None
    blocks = state.main.blocks
    assert [(b.segment, b.index, b.kind) for b in blocks] == [
        (1, 0, "text"),
        (1, 1, "tool_use"),
        (2, 0, "text"),
    ]
    assert blocks[1].result is not None and blocks[1].result["output"] == "ok"
    assert state.execution_start_offset == events[10]["sequence"]


def test_parallel_members_same_index_do_not_collide() -> None:
    """两个成员与主线都有 index 0 的块:按 sub_run_id 各自折叠,文本互不串。"""
    state = fold_all(TurnState(), _parallel_workflow())

    texts = {run.sub_run_id: [block.text for block in run.blocks] for run in state.sub_runs}
    assert texts == {"run-a": ["甲"], "run-b": ["乙"]}
    assert [(run.parent_id, run.agent_id, run.agent_name) for run in state.sub_runs] == [
        ("member:1", 1, "甲"),
        ("member:2", 2, "乙"),
    ]
    assert [block.text for block in state.main.blocks] == ["汇总"]


def test_workflow_member_node_carries_member_id() -> None:
    """成员节点带 member_id 并按它去重(running 与 done 合成一个节点,位置不变);汇总节点按 phase。"""
    state = fold_all(TurnState(), _parallel_workflow())

    assert [(n["phase"], n.get("member_id"), n["status"]) for n in state.workflow] == [
        ("member", "member:1", "done"),
        ("member", "member:2", "done"),
        ("merging", None, "done"),
    ]
    # 成员节点的 member_id 就是挂在它下面的子运行的 parent_id。
    members = {n["member_id"] for n in state.workflow if n["phase"] == "member"}
    assert members == {run.parent_id for run in state.sub_runs}

    routed = fold_all(TurnState(), _routing_workflow())
    assert [(n["phase"], n.get("agent_id"), n.get("member_id")) for n in routed.workflow] == [
        ("routing", 12, None),
        ("member", 12, "member:12"),
    ]
    assert [run.parent_id for run in routed.sub_runs] == ["member:12"]


def test_sibling_subruns_duplicate_tool_ids_attach_within_own_run() -> None:
    state = fold_all(TurnState(), _sibling_duplicate_tool_ids())

    results = {
        run.sub_run_id: [(block.tool["id"], block.result["output"]) for block in run.blocks]
        for run in state.sub_runs
    }
    assert results == {"run-a": [("call_0", "甲的结果")], "run-b": [("call_0", "乙的结果")]}
    assert all(block.index >= 0 for run in state.sub_runs for block in run.blocks)


def test_subrun_tool_id_equal_to_main_tool_id_not_cross_attached() -> None:
    state = fold_all(TurnState(), _subrun_tool_id_equal_to_main())

    (main_block,) = state.main.blocks
    assert (main_block.tool["name"], main_block.result["output"]) == ("Agent", "子代理的报告")
    (sub_block,) = state.sub_runs[0].blocks
    assert (sub_block.tool["name"], sub_block.result["output"]) == ("Read", "子运行读到的")


def test_subrun_first_seen_without_turn_start_builds_entry() -> None:
    """头部被裁剪:按外层字段建项,task 为 null,见到非终止帧时 in_turn 为 true,最终由 turn_end 收口。"""
    events = _subrun_head_truncated()

    running = fold_all(TurnState(), events[:1])
    assert running.truncated is True
    (run,) = running.sub_runs
    assert (run.sub_run_id, run.parent_id, run.agent_id, run.agent_name) == (
        "run-9",
        "tu-a",
        None,
        "Explore",
    )
    assert run.task is None and run.in_turn is True
    assert [(b.index, b.text) for b in run.blocks] == [(1, "半截")]

    (ended,) = fold_all(TurnState(), events).sub_runs
    assert ended.in_turn is False and ended.stop_reason == "end_turn" and ended.task is None
    # 父卡也在裁剪掉的头部里:主线的结果落成孤儿块,不去子运行里找。
    (orphan,) = fold_all(TurnState(), events).main.blocks
    assert orphan.index == -1 and orphan.result["output"] == "报告"

    # 首帧就是终止帧:同样建项,随即按 turn_end / error 收口。
    sub = SubRun("tu-b", "run-10", 3, "写手")
    only_end = fold_all(TurnState(), _seq(StreamEvent.turn_end(sub, _SID, "end_turn", None)))
    assert [(r.task, r.in_turn, r.stop_reason) for r in only_end.sub_runs] == [
        (None, False, "end_turn")
    ]
    only_error = fold_all(TurnState(), _seq(StreamEvent.error_event(sub, _SID, _FATAL)))
    assert [(r.in_turn, len(r.errors)) for r in only_error.sub_runs] == [(False, 1)]
    assert only_error.errors == ()


def test_subrun_error_closes_subrun_and_stays_out_of_main_errors() -> None:
    state = fold_all(TurnState(), _subrun_error())

    (run,) = state.sub_runs
    assert run.in_turn is False and run.stop_reason is None
    assert [item["error"]["code"] for item in run.errors] == ["SUBAGENT_RUN_FAILED"]
    assert all(set(item) == {"error", "sequence"} for item in run.errors)
    assert [item["error"]["code"] for item in state.errors] == ["TURN_FAILED"]
    assert all(set(item) == {"error", "sequence"} for item in state.errors)
    assert [b.text for b in run.blocks] == ["找到一半"]
    assert state.main.blocks[0].result["is_error"] is True


def test_run_end_closes_open_subruns() -> None:
    """取消时子运行不发终止帧:run_end 只把它的 in_turn 置为 false(不动块与 stop_reason),主线不动。"""
    events = _cancelled_mid_subrun()
    before = fold_all(TurnState(), events[:-1])
    assert before.sub_runs[0].in_turn is True

    state = fold_all(TurnState(), events)
    (run,) = state.sub_runs
    assert run.in_turn is False and run.stop_reason is None and run.errors == ()
    assert [(b.text, b.closed) for b in run.blocks] == [("找到一半", False)]
    assert state.main == before.main and state.main.in_turn is True
    assert state.status == "interrupted" and state.cancelled is True


def test_run_resumed_closes_open_subruns_and_folds_sub_run_watermarks() -> None:
    """乙的半截落在回合水位之前，只按回合水位丢不掉；按 sub_run_id 取自己的水位：没结束的乙整段丢弃并收口，
    已结束的甲保留；项本身都保留。"""
    events = _resumed_parallel_workflow()
    state = fold_all(TurnState(), events)

    runs = _sub_runs(state)
    assert {key: [b.text for b in run.blocks] for key, run in runs.items()} == {
        "run-2": [],
        "run-1": ["甲的结论"],
        "run-3": ["乙重跑的结论"],
    }
    assert [b.text for b in state.main.blocks] == ["汇总"]
    assert runs["run-2"].in_turn is False and runs["run-2"].stop_reason is None
    assert runs["run-1"].stop_reason == "end_turn"

    resumed_at = next(i for i, e in enumerate(events) if e["type"] == "run_resumed")
    folded = fold_all(TurnState(), events[: resumed_at + 1])
    assert [(run.sub_run_id, run.in_turn) for run in folded.sub_runs] == [
        ("run-2", False),
        ("run-1", False),
    ]


def test_resume_without_sub_run_watermarks_drops_by_turn_watermark() -> None:
    """run_resumed 没有 sub_run_watermarks 时子运行按回合的水位丢弃：乙的半截在水位之前，会留下来。"""
    state = fold_all(TurnState(), _resumed_parallel_workflow(with_lanes=False))

    second = _sub_runs(state)["run-2"]
    assert [b.text for b in second.blocks] == ["乙的半截"]
    assert second.in_turn is False


def test_lead_resume_without_sub_run_watermarks_drops_by_turn_watermark() -> None:
    """主 Agent 续跑不带子运行水位:子运行的块都在回合水位之后,整段丢弃;项保留,stop_reason 仍是 end_turn,
    父卡的结果由续跑补发、挂回上一次执行的父卡(父卡在水位之内,保留)。"""
    state = fold_all(TurnState(), _lead_resume_settled_subrun())

    (run,) = state.sub_runs
    assert (run.sub_run_id, run.parent_id, run.blocks) == ("run-31", "toolu_01A", ())
    assert run.in_turn is False and run.stop_reason == "end_turn" and run.task == "查"
    assert [(b.segment, b.index, b.kind) for b in state.main.blocks] == [
        (1, 0, "text"),
        (1, 1, "tool_use"),
        (2, 0, "text"),
    ]
    assert state.main.blocks[1].result["output"] == "共 12 处"


def test_input_claimed_is_recorded_and_survives_run_resumed() -> None:
    """认领随消息落库（sequence 不大于落库水位）：快照记下它，续跑折叠只丢上一次尝试没落库的半截。"""
    state = fold_all(TurnState(), _input_claimed()).to_dict()

    assert state["inputs"] == [
        {"message_id": 21, "input_ids": [8, 9], "client_input_ids": ["c-8", None], "sequence": 6}
    ]
    main = state["main"]
    assert [(b["kind"], b["text"]) for b in main["blocks"]] == [
        ("tool_use", ""),
        ("text", "重新答完"),
    ]
    assert main["blocks"][0]["result"]["output"] == "a"


def test_input_claimed_without_client_ids_folds_parallel_nulls() -> None:
    """带客户端发言ID之前写下的 input_claimed 没有 client_input_ids：快照按「没有提供」补齐，与 input_ids 平行。"""
    legacy = _input_claimed()
    for event in legacy:
        if event["type"] == "input_claimed":
            event["data"].pop("client_input_ids")

    state = fold_all(TurnState(), legacy).to_dict()

    assert state["inputs"] == [
        {"message_id": 21, "input_ids": [8, 9], "client_input_ids": [None, None], "sequence": 6}
    ]


def test_tasks_and_error_are_recorded() -> None:
    state = fold_all(TurnState(), _tasks_and_error())

    assert state.status == "failed"
    assert state.tasks == [{"id": 1, "subject": "任务一"}]
    assert [item["error"]["code"] for item in state.errors] == ["LLM_FAILED"]
    assert state.main.blocks[0].text == "半截"


def test_duplicate_and_late_events_are_ignored() -> None:
    events = _plain_text()
    state = fold_all(TurnState(), events)

    assert fold(state, events[3]) == state
    stale_end = {"type": "run_end", "turn_id": _TURN, "status": "interrupted", "sequence": 2}
    assert fold(state, stale_end) == state


def test_missing_stream_head_marks_truncated_and_keeps_text() -> None:
    events = _plain_text()
    state = fold_all(TurnState(), events[5:])

    assert state.truncated is True
    assert state.main.blocks[0].text == "，世界"
    assert state.status == "completed"
