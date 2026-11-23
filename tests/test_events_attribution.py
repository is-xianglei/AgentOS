"""StreamEvent 归属的线路契约（docs/stream-attribution-design.md 第 3 节）。

主线帧不带归属；子运行帧包进 subagent_event 外层，parent_id、sub_run_id、agent_id、agent_name 每帧都带、
键序固定；非法的归属与字段组合在构造期抛错。末段跑真实 SubAgentRunner.run（ReAct 循环打桩），
验证运行器给出的外层字段：父键取父调用的 tool_use id，sub_run_id 取运行记录，显示名取 spec.public_name。
"""

from typing import Any
from uuid import uuid4

import pytest

from core.events import (
    MAIN,
    ORCHESTRATOR_ACTOR,
    BlockType,
    ErrorInfo,
    EventType,
    InteractionInfo,
    RunEvent,
    StreamEvent,
    SubRun,
    ToolInfo,
    Usage,
    WorkflowPhase,
    WorkflowProgressInfo,
    WorkflowProgressStatus,
)
from harness.app.ports import ModelTurnResult
from harness.app.subagent_catalog import get_subagent_spec
from harness.domain.roles.subagent import AgentType, SubAgentSpec
from tests.fixtures.harness_factory import (
    agent_call,
    install_unit_of_work,
    make_subagent_runner,
    root_fence,
)
from tests.fixtures.run_sync_session import RunSyncSession, ScriptUnitOfWork
from tests.fixtures.subagent_runs import RecordingRunRepo

_SID = 42
_TURN = uuid4()
_ROOT: dict[str, Any] = {"fence": root_fence(_TURN), "parent": agent_call(_TURN)}

_EXPLORE = SubRun("toolu_01A", "run-31", None, "Explore")
_MEMBER = SubRun("member:12", "run-102", 12, "审稿人")
_OUTER_KEYS = [
    "type",
    "sub_type",
    "session_id",
    "sequence",
    "parent_id",
    "sub_run_id",
    "agent_id",
    "agent_name",
]
_FATAL = ErrorInfo(code="SUBAGENT_RUN_FAILED", message="失败", fatal=True)


def _member_progress(status: WorkflowProgressStatus = WorkflowProgressStatus.RUNNING) -> Any:
    return WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER,
        status=status,
        agent_id=12,
        member_name="审稿人",
        member_id="member:12",
    )


def _frames(origin: Any) -> list[StreamEvent]:
    """子运行可以产出的全部事件类型，每种一个（子运行的 turn_start 带 task，主线的不带）。"""
    tool = ToolInfo(id="toolu_9", name="Read", input={"path": "README.md"})
    task = "审一遍" if isinstance(origin, SubRun) else None
    return [
        StreamEvent.turn_start(origin, _SID, task=task),
        StreamEvent.block_start(origin, _SID, 0, BlockType.THINKING),
        StreamEvent.thinking_delta(origin, _SID, 0, "想"),
        StreamEvent.text_delta(origin, _SID, 0, "写"),
        StreamEvent.block_stop(origin, _SID, 0),
        StreamEvent.tool_use(origin, _SID, 1, tool),
        StreamEvent.tool_result(
            origin, _SID, ToolInfo(id="toolu_9", name="Read", output="内容", is_error=False)
        ),
        StreamEvent.turn_end(origin, _SID, "end_turn", Usage(input_tokens=1, output_tokens=2)),
        StreamEvent.error_event(origin, _SID, _FATAL),
    ]


def _main_frames() -> list[StreamEvent]:
    """主线的全部 11 种事件，每种一个。"""
    tool = ToolInfo(id="toolu_01A", name="Agent", input={"prompt": "查"})
    request = InteractionInfo(request_id="r", suspension_id="s", kind="tool_approval")
    return [
        StreamEvent.turn_start(MAIN, _SID),
        StreamEvent.block_start(MAIN, _SID, 0, BlockType.TEXT),
        StreamEvent.thinking_delta(MAIN, _SID, 0, "想"),
        StreamEvent.text_delta(MAIN, _SID, 0, "我先查一下"),
        StreamEvent.block_stop(MAIN, _SID, 0),
        StreamEvent.tool_use(MAIN, _SID, 1, tool),
        StreamEvent.tool_result(MAIN, _SID, ToolInfo(id="toolu_01A", name="Agent", output="报告")),
        StreamEvent.interaction_request(MAIN, _SID, request),
        StreamEvent.error_event(MAIN, _SID, ErrorInfo(code="LLM_FAILED", message="失败")),
        StreamEvent.workflow_progress(MAIN, _SID, _member_progress()),
        StreamEvent.turn_end(MAIN, _SID, "end_turn", None),
    ]


def test_main_frames_carry_no_attribution() -> None:
    """主线帧没有 actor、sub_type 与外层字段：type、session_id、sequence 之后直接是载荷。"""
    frames = _main_frames()
    assert {event.type for event in frames} == set(EventType)
    for sequence, event in enumerate(frames, start=1):
        event.sequence = sequence
        data = event.to_dict()
        assert data["type"] == event.type.value
        assert list(data)[:3] == ["type", "session_id", "sequence"]
        for key in ("actor", "sub_type", "parent_id", "sub_run_id", "agent_id", "agent_name"):
            assert key not in data
        assert "task" not in data

    text = frames[3]
    assert text.to_dict() == {
        "type": "text_delta",
        "session_id": _SID,
        "sequence": 4,
        "block": {"index": 0},
        "text": "我先查一下",
    }


def test_subrun_frame_outer_fields_present_and_ordered() -> None:
    """每帧都带四个外层字段且键序固定；内置子代理的 agent_id 为 null 但键照样输出；载荷与主线同名事件逐字相同。"""
    for origin in (_EXPLORE, _MEMBER):
        for sequence, (event, main) in enumerate(
            zip(_frames(origin), _frames(MAIN), strict=True), start=1
        ):
            event.sequence = sequence
            main.sequence = sequence
            data = event.to_dict()
            assert list(data)[: len(_OUTER_KEYS)] == _OUTER_KEYS
            assert data["type"] == "subagent_event"
            assert data["sub_type"] == event.type.value
            assert data["parent_id"] == origin.parent_id
            assert data["sub_run_id"] == origin.sub_run_id
            assert data["agent_id"] == origin.agent_id
            assert data["agent_name"] == origin.agent_name
            payload = {key: value for key, value in data.items() if key not in _OUTER_KEYS}
            main_data = main.to_dict()
            main_payload = {
                key: value
                for key, value in main_data.items()
                if key not in {"type", "session_id", "sequence"}
            }
            if event.type is EventType.TURN_START:
                assert payload == {"task": "审一遍"}
                assert main_payload == {}
            else:
                assert list(payload.items()) == list(main_payload.items())

    builtin = StreamEvent.text_delta(_EXPLORE, _SID, 0, "正在检索")
    builtin.sequence = 17
    assert builtin.to_dict() == {
        "type": "subagent_event",
        "sub_type": "text_delta",
        "session_id": _SID,
        "sequence": 17,
        "parent_id": "toolu_01A",
        "sub_run_id": "run-31",
        "agent_id": None,
        "agent_name": "Explore",
        "block": {"index": 0},
        "text": "正在检索",
    }


def test_subrun_turn_start_carries_task_only_there() -> None:
    start = StreamEvent.turn_start(_EXPLORE, _SID, task="找出所有读取 actor 的模块")
    assert start.to_dict()["task"] == "找出所有读取 actor 的模块"
    assert list(start.to_dict()) == [*_OUTER_KEYS[:3], *_OUTER_KEYS[4:], "task"]

    with pytest.raises(ValueError, match="必须携带 task"):
        StreamEvent.turn_start(_EXPLORE, _SID)
    with pytest.raises(ValueError, match="主线事件不得携带 task"):
        StreamEvent.turn_start(MAIN, _SID, task="主线没有任务")
    # 工厂只给 turn_start 开了 task;直接构造其他类型带 task 同样被拦下。
    with pytest.raises(ValueError, match="只有子运行的 turn_start"):
        StreamEvent(type=EventType.TEXT_DELTA, origin=_EXPLORE, session_id=_SID, task="多余")


def test_subrun_rejects_forbidden_sub_types() -> None:
    request = InteractionInfo(request_id="r", suspension_id="s", kind="tool_approval")
    with pytest.raises(ValueError, match="interaction_request"):
        StreamEvent.interaction_request(_EXPLORE, _SID, request)
    with pytest.raises(ValueError, match="workflow_progress"):
        StreamEvent.workflow_progress(_MEMBER, _SID, _member_progress())


def test_subrun_error_must_be_fatal() -> None:
    with pytest.raises(ValueError, match="fatal"):
        StreamEvent.error_event(
            _EXPLORE, _SID, ErrorInfo(code="SUBAGENT_RUN_FAILED", message="失败", fatal=False)
        )
    # 主线的 error 可以不是终止错误。
    StreamEvent.error_event(MAIN, _SID, ErrorInfo(code="WARN", message="提示", fatal=False))


def test_subrun_rejects_empty_keys() -> None:
    with pytest.raises(ValueError, match="parent_id"):
        SubRun("", "run-1", None, "Explore")
    with pytest.raises(ValueError, match="sub_run_id"):
        SubRun("toolu_1", "", None, "Explore")
    with pytest.raises(ValueError, match="agent_name"):
        SubRun("toolu_1", "run-1", None, "")
    # agent_id 为空是内置子代理的合法取值。
    assert SubRun("toolu_1", "run-1", None, "Explore").agent_id is None


def test_stream_event_rejects_internal_actor_as_origin() -> None:
    """内部 Actor 不是归属：误把它当归属传进工厂，构造即抛错，不会静默序列化成主线帧。"""
    with pytest.raises(TypeError, match="归属"):
        StreamEvent.turn_end(ORCHESTRATOR_ACTOR, _SID, "end_turn", None)  # type: ignore[arg-type]


def test_internal_actor_keeps_only_role_and_name() -> None:
    assert ORCHESTRATOR_ACTOR.role.value == "orchestrator"
    assert ORCHESTRATOR_ACTOR.name == "orchestrator"
    assert [field for field in ORCHESTRATOR_ACTOR.__dataclass_fields__] == ["role", "name"]


def test_run_resumed_serializes_sub_run_watermarks() -> None:
    event = RunEvent.run_resumed(
        "turn-1", attempt=2, watermark=57, sub_run_watermarks={"run-101": 57, "run-102": 0}
    )
    event.sequence = 80
    assert event.to_dict() == {
        "type": "run_resumed",
        "turn_id": "turn-1",
        "attempt": 2,
        "watermark": 57,
        "sub_run_watermarks": {"run-101": 57, "run-102": 0},
        "sequence": 80,
    }
    # 主 Agent 续跑不带子运行水位，键不输出。
    lead = RunEvent.run_resumed("turn-1", attempt=2, watermark=10).to_dict()
    assert lead == {"type": "run_resumed", "turn_id": "turn-1", "attempt": 2, "watermark": 10}


# ---------- workflow_progress ----------


def test_workflow_progress_event_serialization() -> None:
    info = WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER,
        status=WorkflowProgressStatus.RUNNING,
        agent_id=2,
        member_name="审稿人",
        ordinal=2,
        total=3,
        member_id="member:2",
    )
    event = StreamEvent.workflow_progress(MAIN, _SID, info)
    assert event.type is EventType.WORKFLOW_PROGRESS
    assert event.to_dict() == {
        "type": "workflow_progress",
        "session_id": _SID,
        "progress": {
            "phase": "member",
            "status": "running",
            "agent_id": 2,
            "member_name": "审稿人",
            "ordinal": 2,
            "total": 3,
            "member_id": "member:2",
        },
    }


def test_workflow_progress_info_omits_none_fields() -> None:
    routing_done = WorkflowProgressInfo(
        phase=WorkflowPhase.ROUTING,
        status=WorkflowProgressStatus.DONE,
        agent_id=3,
        member_name="总结者",
    )
    assert routing_done.to_dict() == {
        "phase": "routing",
        "status": "done",
        "agent_id": 3,
        "member_name": "总结者",
    }
    merging = WorkflowProgressInfo(
        phase=WorkflowPhase.MERGING, status=WorkflowProgressStatus.FAILED
    )
    assert merging.to_dict() == {"phase": "merging", "status": "failed"}


def test_member_progress_requires_agent_id() -> None:
    """member 阶段缺 agent_id 在构造期即被拦下,不会流到前端状态机;有 member_name 也救不回。"""
    with pytest.raises(ValueError, match="agent_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MEMBER, status=WorkflowProgressStatus.RUNNING, member_id="member:1"
        )
    with pytest.raises(ValueError, match="agent_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MEMBER,
            status=WorkflowProgressStatus.FAILED,
            member_name="审稿人",
            member_id="member:1",
        )


def test_member_progress_requires_member_id() -> None:
    """member 阶段必带 member_id(成员卡的父键);routing / merging 不是成员节点,不得带。"""
    with pytest.raises(ValueError, match="member_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MEMBER, status=WorkflowProgressStatus.RUNNING, agent_id=2
        )
    with pytest.raises(ValueError, match="member_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MEMBER,
            status=WorkflowProgressStatus.RUNNING,
            agent_id=2,
            member_id="",
        )
    with pytest.raises(ValueError, match="routing 阶段.*member_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.ROUTING,
            status=WorkflowProgressStatus.DONE,
            agent_id=2,
            member_id="member:2",
        )
    with pytest.raises(ValueError, match="merging 阶段.*member_id"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MERGING, status=WorkflowProgressStatus.RUNNING, member_id="member:2"
        )


def test_member_failed_progress_allows_missing_member_name() -> None:
    """配置期失败(成员停用/软删/不存在)拿不到 Agent 名:只带 agent_id 与 member_id 合法,序列化不出 member_name 键。"""
    failed = WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER,
        status=WorkflowProgressStatus.FAILED,
        agent_id=2,
        member_id="member:2",
    )
    assert failed.to_dict() == {
        "phase": "member",
        "status": "failed",
        "agent_id": 2,
        "member_id": "member:2",
    }


def test_non_member_progress_rejects_ordinal_and_total() -> None:
    """routing / merging 阶段不得携带 Sequential 专用的 ordinal / total。"""
    with pytest.raises(ValueError, match="routing 阶段"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.ROUTING, status=WorkflowProgressStatus.RUNNING, ordinal=1
        )
    with pytest.raises(ValueError, match="merging 阶段"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MERGING, status=WorkflowProgressStatus.DONE, total=3
        )


# ---------- SubAgentRunner.run 给出的外层字段 ----------


class _RecordingBus:
    # 没有事件流，落库水位为空。
    folded_offset = None

    async def reserve(self) -> None:
        return None

    async def release(self, offset: Any) -> None:
        return None

    def __init__(self) -> None:
        self.events: list[StreamEvent] = []

    async def emit(self, event: StreamEvent) -> dict[str, Any]:
        self.events.append(event)
        return {}


class _FakeAssembler:
    """替身装配器:只提供 turn_end 所需的 last_result。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.last_result = ModelTurnResult(text="报告", stop_reason="end_turn")


def _stub_runner(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Any, RecordingRunRepo, _RecordingBus]:
    """构造跳过 LLM / 工具 / 记忆 / 权限依赖的运行器,只保留建记录与发事件两步。"""
    # 运行记录经工作单元网关的写脚本：替身在会话替身上执行脚本，仓储按类替换成记录替身。
    install_unit_of_work(monkeypatch, lambda bus: ScriptUnitOfWork(RunSyncSession(), bus))
    runner = make_subagent_runner(bus=_RecordingBus(), llm=object())
    repo = RecordingRunRepo()
    monkeypatch.setattr("team.service.SubAgentRunRepository", lambda _db: repo)

    async def _fake_loop(*args: Any, **kwargs: Any) -> tuple[str, int]:
        return "报告", 1

    monkeypatch.setattr(runner, "_run_react_loop", _fake_loop)
    monkeypatch.setattr(runner, "_resolve_tools", lambda spec, parent: object())
    monkeypatch.setattr("runtime.subagent.TurnEventAssembler", _FakeAssembler)
    return runner, repo, runner.bus  # type: ignore[return-value]


@pytest.mark.anyio
async def test_runner_frames_carry_parent_run_record_and_agent_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """数据库 Agent:parent_id 是父调用的 tool_use id,sub_run_id 是运行记录,agent_name 不带运行标识前缀。"""
    runner, repo, bus = _stub_runner(monkeypatch)
    spec = SubAgentSpec(
        agent_type=AgentType.GENERAL_PURPOSE,
        system_prompt="人格",
        display_name="wf-审稿人",
        agent_id=2,
        agent_name="审稿人",
        omit_inherited_memory=True,
    )

    report = await runner.run(_SID, "任务", spec, **_ROOT)

    assert report == "报告"
    assert [
        (item["member_name"], item["agent_id"], item["agent_name"]) for item in repo.create_kwargs
    ] == [("wf-审稿人", 2, "审稿人")]
    assert bus.events[0].to_dict() == {
        "type": "subagent_event",
        "sub_type": "turn_start",
        "session_id": _SID,
        "parent_id": "agent-call",
        "sub_run_id": "run-11",
        "agent_id": 2,
        "agent_name": "审稿人",
        "task": "任务",
    }
    assert bus.events[-1].to_dict() == {
        "type": "subagent_event",
        "sub_type": "turn_end",
        "session_id": _SID,
        "parent_id": "agent-call",
        "sub_run_id": "run-11",
        "agent_id": 2,
        "agent_name": "审稿人",
        "stop_reason": "end_turn",
    }


@pytest.mark.anyio
async def test_runner_builtin_spec_frames_have_null_agent_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """内置 spec 走同一条路径:运行记录 agent_id 为 None,外层 agent_id 为 null、agent_name 为 agent_type 值。"""
    runner, repo, bus = _stub_runner(monkeypatch)

    await runner.run(_SID, "找代码", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert [
        (item["member_name"], item["agent_id"], item["agent_name"]) for item in repo.create_kwargs
    ] == [("Explore", None, "Explore")]
    turn_start = bus.events[0].to_dict()
    assert turn_start == {
        "type": "subagent_event",
        "sub_type": "turn_start",
        "session_id": _SID,
        "parent_id": "agent-call",
        "sub_run_id": "run-11",
        "agent_id": None,
        "agent_name": "Explore",
        "task": "找代码",
    }
