"""Actor.agent_id 与 workflow_progress 事件的序列化契约测试(09-04 AC4 / AC5)。

内置子代理 / 主循环 actor 的 agent_id 恒为 None,序列化不得出现该键(事件形状零变化);
workflow 成员 actor 在 full 与 compact 两种形态都要带 agent_id,前端才能按增量事件归节点。
末段跑真实 SubAgentRunner.run(ReAct 循环打桩),验证 spec.agent_id 透传到运行记录与 actor。
"""

from typing import Any
from uuid import uuid4

import pytest

from core.events import (
    ORCHESTRATOR_ACTOR,
    EventType,
    StreamEvent,
    WorkflowPhase,
    WorkflowProgressInfo,
    WorkflowProgressStatus,
    subagent_actor,
    teammate_actor,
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


def test_builtin_subagent_actor_has_no_agent_id_key() -> None:
    actor = subagent_actor("explore", run_id="run-1")
    assert actor.agent_id is None
    assert actor.to_dict_compact() == {"role": "subagent", "name": "explore", "run_id": "run-1"}
    assert actor.to_dict_full() == {"role": "subagent", "name": "explore", "run_id": "run-1"}


def test_orchestrator_and_teammate_actor_shape_unchanged() -> None:
    assert ORCHESTRATOR_ACTOR.to_dict_full() == {"role": "orchestrator", "name": "orchestrator"}
    assert ORCHESTRATOR_ACTOR.to_dict_compact() == {"role": "orchestrator", "name": "orchestrator"}
    mate = teammate_actor("拆弹员", run_id="run-9", task="拆")
    assert "agent_id" not in mate.to_dict_full()
    assert "agent_id" not in mate.to_dict_compact()


def test_workflow_member_actor_carries_agent_id_in_both_shapes() -> None:
    actor = subagent_actor("wf-x", run_id="run-2", task="做事", agent_id=7)
    assert actor.to_dict_full() == {
        "role": "subagent",
        "name": "wf-x",
        "run_id": "run-2",
        "task": "做事",
        "agent_id": 7,
    }
    assert actor.to_dict_compact() == {
        "role": "subagent",
        "name": "wf-x",
        "run_id": "run-2",
        "agent_id": 7,
    }


def test_agent_id_flows_into_increment_event_actor() -> None:
    """增量事件(text_delta)走 compact 形态,也必须带 agent_id。"""
    actor = subagent_actor("wf-x", run_id="run-2", agent_id=7)
    event = StreamEvent.text_delta(actor, _SID, 0, "字").to_dict()
    assert event["actor"]["agent_id"] == 7


def test_workflow_progress_event_serialization() -> None:
    info = WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER,
        status=WorkflowProgressStatus.RUNNING,
        agent_id=2,
        member_name="审稿人",
        ordinal=2,
        total=3,
    )
    event = StreamEvent.workflow_progress(ORCHESTRATOR_ACTOR, _SID, info)
    assert event.type is EventType.WORKFLOW_PROGRESS
    assert event.to_dict() == {
        "type": "workflow_progress",
        "session_id": _SID,
        "actor": {"role": "orchestrator", "name": "orchestrator"},
        "progress": {
            "phase": "member",
            "status": "running",
            "agent_id": 2,
            "member_name": "审稿人",
            "ordinal": 2,
            "total": 3,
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
    with pytest.raises(ValueError, match="member 阶段"):
        WorkflowProgressInfo(phase=WorkflowPhase.MEMBER, status=WorkflowProgressStatus.RUNNING)
    with pytest.raises(ValueError, match="member 阶段"):
        WorkflowProgressInfo(
            phase=WorkflowPhase.MEMBER,
            status=WorkflowProgressStatus.FAILED,
            member_name="审稿人",
        )


def test_member_failed_progress_allows_missing_member_name() -> None:
    """配置期失败(成员停用/软删/不存在)拿不到 Agent 名:只带 agent_id 合法,序列化不出 member_name 键。"""
    failed = WorkflowProgressInfo(
        phase=WorkflowPhase.MEMBER, status=WorkflowProgressStatus.FAILED, agent_id=2
    )
    assert failed.to_dict() == {"phase": "member", "status": "failed", "agent_id": 2}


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


# ---------- SubAgentRunner.run 的 agent_id 透传(AC5) ----------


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
async def test_runner_passes_spec_agent_id_to_run_record_and_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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
    turn_start = bus.events[0].to_dict()
    assert turn_start["type"] == "turn_start"
    assert turn_start["actor"] == {
        "role": "subagent",
        "name": "wf-审稿人",
        "run_id": "run-11",
        "task": "任务",
        "agent_id": 2,
    }
    turn_end = bus.events[-1].to_dict()
    assert turn_end["actor"]["agent_id"] == 2


@pytest.mark.anyio
async def test_runner_keeps_builtin_spec_record_and_actor_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """内置 spec 走同一条路径:运行记录 agent_id 为 None,actor 序列化无 agent_id 键。"""
    runner, repo, bus = _stub_runner(monkeypatch)

    await runner.run(_SID, "找代码", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert [
        (item["member_name"], item["agent_id"], item["agent_name"]) for item in repo.create_kwargs
    ] == [("Explore", None, "Explore")]
    assert bus.events[0].to_dict()["actor"] == {
        "role": "subagent",
        "name": "Explore",
        "run_id": "run-11",
        "task": "找代码",
    }
