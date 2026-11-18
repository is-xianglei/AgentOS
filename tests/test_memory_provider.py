"""记忆端口 MemoryProvider 的替换性与内置实现 BuiltinMemoryProvider 的单元测试。

替换性：假的 Provider 注入 AgentRuntime 与 SubAgentRunner 后，召回、回合写入、提交后动作与子代理继承
都经它完成，后台执行重建运行时也沿用它。内置实现：recall / inherited 经工作单元网关自管事务，
on_turn_completed 在终态脚本的事务里同步登记（SAVEPOINT 隔离失败），after_commit 提交后就地执行。
"""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest

from core.config import settings as app_settings
from core.errors import AgentException
from core.events import RuntimeEvent
from harness.adapters.memory import builtin_provider as builtin_module
from harness.adapters.memory.builtin_provider import BuiltinMemoryProvider
from harness.app.memory_port import MemoryProvider
from harness.app.ports import ModelEventKind, ModelStreamEvent, ModelTurnResult
from harness.bootstrap import default_harness
from harness.domain.memory import MemoryRecall, MemoryWriteTicket, TurnRef
from memory.jobs.service import MemoryJobService
from memory.recall.actions import MemoryRecallRunner
from runtime import agent as agent_module
from runtime import lead as lead_module
from runtime.agent import AgentRuntime
from session.service import (
    RoundInputs,
    SessionService,
    SessionView,
    TurnClaim,
    TurnContext,
    TurnMessage,
    TurnStart,
    TurnView,
)
from tests.fixtures.harness_factory import (
    make_agent_runtime,
    make_lead_execution,
    make_subagent_runner,
)

pytestmark = pytest.mark.anyio

_TURN_ID = UUID("00000000-0000-4000-8000-00000000f001")
_JOB_ID = UUID("00000000-0000-4000-8000-00000000f002")
_TURN = TurnRef(workspace_id=2, user_id=3, session_id=1, turn_id=_TURN_ID)


class _FakeMemory(MemoryProvider):
    """记录每次调用的假 Provider，召回与继承返回预设结果，回合写入返回固定回执。"""

    def __init__(self, recall: MemoryRecall | None = None) -> None:
        self.result = recall
        self.calls: list[tuple[str, Any]] = []

    async def recall(self, turn: TurnRef, fence: Any) -> MemoryRecall | None:
        self.calls.append(("recall", turn))
        self.fence = fence
        return self.result

    async def inherited(self, turn: TurnRef) -> MemoryRecall | None:
        self.calls.append(("inherited", turn))
        return self.result

    def on_turn_completed(self, db: Any, turn: TurnRef) -> MemoryWriteTicket | None:
        self.calls.append(("on_turn_completed", turn))
        return MemoryWriteTicket(turn=turn, ref="ticket-1")

    async def after_commit(self, ticket: MemoryWriteTicket) -> None:
        self.calls.append(("after_commit", ticket))


class _RecordingLLM:
    """模型替身：记下每次调用的系统指令，直接给出终局文本。"""

    provider = "anthropic"
    model = "claude-test"

    def __init__(self) -> None:
        self.instructions: list[Any] = []

    async def stream(self, context: Any, settings: Any) -> Any:
        self.instructions.append(context.instruction)
        yield ModelStreamEvent(
            ModelEventKind.TURN_RESULT,
            result=ModelTurnResult(text="好", stop_reason="end_turn"),
        )


class _SyncDb:
    """终态脚本的同步会话替身：按序记下 SAVEPOINT 动作。"""

    def __init__(self) -> None:
        self.ops: list[str] = []

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        self.ops.append("begin_nested")
        try:
            yield
        except Exception:
            self.ops.append("savepoint.rollback")
            raise
        self.ops.append("savepoint.commit")


class _TurnUow:
    """lead 执行体的网关替身：按脚本名交回预设值；终态脚本 complete_turn 真实执行（会话写入打桩），
    记忆写入因此在「终态脚本的事务」里被调用。"""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, prefixes: list[Any]) -> None:
        self.scripts: list[str] = []
        self.sync = _SyncDb()
        monkeypatch.setattr(SessionService, "complete_turn", Mock(return_value=()))
        self._prefixes = prefixes

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        self.scripts.append(script.__name__)
        if script.__name__ == "complete_turn":
            return script(self.sync, *args).value
        if script.__name__ == "append_turn_message":
            return 9
        if script.__name__ == "begin_turn_round":
            return RoundInputs(user_inputs=0, team_mails=0)
        return None

    async def read(self, script: Any, /, *args: Any) -> Any:
        name = script.__name__
        if name == "load_turn_context":
            self._prefixes.append(args[1])
            return TurnContext([], [{"role": "user", "content": "你好"}], None, None)
        if name == "read_task_snapshot":
            return RuntimeEvent.task_snapshot(1, [], "baseline")
        if name == "read_skill_catalog":
            return ""
        return None


def _start(origin: str = "user") -> TurnStart:
    session = SessionView(
        id=1,
        title="标题",
        status="running",
        user_id=3,
        workspace_id=2,
        mode_slug="standard",
        agent_id=None,
        team_definition_id=None,
        workflow_id=None,
        model_name=None,
        model_provider_id=None,
        thinking_effort="fast",
        extra={},
        system_prompt=None,
    )
    turn = TurnView(
        id=_TURN_ID,
        session_id=1,
        user_id=3,
        workspace_id=2,
        status="running",
        origin=origin,
        started_message_id=1,
    )
    return TurnStart(session, turn, "preparing", 1, (TurnMessage(1, "user", "你好"),), 0)


async def _run_turn(
    monkeypatch: pytest.MonkeyPatch,
    runtime: AgentRuntime,
    *,
    origin: str = "user",
) -> tuple[_TurnUow, list[Any]]:
    """经真实执行体跑一个回合（模型、Stop hook 都是替身）。"""
    prefixes: list[Any] = []
    uow = _TurnUow(monkeypatch, prefixes)
    execution = make_lead_execution(
        runtime,
        uow=uow,
        bus=SimpleNamespace(emit=AsyncMock(), folded_offset=None),
        session_id=1,
        turn_id=_TURN_ID,
    )
    monkeypatch.setattr(lead_module, "apply_stop_hooks", AsyncMock(return_value=None))
    await execution.run_turn(_start(origin))
    return uow, prefixes


# ---------- 替换性：假的 Provider 注入运行时 ----------


def test_agent_runtime_defaults_to_builtin_provider() -> None:
    runtime = make_agent_runtime(object(), user_id=3, workspace_id=2, llm=object())
    uow: Any = object()

    memory = runtime.memory_for(uow)
    assert isinstance(memory, BuiltinMemoryProvider)
    # 默认实现按执行的工作单元网关现建，不随后台执行传递。
    rebuilt = runtime._rebuild(object())
    assert isinstance(rebuilt.memory_for(uow), BuiltinMemoryProvider)
    assert rebuilt.memory_for(uow) is not memory


async def test_injected_provider_drives_recall_and_turn_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """召回结果分别进系统提示末段与本轮用户消息前缀；回合写入在终态脚本里登记，提交后交给 after_commit。"""
    fake = _FakeMemory(MemoryRecall(instruction="- [k](memory:1@1) - 目录", message_prefix="正文"))
    llm = _RecordingLLM()
    runtime = make_agent_runtime(object(), user_id=3, workspace_id=2, llm=llm, memory=fake)
    runtime.compact_service = SimpleNamespace(maybe_compact=AsyncMock(return_value=[]))

    uow, prefixes = await _run_turn(monkeypatch, runtime)

    assert [name for name, _ in fake.calls] == ["recall", "on_turn_completed", "after_commit"]
    assert fake.calls[0][1] == _TURN
    # 召回自管事务：冻结写带本回合的终态级围栏（要改 memory_context_id）。
    assert (fake.fence.run_id, fake.fence.lock) == (_TURN_ID, "terminal")
    assert prefixes == ["正文"]
    assert llm.instructions[0][-1].text == "## Memory Catalog\n- [k](memory:1@1) - 目录"
    # 回合完成与记忆入队同一个终态脚本（一次提交），之后才 after_commit。
    assert uow.scripts == ["begin_turn_round", "append_turn_message", "complete_turn"]
    assert fake.calls[2][1] == MemoryWriteTicket(turn=_TURN, ref="ticket-1")


async def test_turbo_mode_skips_injected_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeMemory()
    runtime = make_agent_runtime(
        object(), user_id=3, workspace_id=2, llm=_RecordingLLM(), memory=fake
    )
    runtime.configuration = replace(runtime.configuration, mode_slug="turbo")

    uow, _ = await _run_turn(monkeypatch, runtime)

    assert fake.calls == []
    assert uow.scripts[-1] == "complete_turn"


async def test_team_triggered_turn_skips_memory_write(monkeypatch: pytest.MonkeyPatch) -> None:
    """队友消息触发的自动回合：起始消息是队友消息摘要，不是用户的话，回合完成不写记忆（照常召回）。"""
    fake = _FakeMemory()
    runtime = make_agent_runtime(
        object(), user_id=3, workspace_id=2, llm=_RecordingLLM(), memory=fake
    )
    runtime.compact_service = SimpleNamespace(maybe_compact=AsyncMock(return_value=[]))

    uow, _ = await _run_turn(monkeypatch, runtime, origin="team")

    assert [name for name, _ in fake.calls] == ["recall"]
    # 终态照常提交，会话回到 idle。
    assert uow.scripts[-1] == "complete_turn"
    SessionService.complete_turn.assert_called_once()  # type: ignore[attr-defined]


async def test_injected_provider_survives_background_rebuild(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """后台执行用独立数据库会话重建运行时，注入的 Provider 与注入的客户端一样随之传递。"""

    class _Scope:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *exc_info: object) -> bool:
            return False

    fake = _FakeMemory()
    llm = object()
    runtime = make_agent_runtime(
        SimpleNamespace(commit=AsyncMock()),
        user_id=3,
        workspace_id=2,
        harness=replace(default_harness(), session_factory=_Scope),
        llm=llm,
        memory=fake,
    )
    rebuilt: list[AgentRuntime] = []

    async def _produce(self: AgentRuntime, *args: Any) -> None:
        rebuilt.append(self)

    async def _launch(*, body: Any, **kwargs: Any) -> None:
        await body(SimpleNamespace())

    monkeypatch.setattr(agent_module, "launch_turn_execution", _launch)
    monkeypatch.setattr(AgentRuntime, "_produce", _produce)

    # 调度器认领了准入建的 queued 回合，在独立数据库会话里重建运行时启动执行。
    await runtime.launch_turn(TurnClaim(_TURN_ID, 1, 3, 2, "owner-x", 1, 0, fresh=True))

    assert rebuilt[0].memory_for(object()) is fake
    assert rebuilt[0].llm is llm


async def test_subagent_inherits_through_injected_provider() -> None:
    fake = _FakeMemory(MemoryRecall(instruction="目录", message_prefix="父回合正文"))
    runner = make_subagent_runner(llm=object(), memory=fake)

    inherited = await runner._load_frozen_memories(1, _TURN_ID, 3, 2)
    skipped = await runner._load_frozen_memories(1, None, 3, 2)

    assert inherited == "父回合正文"
    assert skipped is None
    assert fake.calls == [("inherited", _TURN)]


def test_subagent_runner_defaults_to_builtin_provider() -> None:
    runner = make_subagent_runner(llm=object())

    assert isinstance(runner.memory, BuiltinMemoryProvider)


# ---------- 内置实现：只调用 memory 域 Service 的公开方法 ----------


def _context(catalog: str = "目录", memories: str = "正文") -> SimpleNamespace:
    return SimpleNamespace(rendered_catalog=catalog, rendered_memories=memories)


class _NoModels:
    """模型解析器替身：这里不解析选择器端点。"""

    async def resolve(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("这里不解析选择器端点")


def _provider() -> BuiltinMemoryProvider:
    uow: Any = object()
    jobs: Any = object()
    return BuiltinMemoryProvider(uow, jobs, _NoModels())  # type: ignore[arg-type]


async def test_builtin_recall_maps_frozen_context(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[Any, ...]] = []

    async def _get_or_create(self: Any, workspace_id: int, user_id: int, turn_id: UUID, **kw: Any):
        calls.append((workspace_id, user_id, turn_id, kw))
        return _context("- [k](memory:1@1) - 目录", "<relevant_memories/>")

    monkeypatch.setattr(MemoryRecallRunner, "get_or_create_context", _get_or_create)
    fence: Any = object()

    recall = await _provider().recall(_TURN, fence)

    assert recall == MemoryRecall(
        instruction="- [k](memory:1@1) - 目录", message_prefix="<relevant_memories/>"
    )
    assert calls == [(2, 3, _TURN_ID, {"session_id": 1, "fence": fence})]


async def test_builtin_recall_returns_none_when_not_frozen(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        MemoryRecallRunner, "get_or_create_context", AsyncMock(return_value=None)
    )

    assert await _provider().recall(_TURN, object()) is None  # type: ignore[arg-type]


async def test_builtin_inherited_reads_frozen_context_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """继承只读冻结结果，不经 get_or_create_context，不会触发新的召回。"""
    frozen: list[tuple[Any, ...]] = []

    async def _get_frozen(self: Any, workspace_id: int, user_id: int, turn_id: UUID, **kw: Any):
        frozen.append((workspace_id, user_id, turn_id, kw))
        return _context(memories="")

    create = AsyncMock()
    monkeypatch.setattr(MemoryRecallRunner, "get_frozen_context", _get_frozen)
    monkeypatch.setattr(MemoryRecallRunner, "get_or_create_context", create)
    provider = _provider()

    recall = await provider.inherited(_TURN)
    monkeypatch.setattr(MemoryRecallRunner, "get_frozen_context", AsyncMock(return_value=None))
    missing = await provider.inherited(_TURN)

    assert recall == MemoryRecall(instruction="目录", message_prefix="")
    assert missing is None
    assert frozen == [(2, 3, _TURN_ID, {"session_id": 1})]
    create.assert_not_awaited()


def test_builtin_turn_write_disabled_does_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app_settings, "memory_extraction_enabled", False)
    enqueue = Mock()
    monkeypatch.setattr(MemoryJobService, "enqueue_extract", enqueue)
    db = _SyncDb()

    assert _provider().on_turn_completed(db, _TURN) is None  # type: ignore[arg-type]
    assert db.ops == []
    enqueue.assert_not_called()


def test_builtin_turn_write_enqueues_inside_savepoint(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(app_settings, "memory_extraction_enabled", True)
    enqueued: list[tuple[int, UUID]] = []

    def _enqueue(self: Any, session_id: int, turn_id: UUID, *, env_model: Any) -> Any:
        enqueued.append((session_id, turn_id))
        return SimpleNamespace(id=_JOB_ID, payload={"mode": "shadow"})

    monkeypatch.setattr(MemoryJobService, "enqueue_extract", _enqueue)
    db = _SyncDb()

    with caplog.at_level(logging.INFO, logger=builtin_module.__name__):
        ticket = _provider().on_turn_completed(db, _TURN)  # type: ignore[arg-type]

    assert ticket == MemoryWriteTicket(turn=_TURN, ref=str(_JOB_ID))
    assert enqueued == [(1, _TURN_ID)]
    # 只开关 SAVEPOINT，不提交终态脚本的事务（提交由网关负责）。
    assert db.ops == ["begin_nested", "savepoint.commit"]
    (record,) = [r for r in caplog.records if r.getMessage() == "Memory提取任务已入队"]
    assert (record.job_id, record.mode) == (str(_JOB_ID), "shadow")


def test_builtin_turn_write_failure_rolls_back_savepoint_only(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(app_settings, "memory_extraction_enabled", True)
    monkeypatch.setattr(
        MemoryJobService,
        "enqueue_extract",
        Mock(side_effect=AgentException.message("只有归属一致且已完成的交互轮次才能创建提取Job")),
    )
    db = _SyncDb()

    with caplog.at_level(logging.ERROR, logger=builtin_module.__name__):
        ticket = _provider().on_turn_completed(db, _TURN)  # type: ignore[arg-type]

    assert ticket is None
    assert db.ops == ["begin_nested", "savepoint.rollback"]
    (record,) = caplog.records
    assert record.getMessage() == "创建Memory提取任务失败，本轮不提取记忆"
    assert (record.session_id, record.turn_id) == ("1", str(_TURN_ID))


@pytest.mark.parametrize("inline", [True, False])
async def test_builtin_after_commit_runs_job_in_turn_scope(
    monkeypatch: pytest.MonkeyPatch, inline: bool
) -> None:
    monkeypatch.setattr(app_settings, "memory_extraction_inline", inline)
    runs: list[tuple[Any, UUID | None]] = []

    async def _run_once(self: Any, *, job_id: UUID | None = None) -> int:
        runs.append((self.claim_scope, job_id))
        return 1

    monkeypatch.setattr(builtin_module.MemoryJobRunner, "run_once", _run_once)
    wakes: list[None] = []
    monkeypatch.setattr(builtin_module, "wake_memory_worker", lambda: wakes.append(None))

    await _provider().after_commit(
        MemoryWriteTicket(turn=_TURN, ref=str(_JOB_ID))
    )

    assert runs == ([((2, 3), _JOB_ID)] if inline else [])
    # 是否就地执行都唤醒本进程的 Worker：未就地执行的提取与顺带入队的 Dream 都靠它认领。
    assert wakes == [None]


async def test_builtin_after_commit_failure_only_logs(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(app_settings, "memory_extraction_inline", True)
    monkeypatch.setattr(
        builtin_module.MemoryJobRunner, "run_once", AsyncMock(side_effect=RuntimeError("认领失败"))
    )

    with caplog.at_level(logging.ERROR, logger=builtin_module.__name__):
        await _provider().after_commit(
            MemoryWriteTicket(turn=_TURN, ref=str(_JOB_ID))
        )

    (record,) = caplog.records
    assert record.getMessage() == "就地执行Memory提取任务失败，等待Memory Worker接管"
    assert record.job_id == str(_JOB_ID)
