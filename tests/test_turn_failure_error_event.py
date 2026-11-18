"""主循环通用失败分支:run_end(failed) 之前补发 error 事件,且不向客户端泄漏内部异常细节。

驱动真实的 lead 执行体(LeadExecution.run_turn:失败收尾经终态脚本)与 RunStreamBus(本地事件流后端),
只替换工作单元网关(按脚本名模拟轮次状态)与主循环;收尾按 execution._finish 的顺序关闭总线并写入 run_end,
从事件流读出的帧序列即 SSE 订阅方看到的顺序。
"""

import asyncio
import json
import logging
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from core.errors import AgentException, LeaseLostError
from core.event_bus import RunStreamBus
from core.events import ORCHESTRATOR_ACTOR, RunEvent, RuntimeEvent
from core.run_events import LocalRunEventStore
from core.run_state import TurnState, fold_all, restore
from harness.app.ports import ModelCallError, ModelConnectionError, ModelStatusError
from runtime import lead as lead_module
from runtime.execution import run_end_status
from runtime.lead import LeadExecution
from runtime.lead_loop import TurnLoopResult
from session.service import SessionView, TurnMessage, TurnStart, TurnView
from tests.fixtures.harness_factory import make_agent_runtime, make_lead_execution

pytestmark = pytest.mark.anyio

_SID = 7
_OWNER = "owner-a"
_SECRET = "postgresql://agentos:p4ss@10.0.0.8/agentos"
_GENERIC_MESSAGE = "本轮处理失败，请稍后重试"
_LLM_UNAVAILABLE_MESSAGE = "模型服务暂时不可用，请稍后重试"


class _Counter:
    """替身 session_turns.last_event_offset:执行内 emit 与收尾的 run_end 共用,只增不减。"""

    def __init__(self) -> None:
        self.last = 0

    def reserve(self, count: int) -> int:
        first = self.last + 1
        self.last += count
        return first


class _Offsets:
    """替身 RunOffsets:按块预留,run_end 的 offset 一定排在已预留块之后。"""

    def __init__(self, counter: _Counter) -> None:
        self._counter = counter
        self._next = 0
        self._remaining = 0

    async def take(self) -> int:
        if self._remaining == 0:
            self._next, self._remaining = self._counter.reserve(4), 4
        offset = self._next
        self._next += 1
        self._remaining -= 1
        return offset


class _Turn:
    """替身轮次与会话:状态由网关替身按脚本改写。"""

    def __init__(self) -> None:
        self.id = uuid4()
        self.status = "running"
        self.session_status = "running"


class _Uow:
    """工作单元网关替身:按脚本名模拟终态脚本的效果与围栏(轮次已不在执行中、租约丢失时抛 LeaseLostError)。"""

    def __init__(
        self,
        turn: _Turn,
        *,
        lease_lost: bool = False,
        persist_error: Exception | None = None,
    ) -> None:
        self.turn = turn
        self.lease_lost = lease_lost
        self.persist_error = persist_error
        self.scripts: list[str] = []

    async def write(self, fence: Any, script: Any, /, *args: Any) -> Any:
        name = script.__name__
        self.scripts.append(name)
        if self.lease_lost or self.turn.status != "running":
            raise LeaseLostError("执行租约已失效")
        if name == "fail_turn":
            if self.persist_error is not None:
                raise self.persist_error
            self.turn.status = self.turn.session_status = "failed"
        elif name == "complete_turn":
            self.turn.status, self.turn.session_status = "completed", "idle"
        return None

    async def read(self, script: Any, /, *args: Any) -> Any:
        if script.__name__ == "read_task_snapshot":
            return RuntimeEvent.task_snapshot(_SID, [], "baseline")
        return None


def _start(turn: _Turn) -> TurnStart:
    session = SessionView(
        id=_SID,
        title="标题",
        status="running",
        user_id=1,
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
    view = TurnView(
        id=turn.id,
        session_id=_SID,
        user_id=1,
        workspace_id=2,
        status="running",
        origin="user",
        started_message_id=1,
    )
    return TurnStart(session, view, "preparing", 1, (TurnMessage(1, "user", "问题"),), 0)


async def _noop(*args: Any, **kwargs: Any) -> None:
    return None


def _raise(exc: BaseException):
    async def _fail(*args: Any, **kwargs: Any) -> Any:
        raise exc

    return _fail


def _execution(
    monkeypatch: pytest.MonkeyPatch,
    uow: _Uow,
    bus: RunStreamBus,
    loop: Any,
) -> LeadExecution:
    """真实的执行体;主循环与 UserPromptSubmit hook 换成替身。"""
    runtime = make_agent_runtime(object(), user_id=1, workspace_id=2, llm=object())
    monkeypatch.setattr(lead_module, "run_lead_turn", loop)
    monkeypatch.setattr(lead_module, "apply_user_prompt_hooks", _noop)
    return make_lead_execution(
        runtime, uow=uow, bus=bus, session_id=_SID, turn_id=uow.turn.id, owner=_OWNER
    )


async def _drive(
    monkeypatch: pytest.MonkeyPatch,
    uow: _Uow,
    loop: Any,
    *,
    raises: type[BaseException] | None = None,
    configure: Any = None,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """按 execution._run/_finish 的顺序执行:run_started → body → close → run_end。

    返回事件流中的全部事件与最后一次 projection。
    """
    turn_key = str(uow.turn.id)
    store = LocalRunEventStore(maxlen=5000)
    counter = _Counter()
    bus = RunStreamBus(store, turn_key, _Offsets(counter), TurnState())
    execution = _execution(monkeypatch, uow, bus, loop)
    if configure is not None:
        configure(execution)
    await bus.emit(RunEvent.run_started(turn_key, _SID))
    if raises is None:
        await execution.run_turn(_start(uow.turn))
    else:
        with pytest.raises(raises):
            await execution.run_turn(_start(uow.turn))
    await bus.close()
    # 与 finish_turn_execution 相同:仍是 running 按中断收尾,run_end 在租约内另取 offset。
    status = run_end_status(uow.turn.status)
    await bus.write_terminal(RunEvent.run_end(turn_key, status), counter.reserve(1))
    capture = await store.capture(turn_key)
    return [event for _, event in capture.entries], capture.projection


def _types(events: list[dict[str, Any]]) -> list[str]:
    return [event["type"] for event in events]


def _errors(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [event for event in events if event["type"] == "error"]


async def test_business_error_emits_error_before_failed_run_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """业务异常:run_end(failed) 之前有一条 error,消息即 AgentException 的中文文案。"""
    uow = _Uow(_Turn())
    exc = AgentException.message(
        "Memory Catalog 不能超过 25600 字节",
        {"internal": _SECRET},
    )

    events, _ = await _drive(monkeypatch, uow, _raise(exc))

    assert _types(events) == ["run_started", "session_ready", "task_snapshot", "error", "run_end"]
    error, run_end = events[-2], events[-1]
    assert error["actor"] == ORCHESTRATOR_ACTOR.to_dict_compact()
    assert error["session_id"] == _SID
    assert error["error"] == {
        "code": "TURN_FAILED",
        "message": "Memory Catalog 不能超过 25600 字节",
        "retriable": False,
        "fatal": True,
    }
    assert run_end["status"] == "failed"
    assert error["sequence"] < run_end["sequence"]
    assert (uow.turn.status, uow.turn.session_status) == ("failed", "failed")
    # details 只用于服务端排障,不进入事件流。
    assert _SECRET not in json.dumps(events, ensure_ascii=False)


@pytest.mark.parametrize(
    "exc",
    [
        RuntimeError(f"包含 secret 的内部细节: {_SECRET}"),
        ValueError(f"上游原始响应 {_SECRET}"),
        ModelCallError(f"响应校验失败 {_SECRET}", sdk_error_type="APIResponseValidationError"),
        ModelStatusError(
            f"invalid request {_SECRET}",
            sdk_error_type="BadRequestError",
            status_code=400,
        ),
    ],
    ids=["runtime_error", "value_error", "llm_call_error", "llm_status_400"],
)
async def test_internal_error_uses_generic_message(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    exc: Exception,
) -> None:
    """非业务异常:客户端只拿到固定文案,原始异常文本只进服务端日志。"""
    uow = _Uow(_Turn())

    with caplog.at_level(logging.ERROR, logger="runtime.lead"):
        events, _ = await _drive(monkeypatch, uow, _raise(exc))

    assert [error["error"] for error in _errors(events)] == [
        {"code": "TURN_FAILED", "message": _GENERIC_MESSAGE, "retriable": False, "fatal": True},
    ]
    assert _types(events)[-2:] == ["error", "run_end"]
    assert events[-1]["status"] == "failed"
    dumped = json.dumps(events, ensure_ascii=False)
    assert str(exc) not in dumped
    assert _SECRET not in dumped
    logged = [record for record in caplog.records if record.getMessage() == "处理会话消息失败"]
    assert len(logged) == 1
    assert logged[0].exc_info is not None and logged[0].exc_info[1] is exc


@pytest.mark.parametrize(
    "exc",
    [
        ModelConnectionError(f"timeout {_SECRET}", sdk_error_type="APITimeoutError"),
        ModelStatusError(
            f"overloaded {_SECRET}",
            sdk_error_type="InternalServerError",
            status_code=503,
        ),
        ModelStatusError(
            f"rate limited {_SECRET}",
            sdk_error_type="RateLimitError",
            status_code=429,
        ),
    ],
    ids=["connection", "status_503", "status_429"],
)
async def test_transient_llm_error_is_retriable(
    monkeypatch: pytest.MonkeyPatch,
    exc: Exception,
) -> None:
    """模型服务暂时不可用:retriable=True,文案仍是通用文案,不带上游原文。"""
    uow = _Uow(_Turn())

    events, _ = await _drive(monkeypatch, uow, _raise(exc))

    assert [error["error"] for error in _errors(events)] == [
        {
            "code": "TURN_FAILED",
            "message": _LLM_UNAVAILABLE_MESSAGE,
            "retriable": True,
            "fatal": True,
        },
    ]
    assert events[-1]["status"] == "failed"
    assert _SECRET not in json.dumps(events, ensure_ascii=False)


async def test_snapshot_keeps_turn_error_for_replay(monkeypatch: pytest.MonkeyPatch) -> None:
    """从头 fold 与「projection + 其后事件」两种回放都保留这条错误,刷新续播也能看到。"""
    uow = _Uow(_Turn())

    events, projection = await _drive(monkeypatch, uow, _raise(RuntimeError(_SECRET)))

    replayed = fold_all(TurnState(), events)
    refreshed = restore(projection, events)
    for state in (replayed, refreshed):
        assert state.status == "failed"
        assert [item["error"]["code"] for item in state.errors] == ["TURN_FAILED"]
        assert state.errors[0]["error"]["message"] == _GENERIC_MESSAGE
        assert state.errors[0]["sequence"] < state.run_end["sequence"]


async def test_no_error_when_turn_already_completed(monkeypatch: pytest.MonkeyPatch) -> None:
    """完成状态已提交后出错(记忆写入的提交后处理失败):终态是 completed,不能再补发 fatal error。"""
    uow = _Uow(_Turn())
    handed: list[Any] = []

    async def _loop(*args: Any, **kwargs: Any) -> TurnLoopResult:
        return TurnLoopResult(suspended=False, completed_message_id=1)

    async def _after_commit(ticket: Any) -> None:
        handed.append(ticket)
        raise RuntimeError("记忆任务唤醒失败")

    def _configure(execution: LeadExecution) -> None:
        execution.memory = SimpleNamespace(after_commit=_after_commit)  # type: ignore[assignment]
        original = uow.write

        async def _write(fence: Any, script: Any, /, *args: Any) -> Any:
            result = await original(fence, script, *args)
            return "ticket" if script.__name__ == "complete_turn" else result

        uow.write = _write  # type: ignore[method-assign]

    events, _ = await _drive(monkeypatch, uow, _loop, configure=_configure)

    # 回合完成并提交之后才交给记忆,失败不改写已提交的终态(终态围栏只认执行中的轮次)。
    assert handed == ["ticket"]
    assert _errors(events) == []
    assert events[-1]["status"] == "completed"
    assert uow.scripts == ["complete_turn", "fail_turn"]

async def test_no_error_when_lease_lost_while_marking_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """标 failed 时发现租约已被清除:终态与 run_end 归清除方,本次执行不发 error。"""
    uow = _Uow(_Turn(), lease_lost=True)

    events, _ = await _drive(monkeypatch, uow, _raise(RuntimeError("模型调用失败")))

    assert _errors(events) == []
    assert uow.turn.status == "running"


async def test_error_still_emitted_when_failed_state_not_persisted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """写 failed 的事务本身失败时轮次仍是失败的,用户必须看到 error;run_end 按中断收尾。"""
    uow = _Uow(_Turn(), persist_error=RuntimeError(_SECRET))

    events, _ = await _drive(monkeypatch, uow, _raise(RuntimeError("模型调用失败")))

    assert [error["error"]["message"] for error in _errors(events)] == [_GENERIC_MESSAGE]
    assert _types(events)[-2:] == ["error", "run_end"]
    assert events[-1]["status"] == "interrupted"
    assert _SECRET not in json.dumps(events, ensure_ascii=False)


async def test_lease_lost_branch_emits_no_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """LeaseLostError 分支:只停止写入,不写终态也不发 error。"""
    uow = _Uow(_Turn())

    events, _ = await _drive(monkeypatch, uow, _raise(LeaseLostError("执行租约已失效")))

    assert _errors(events) == []
    assert "fail_turn" not in uow.scripts
    assert uow.turn.status == "running"


async def test_cancelled_branch_emits_no_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """CancelledError 分支:原样上抛,中断终态由执行包装层按落库水位收尾。"""
    uow = _Uow(_Turn())

    events, _ = await _drive(
        monkeypatch, uow, _raise(asyncio.CancelledError()), raises=asyncio.CancelledError
    )

    assert _errors(events) == []
    assert "fail_turn" not in uow.scripts
    assert events[-1]["status"] == "interrupted"


async def test_suspended_turn_is_not_completed_or_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """挂起已由挂起脚本提交(交互事件随提交发出):执行体不完成、不按失败处理。"""
    uow = _Uow(_Turn())

    async def _loop(*args: Any, **kwargs: Any) -> TurnLoopResult:
        uow.turn.status = "awaiting_interaction"
        return TurnLoopResult(suspended=True, interaction=SimpleNamespace())

    events, _ = await _drive(monkeypatch, uow, _loop)

    assert _errors(events) == []
    assert uow.scripts == []
    assert events[-1]["status"] == "awaiting_interaction"
