"""SubAgentRunner.run 在 turn_start 之后的收尾帧（docs/stream-attribution-design.md 15.1 第 2 条、4.7）。

父卡收尾帧在 run 返回或上抛之后发出，所以只要不是失租或取消，子运行就必须先发 turn_end 或 error（D9）：
finish 写失败也不例外，成功路径写失败按失败收尾、不发 turn_end。失租与取消不发收尾帧，由 run_end / run_resumed 收口（D8）。
ReAct 循环打桩，运行记录的写经网关替身，不连库、不调模型。
"""

import asyncio
from typing import Any
from uuid import uuid4

import pytest

from core.errors import DatabaseTimeoutError, LeaseLostError
from core.events import ErrorInfo, EventType, StreamEvent, SubRun
from harness.app.ports import ModelTurnResult
from harness.app.subagent_catalog import get_subagent_spec
from harness.domain.roles.subagent import AgentType
from runtime.scripts.subagent import finish_subagent_run
from tests.fixtures.harness_factory import (
    StubUnitOfWork,
    agent_call,
    install_unit_of_work,
    make_subagent_runner,
    root_fence,
)

pytestmark = pytest.mark.anyio

_SID = 42
_RUN_ID = 11
_TURN = uuid4()
_ROOT: dict[str, Any] = {"fence": root_fence(_TURN), "parent": agent_call(_TURN)}


class _RecordingBus:
    """父执行事件出口的替身：按序记下发出的事件；没有事件流，落库水位为空。"""

    folded_offset = None

    def __init__(self) -> None:
        self.events: list[StreamEvent] = []

    async def emit(self, event: StreamEvent) -> None:
        self.events.append(event)

    async def reserve(self) -> None:
        return None

    async def release(self, offset: Any) -> None:
        return None


class _FinishUnitOfWork(StubUnitOfWork):
    """建记录交回固定 ID；结束写按次序取预设异常（None 表示照常命中），其余脚本照 StubUnitOfWork 记账。"""

    def __init__(self, finish_errors: list[BaseException | None]) -> None:
        super().__init__({"open_subagent_run": _RUN_ID, "finish_subagent_run": True})
        self._finish_errors = list(finish_errors)

    async def write(self, fence: Any, script: Any, /, *args: Any, **kwargs: Any) -> Any:
        value = await super().write(fence, script, *args, **kwargs)
        if script is finish_subagent_run and self._finish_errors:
            error = self._finish_errors.pop(0)
            if error is not None:
                raise error
        return value

    def finishes(self) -> list[tuple[str | None, str | None]]:
        """每次结束写的 (report, error)：有报告即 succeeded，否则 failed。"""
        return [
            (args[1], args[2])
            for kind, name, args in self.calls
            if kind == "write" and name == finish_subagent_run.__name__
        ]


class _FakeAssembler:
    """替身装配器：只提供 turn_end 所需的 last_result。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.last_result = ModelTurnResult(text="报告", stop_reason="end_turn")


def _runner(
    monkeypatch: pytest.MonkeyPatch,
    uow: _FinishUnitOfWork,
    loop_error: BaseException | None,
) -> tuple[Any, _RecordingBus]:
    """经组装根装配运行器，网关换成 uow；循环抛 loop_error，没有时返回报告。"""
    install_unit_of_work(monkeypatch, lambda bus: uow)
    bus = _RecordingBus()
    runner = make_subagent_runner(bus=bus, llm=object())

    async def _fake_loop(*args: Any, **kwargs: Any) -> tuple[str, int]:
        if loop_error is not None:
            raise loop_error
        return "报告", 1

    monkeypatch.setattr(runner, "_run_react_loop", _fake_loop)
    monkeypatch.setattr("runtime.subagent.TurnEventAssembler", _FakeAssembler)
    return runner, bus


def _types(bus: _RecordingBus) -> list[EventType]:
    return [event.type for event in bus.events]


def _assert_subrun_error(event: StreamEvent, message: str) -> None:
    """子运行自己的 error 帧：致命、沿用 SUBAGENT_RUN_FAILED，归属是这次子运行（父键指回发起它的调用）。"""
    assert event.type == EventType.ERROR
    assert event.error == ErrorInfo(code="SUBAGENT_RUN_FAILED", message=message, fatal=True)
    assert event.origin == SubRun(
        _ROOT["parent"].tool_use_id, f"run-{_RUN_ID}", None, AgentType.EXPLORE.value
    )


async def test_error_path_finish_write_failure_still_emits_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """循环失败、finish(failed) 写超时：仍发子运行 error，上抛的是循环的原异常。"""
    failure = RuntimeError("模型调用失败")
    uow = _FinishUnitOfWork([DatabaseTimeoutError("数据库繁忙，请稍后重试", {"reason": "lock"})])
    runner, bus = _runner(monkeypatch, uow, failure)

    with pytest.raises(RuntimeError) as raised:
        await runner.run(_SID, "任务", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert raised.value is failure
    assert _types(bus) == [EventType.TURN_START, EventType.ERROR]
    _assert_subrun_error(bus.events[-1], "模型调用失败")
    assert uow.finishes() == [(None, "模型调用失败")]


async def test_success_path_finish_write_failure_emits_error_not_turn_end(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """循环成功、finish(succeeded) 写超时：按失败收尾（补写 failed、发 error），不发 turn_end，原异常上抛。"""
    timeout = DatabaseTimeoutError("数据库繁忙，请稍后重试", {"reason": "statement"})
    uow = _FinishUnitOfWork([timeout, None])
    runner, bus = _runner(monkeypatch, uow, None)

    with pytest.raises(DatabaseTimeoutError) as raised:
        await runner.run(_SID, "任务", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert raised.value is timeout
    assert _types(bus) == [EventType.TURN_START, EventType.ERROR]
    _assert_subrun_error(bus.events[-1], "数据库繁忙，请稍后重试")
    assert uow.finishes() == [("报告", None), (None, "数据库繁忙，请稍后重试")]


# 失租与取消可能落在三处：循环里、成功收尾写、失败收尾写（循环先失败）。
_STOP_POINTS = ("loop", "finish-succeeded", "finish-failed")


def _stop_at(
    where: str, stop: BaseException
) -> tuple[BaseException | None, list[BaseException | None], list[tuple[str | None, str | None]]]:
    """在 where 处抛 stop：返回循环抛的异常、结束写的预设异常与期望的结束写。"""
    if where == "loop":
        return stop, [], []
    if where == "finish-succeeded":
        return None, [stop], [("报告", None)]
    return RuntimeError("模型调用失败"), [stop], [(None, "模型调用失败")]


@pytest.mark.parametrize("where", _STOP_POINTS)
async def test_lease_lost_emits_no_terminal_frame(
    monkeypatch: pytest.MonkeyPatch,
    where: str,
) -> None:
    """失租：只有 turn_start，不发 turn_end 或 error，失租异常上抛（bus 已停止写入，由 D8 收口）。"""
    lease_lost = LeaseLostError("执行租约已失效")
    loop_error, finish_errors, finishes = _stop_at(where, lease_lost)
    uow = _FinishUnitOfWork(finish_errors)
    runner, bus = _runner(monkeypatch, uow, loop_error)

    with pytest.raises(LeaseLostError) as raised:
        await runner.run(_SID, "任务", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert raised.value is lease_lost
    assert _types(bus) == [EventType.TURN_START]
    assert uow.finishes() == finishes


@pytest.mark.parametrize("where", _STOP_POINTS)
async def test_cancel_emits_no_terminal_frame(
    monkeypatch: pytest.MonkeyPatch,
    where: str,
) -> None:
    """取消：CancelledError 不是 Exception，不发收尾帧，原样上抛（由 D8 收口）。"""
    cancelled = asyncio.CancelledError()
    loop_error, finish_errors, finishes = _stop_at(where, cancelled)
    uow = _FinishUnitOfWork(finish_errors)
    runner, bus = _runner(monkeypatch, uow, loop_error)

    with pytest.raises(asyncio.CancelledError) as raised:
        await runner.run(_SID, "任务", get_subagent_spec(AgentType.EXPLORE), **_ROOT)

    assert raised.value is cancelled
    assert _types(bus) == [EventType.TURN_START]
    assert uow.finishes() == finishes
