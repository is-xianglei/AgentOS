"""运行时取消分支:终态与在途内容交给执行包装层。lead 执行体不持有事务、不写终态;Workflow 只回滚
(运行时只由调度器认领后在绑定的执行里运行,没有「未绑定时自写终态」的分支)。"""

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest

from core.event_bus import NullStreamBus
from runtime import lead as lead_module
from tests.fixtures.harness_factory import (
    StubUnitOfWork,
    make_agent_runtime,
    make_lead_execution,
    make_workflow_runtime,
)

pytestmark = pytest.mark.anyio


class _Db:
    def __init__(self) -> None:
        self.rollbacks = 0
        self.commits = 0

    async def rollback(self) -> None:
        self.rollbacks += 1

    async def commit(self) -> None:
        self.commits += 1


class _Service:
    async def get_required(self, session_id):
        return SimpleNamespace(id=session_id, title="标题", status="running")

    async def get_turn_required(self, turn_id):
        return SimpleNamespace(id=turn_id)


async def _noop(*args, **kwargs) -> None:
    return None


async def _cancelled(*args, **kwargs) -> None:
    raise asyncio.CancelledError


def _spy(marked: list[str]):
    async def _mark(session_id, turn_id) -> None:
        marked.append("failed")

    return _mark


async def test_agent_cancel_defers_terminal_state_to_execution_wrapper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """lead 执行体被取消:原样上抛,不写任何终态脚本;中断终态与在途内容由执行包装层按落库水位收尾。

    执行体不持有数据库会话,没有可回滚的事务;未绑定执行的运行时不能运行回合(没有「未绑定时自写终态」的分支)。
    """
    runtime = make_agent_runtime(_Db(), user_id=1, workspace_id=2, llm=object())
    uow = StubUnitOfWork()
    execution = make_lead_execution(
        runtime, uow=uow, bus=NullStreamBus(), session_id=1, turn_id=uuid4()
    )
    monkeypatch.setattr(lead_module, "run_lead_turn", _cancelled)
    monkeypatch.setattr(lead_module, "apply_user_prompt_hooks", _noop)
    start = SimpleNamespace(
        session=SimpleNamespace(id=1, title="标题", status="running"),
        turn=SimpleNamespace(id=execution.run.turn_id, origin="user", started_message_id=1),
        messages=(SimpleNamespace(id=1, role="user", content="问题"),),
    )

    with pytest.raises(asyncio.CancelledError):
        await execution.run_turn(start)

    assert [name for op, name, _ in uow.calls if op == "write"] == []
    assert (runtime.db.rollbacks, runtime.db.commits) == (0, 0)


async def test_workflow_cancel_defers_terminal_state_to_execution_wrapper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = make_workflow_runtime(_Db(), user_id=1, workspace_id=1)
    runtime.sessions = _Service()
    runtime.lease_owner = "owner-a"
    marked: list[str] = []

    async def _build(session_id, turn_id, workflow_id, resolved):
        return SimpleNamespace(run=_cancelled)

    monkeypatch.setattr(runtime, "_build_orchestrator", _build)
    monkeypatch.setattr(runtime, "_mark_failed", _spy(marked))

    with pytest.raises(asyncio.CancelledError):
        await runtime._produce(1, uuid4(), "问题", 9)

    assert marked == []
    assert runtime.db.rollbacks == 1
