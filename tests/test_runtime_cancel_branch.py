"""运行时取消分支:终态与在途内容交给执行包装层。lead 与 Workflow 执行体都不持有事务、不写终态
(运行时只由调度器认领后在绑定的执行里运行,没有「未绑定时自写终态」的分支)。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from core.event_bus import NullStreamBus
from runtime import lead as lead_module
from runtime.scripts.workflow import WorkflowTurnStart
from session.service import TurnClaim
from tests.fixtures.harness_factory import (
    StubUnitOfWork,
    make_agent_runtime,
    make_lead_execution,
    make_workflow_runtime,
)
from workflow.models import WorkflowMode
from workflow.service import WorkflowPlan

pytestmark = pytest.mark.anyio


class _Db:
    def __init__(self) -> None:
        self.rollbacks = 0
        self.commits = 0

    async def rollback(self) -> None:
        self.rollbacks += 1

    async def commit(self) -> None:
        self.commits += 1


async def _cancelled(*args, **kwargs) -> None:
    raise asyncio.CancelledError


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
    """Workflow 执行体被取消:原样上抛,不写终态脚本;已落库的步骤保留,中断终态与其下还在跑的成员
    (随终态打断)由执行包装层收尾。执行体不持有数据库会话,没有可回滚的事务。"""
    runtime = make_workflow_runtime(_Db(), user_id=1, workspace_id=1, llm=object())
    turn_id = uuid4()
    plan = WorkflowPlan(mode=WorkflowMode.SEQUENTIAL, members=())
    start = WorkflowTurnStart(
        session=SimpleNamespace(id=1, title="标题", status="running"),  # type: ignore[arg-type]
        question="问题",
        plan=plan,
        members={},
        watermark=0,
    )
    uow = StubUnitOfWork({"load_workflow_turn": start})
    runtime.bus, runtime.lease_owner, runtime.uow = NullStreamBus(), "owner-a", uow
    runtime._resolve_scope = AsyncMock(  # type: ignore[method-assign]
        return_value=SimpleNamespace(faults=(), scoped=())
    )

    def _build(*args: object) -> SimpleNamespace:
        return SimpleNamespace(run=_cancelled)

    monkeypatch.setattr(runtime, "_build_orchestrator", _build)
    claim = TurnClaim(
        turn_id=turn_id,
        session_id=1,
        user_id=1,
        workspace_id=1,
        owner="owner-a",
        attempt=1,
        start_offset=0,
        fresh=True,
        workflow_id=9,
    )

    with pytest.raises(asyncio.CancelledError):
        await runtime._produce(claim)

    assert [name for op, name, _ in uow.calls if op == "write"] == []
    assert (runtime.db.rollbacks, runtime.db.commits) == (0, 0)
