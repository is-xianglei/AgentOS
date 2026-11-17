"""调度器的单元契约（docs/short-transaction-design.md §9），不连数据库：认领网关与启动方用替身。

- hint 只置位：给 lead 的提示记下会话，下一轮转给 wake_lead（第 7 步删除），激活提示只唤醒循环；
- 认领额度 = 本进程上限 − 执行中的数量，额度为 0 时不认领；
- 认领到的激活逐个启动，尝试到上限而失败的交给 wake_lead；
- lifespan 接线：yield 前启动；退出时先停认领，再停接收与本进程执行。
"""

import inspect
import uuid
from typing import Any

import pytest

from core.wake import LeadWake, WakeHint
from runtime import scheduler as scheduler_module
from runtime.scheduler import RunScheduler
from team.service import ActivationClaim, ActivationClaims

pytestmark = pytest.mark.anyio


class _Uow:
    """认领网关替身：记下每次认领的额度，交回给定的结果。"""

    def __init__(self, result: ActivationClaims) -> None:
        self.result = result
        self.owners: list[tuple[str, ...]] = []

    async def write(self, script: Any, owners: tuple[str, ...], *args: Any) -> ActivationClaims:
        self.owners.append(owners)
        result, self.result = self.result, ActivationClaims(claims=())
        return result


class _Recorder:
    def __init__(self) -> None:
        self.launched: list[uuid.UUID] = []
        self.woken: list[int] = []

    async def launch_activation(self, claim: ActivationClaim) -> None:
        self.launched.append(claim.activation_id)

    async def wake_lead(self, session_id: int) -> None:
        self.woken.append(session_id)


def _scheduler(uow: _Uow, max_local: int = 3) -> RunScheduler:
    return RunScheduler(
        uow=uow,  # type: ignore[arg-type]
        new_owner=lambda: "owner",
        poll_seconds=0.01,
        max_local=max_local,
        lease_seconds=lambda: 60.0,
        max_attempts=3,
    )


def _claim() -> ActivationClaim:
    return ActivationClaim(
        activation_id=uuid.uuid4(),
        session_id=1,
        member_id=1,
        member_name="writer",
        agent_type="general-purpose",
        owner="owner",
    )


async def test_round_forwards_lead_hints_then_claims_within_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    claim = _claim()
    uow = _Uow(ActivationClaims(claims=(claim,), lead_wakes=(LeadWake(9),)))
    scheduler = _scheduler(uow)
    recorder = _Recorder()
    monkeypatch.setattr(scheduler_module, "local_execution_count", lambda: 1)

    scheduler.hint(LeadWake(7))
    scheduler.hint(LeadWake(7))
    scheduler.hint(WakeHint("activation", claim.activation_id))
    claimed = await scheduler.run_once(recorder, recorder)

    assert claimed == 1
    assert recorder.woken == [7, 9]
    assert recorder.launched == [claim.activation_id]
    # 上限 3、执行中 1：这一轮至多认领 2 个。
    assert [len(owners) for owners in uow.owners] == [2]


async def test_no_claim_when_local_executions_are_full(monkeypatch: pytest.MonkeyPatch) -> None:
    uow = _Uow(ActivationClaims(claims=(_claim(),)))
    scheduler = _scheduler(uow, max_local=2)
    monkeypatch.setattr(scheduler_module, "local_execution_count", lambda: 2)

    assert await scheduler.run_once(_Recorder(), _Recorder()) == 0
    assert uow.owners == []


def test_lifespan_starts_scheduler_and_stops_it_before_executions() -> None:
    import main

    source = inspect.getsource(main.lifespan)
    assert source.index("scheduler.start(") < source.index("yield")
    order = [
        source.index("await scheduler.stop()"),
        source.index("stop_accepting_executions()"),
        source.index("await shutdown_executions()"),
    ]
    assert order == sorted(order)
