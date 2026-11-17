"""黄金测试用的记账网关（docs/short-transaction-design.md §17）：执行真实脚本，按序记下工作单元。

脚本在测试给出的同步会话替身上执行（数据层的仓储与服务由测试按类打桩），网关本身记下脚本名、围栏、
提交与提交后交出的唤醒提示；事件在提交之后经测试给的事件总线发出，与 SqlUnitOfWork 的顺序一致。
不执行围栏函数（替身会话锁不了运行行），围栏的租约校验由 tests/test_unit_of_work_pg.py 在真实库上覆盖。
"""

from collections.abc import Callable
from typing import Any

from harness.app.uow_port import Outcome, RunFence


def _script_name(script: Callable[..., Any]) -> str:
    return getattr(script, "__qualname__", repr(script))


def _fence(fence: RunFence | None) -> dict[str, Any] | None:
    if fence is None:
        return None
    return {
        "kind": fence.kind,
        "run_id": str(fence.run_id),
        "owner": fence.owner,
        "lock": fence.lock,
    }


def _wake(wake: Any) -> dict[str, Any]:
    if hasattr(wake, "run_id"):
        return {"kind": wake.kind, "run_id": str(wake.run_id)}
    return {"lead_session_id": wake.session_id}


class RecordingUnitOfWork:
    """UnitOfWork 的记账替身：record(op, **fields) 记账，sync_db 交给脚本，bus 在提交后发事件。"""

    def __init__(self, record: Callable[..., None], sync_db: Any, bus: Any) -> None:
        self._record = record
        self._sync_db = sync_db
        self._bus = bus

    async def write(
        self,
        fence: RunFence | None,
        script: Callable[..., Outcome[Any]],
        /,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        name = _script_name(script)
        self._record("uow.write", script=name, fence=_fence(fence))
        outcome = script(self._sync_db, *args, **kwargs)
        assert isinstance(outcome, Outcome), f"写脚本 {name} 必须返回 Outcome"
        self._record("uow.commit", script=name)
        for event in outcome.events:
            await self._bus.emit(event)
        for wake in outcome.wake:
            self._record("uow.hint", **_wake(wake))
        return outcome.value

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        self._record("uow.read", script=_script_name(script))
        return script(self._sync_db, *args, **kwargs)
