"""共享连接 + SAVEPOINT 的 PG 夹具上的工作单元替身（docs/short-transaction-design.md §5）。

整个用例包在外层事务里、各会话以 create_savepoint 共享同一连接的夹具（如 test_turn_cancel_pg）没法用真实网关：
网关为每个工作单元另开连接，看不到外层未提交的数据；读脚本要设只读隔离级别，外层事务里也改不了。
这里每个工作单元在夹具给的会话里执行：先执行所属域的围栏（锁运行行、校验租约），再执行脚本并 flush，
commit 只释放 SAVEPOINT；提交之后按序发出脚本交回的事件，唤醒提示丢弃。失租与其他异常随会话关闭回滚到 SAVEPOINT。
"""

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any

from harness.app.uow_port import Outcome
from harness.bootstrap import run_fences


class SharedConnectionUnitOfWork:
    """UnitOfWork 的夹具实现：sessions 是夹具的会话工厂，bus 是本执行的事件出口（可空）。"""

    def __init__(
        self,
        sessions: Callable[[], AbstractAsyncContextManager[Any]],
        bus: Any = None,
    ) -> None:
        self._sessions = sessions
        self.bus = bus
        self.scripts: list[str] = []

    async def write(
        self, fence: Any, script: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        self.scripts.append(script.__name__)

        def body(sync_db: Any) -> Any:
            if fence is not None:
                run_fences()[fence.kind](sync_db, fence)
            outcome = script(sync_db, *args, **kwargs)
            sync_db.flush()
            return outcome

        async with self._sessions() as db:
            outcome = await db.run_sync(body)
            await db.commit()
        assert isinstance(outcome, Outcome), f"写脚本 {script.__name__} 必须返回 Outcome"
        if self.bus is not None:
            for event in outcome.events:
                await self.bus.emit(event)
        return outcome.value

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        async with self._sessions() as db:
            value = await db.run_sync(lambda sync_db: script(sync_db, *args, **kwargs))
            await db.rollback()
        return value
