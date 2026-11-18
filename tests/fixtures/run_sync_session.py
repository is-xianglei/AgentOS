"""第 2 步过渡写法的会话替身（docs/short-transaction-design.md §18 第 2 步）。

数据层改同步后，尚未迁到网关的 async 调用方在原事务里 ``await db.run_sync(fn)`` 调用同步代码。
替身把给定的同步会话替身（缺省为自身）交给 fn，自身不记账；第 10 步清零过渡写法时随之删除。
"""

from collections.abc import Callable
from typing import Any


class RunSyncSession:
    """只实现 run_sync 的 AsyncSession 替身；sync 是交给同步数据层的会话替身。"""

    def __init__(self, sync: Any = None) -> None:
        self.sync = self if sync is None else sync

    async def run_sync(self, fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        return fn(self.sync, *args, **kwargs)


class RunSyncProxy:
    """以 await 方式调用同步数据层的过渡写法：每次方法调用都经 db.run_sync 在新构造的实例上执行。

    用于测试里把调用包成协程交给期望协程的辅助函数（如「在保存点里执行并断言报错」）；
    db 是真实 AsyncSession 或 RunSyncSession，factory 是同步 Service 类（收同步 Session）。
    """

    def __init__(self, db: Any, factory: Callable[[Any], Any]) -> None:
        self._db = db
        self._factory = factory

    def __getattr__(self, name: str) -> Callable[..., Any]:
        async def call(*args: Any, **kwargs: Any) -> Any:
            return await self._db.run_sync(
                lambda sync_db: getattr(self._factory(sync_db), name)(*args, **kwargs)
            )

        return call


class ScriptUnitOfWork:
    """工作单元网关的最小替身：把事务脚本交给同步会话替身执行，不执行围栏、不记账。

    写脚本交回的事件在执行之后经 bus 发出（没给 bus 时丢弃），返回 Outcome.value；读脚本原样返回。
    用于只关心脚本调用结果的单测；要固化工作单元先后的黄金测试用 tests/fixtures/recording_uow.py。
    """

    def __init__(self, sync: Any = None, bus: Any = None) -> None:
        self.sync = sync
        self.bus = bus
        self.writes: list[tuple[Any, str]] = []

    async def write(
        self, fence: Any, script: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        self.writes.append((fence, getattr(script, "__name__", repr(script))))
        outcome = script(self.sync, *args, **kwargs)
        if self.bus is not None:
            for event in outcome.events:
                await self.bus.emit(event)
        return outcome.value

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        return script(self.sync, *args, **kwargs)


class SessionUnitOfWork:
    """把事务脚本放进调用方已开的 AsyncSession（如共享连接 + SAVEPOINT 的 PG 夹具）里执行，不提交。

    只用于数据层行为的测试：没有围栏、没有独立事务，写脚本交回的事件丢弃，返回 Outcome.value。
    """

    def __init__(self, db: Any) -> None:
        self.db = db

    async def write(
        self, fence: Any, script: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        outcome = await self.db.run_sync(lambda sync_db: script(sync_db, *args, **kwargs))
        return outcome.value

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        return await self.db.run_sync(lambda sync_db: script(sync_db, *args, **kwargs))
