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
