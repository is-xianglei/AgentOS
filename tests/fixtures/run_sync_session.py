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
