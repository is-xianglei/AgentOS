"""HTTP 请求路径的网关替身（docs/short-transaction-design.md §5.6）：路由经 get_uow 拿到它，执行真实的事务脚本。

- ScriptGateway：把脚本交给给定的同步会话替身执行（数据层按类打桩），不记账、不提交；
- SessionGateway：把脚本放进调用方已开的 AsyncSession（共享连接 + 外层事务的 PG 夹具）里执行、不提交，
  写入随外层事务回滚。读脚本在只读的保存点里执行（误写与加锁由数据库拒绝，与真实网关的只读事务一致），
  返回值按真实网关的 R8 运行时检查拒绝 ORM 实例。
"""

from collections.abc import Callable
from typing import Any

from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.orm import Session

from api.deps import get_uow
from database.uow import _reject_entities
from harness.app.uow_port import Outcome


class ScriptGateway:
    """不属于任何执行的网关替身：脚本在 sync（同步会话替身）上执行，写脚本直接返回值。"""

    def __init__(self, sync: Any = None) -> None:
        self.sync = sync

    async def write(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        return script(self.sync, *args, **kwargs)

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        return script(self.sync, *args, **kwargs)


class SessionGateway:
    """把事务脚本放进给定的 AsyncSession 执行、不提交；读脚本的保存点设为只读，执行完回滚到保存点。"""

    def __init__(self, db: Any) -> None:
        self.db = db

    async def write(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        name = getattr(script, "__qualname__", repr(script))

        def body(sync: Session) -> Any:
            value = script(sync, *args, **kwargs)
            if isinstance(value, Outcome):
                raise TypeError(f"写脚本 {name} 不得返回 Outcome")
            _reject_entities(name, "返回值", value)
            sync.flush()
            return value

        return await self.db.run_sync(body)

    async def read(self, script: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
        name = getattr(script, "__qualname__", repr(script))

        def body(sync: Session) -> Any:
            savepoint = sync.begin_nested()
            try:
                # 只读只在本保存点内生效：回滚到保存点时随之恢复，外层事务仍可写。
                sync.execute(text("SET LOCAL transaction_read_only = on"))
                value = script(sync, *args, **kwargs)
                _reject_entities(name, "返回值", value)
                sync.flush()
                return value
            finally:
                savepoint.rollback()

        return await self.db.run_sync(body)


def override_uow(app: FastAPI, gateway: Any) -> None:
    """让路由与鉴权依赖经 get_uow 拿到 gateway。"""

    async def _gateway() -> Any:
        return gateway

    app.dependency_overrides[get_uow] = _gateway
