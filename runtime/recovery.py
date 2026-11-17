"""孤儿执行回收与团队兜底:启动时执行一次,之后按 run_reaper_interval_seconds 周期执行。

扫描 lease_owner 非空且已过期的 lead 回合与队友激活(持有者进程已崩溃或失联);启动时另回收
status=running 且 lease_owner 为空的遗留记录。回收只收尾,不重跑:回合记 interrupted、会话记 failed;
激活记 interrupted、成员保持 working。每轮回收之后执行团队兜底(sweep),重新认领 working 的队友,
并为有未读消息且空闲的 lead 起自动回合。
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from uuid import UUID

from core.config import settings
from database.engine import AsyncSessionLocal
from runtime.execution import run_in_session, write_detached_run_end
from team.service import ActivationTermination, TeamService

logger = logging.getLogger(__name__)


async def reap_orphan_turns(*, include_unleased_running: bool = False) -> int:
    """回收全部孤儿轮次,返回回收数;每个轮次独立事务,单个失败不影响其余。"""
    turn_ids = await run_in_session(
        lambda store: store.list_reapable_turn_ids(
            include_unleased_running=include_unleased_running,
        )
    )
    reaped = 0
    for turn_id in turn_ids:
        try:
            termination = await run_in_session(
                lambda store, turn_id=turn_id: store.reap_turn(
                    turn_id,
                    include_unleased_running=include_unleased_running,
                ),
                commit=True,
            )
        except Exception:
            logger.exception("回收孤儿轮次失败", extra={"turn_id": str(turn_id)})
            continue
        if termination is None:
            continue
        await write_detached_run_end(termination.turn_id, termination, cancelled=False)
        reaped += 1
        logger.warning(
            "已回收孤儿轮次",
            extra={
                "turn_id": str(turn_id),
                "session_id": termination.session_id,
                "status": termination.status,
                "session_status": termination.session_status,
            },
        )
    return reaped


async def _reap_activation(
    activation_id: UUID,
    include_unleased_running: bool,
) -> ActivationTermination | None:
    async with AsyncSessionLocal() as db:
        termination = await db.run_sync(
            lambda sync_db: TeamService(sync_db).reap_activation(
                activation_id,
                include_unleased_running=include_unleased_running,
            )
        )
        await db.commit()
        return termination


async def reap_orphan_activations(*, include_unleased_running: bool = False) -> int:
    """回收全部孤儿激活,返回回收数;成员保持 working,之后由团队兜底重新认领。"""
    async with AsyncSessionLocal() as db:
        activation_ids = await db.run_sync(
            lambda sync_db: TeamService(sync_db).list_reapable_activation_ids(
                include_unleased_running=include_unleased_running,
            )
        )
    reaped = 0
    for activation_id in activation_ids:
        try:
            termination = await _reap_activation(activation_id, include_unleased_running)
        except Exception:
            logger.exception("回收孤儿激活失败", extra={"activation_id": str(activation_id)})
            continue
        if termination is None:
            continue
        await write_detached_run_end(activation_id, termination, cancelled=False)
        reaped += 1
        logger.warning(
            "已回收孤儿激活",
            extra={
                "activation_id": str(activation_id),
                "session_id": termination.session_id,
                "status": termination.status,
            },
        )
    return reaped


async def run_reaper_loop(
    sweep: Callable[[], Awaitable[None]],
    interval_seconds: float | None = None,
) -> None:
    """周期回收孤儿执行,再执行团队兜底;单轮失败只记日志,循环不退出。"""
    interval = interval_seconds or settings.run_reaper_interval_seconds
    while True:
        await asyncio.sleep(interval)
        try:
            await reap_orphan_turns()
            await reap_orphan_activations()
        except Exception:
            logger.exception("孤儿执行回收轮次执行失败")
        try:
            await sweep()
        except Exception:
            logger.exception("团队兜底执行失败")
