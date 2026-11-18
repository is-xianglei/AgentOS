"""lead 回合的遗留回收与 lead 唤醒兜底:启动时执行一次,之后按 run_reaper_interval_seconds 周期执行。

租约过期的执行中回合不在这里:调度器认领后按最后提交的阶段续跑(runtime/scheduler.py,§6.3)。这里只剩两类:
恢复人工交互中断、租约过期的 awaiting_interaction 轮次(只清租约,用户可重放同一响应);启动时另回收
status=running 且 lease_owner 为空的遗留轮次(阶段记录上线前的,按中断收尾、补齐配对结果,会话 failed)。
每轮回收之后为有未读消息且空闲的 lead 起自动回合。第 7 步回合进入调度后整体删除(docs/short-transaction-design.md §9)。
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from core.config import settings
from runtime.execution import run_in_session, write_detached_run_end

logger = logging.getLogger(__name__)


async def reap_orphan_turns(*, include_unleased_running: bool = False) -> int:
    """回收全部遗留轮次,返回回收数;每个轮次独立事务,单个失败不影响其余。"""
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


async def run_reaper_loop(
    sweep: Callable[[], Awaitable[None]],
    interval_seconds: float | None = None,
) -> None:
    """周期回收孤儿轮次,再补 lead 唤醒;单轮失败只记日志,循环不退出。"""
    interval = interval_seconds or settings.run_reaper_interval_seconds
    while True:
        await asyncio.sleep(interval)
        try:
            await reap_orphan_turns()
        except Exception:
            logger.exception("孤儿执行回收轮次执行失败")
        try:
            await sweep()
        except Exception:
            logger.exception("lead 唤醒兜底执行失败")
