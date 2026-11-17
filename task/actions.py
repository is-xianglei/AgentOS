"""task 域的动作层（docs/short-transaction-design.md §3.1、§5.5）：把任务快照事件发到事件流。

数据层 TaskService 不持有事件总线，只构造快照事件交回；TaskSnapshots 在调用方的事务里读出快照、
原位置发出，发出时机与顺序和转换前 TaskService.emit_snapshot 相同（读到的仍可能是未提交的数据）。

第 2 步过渡层：目标架构里快照随写脚本的 Outcome.events 在提交之后发出，届时删除（§18）。
"""

from sqlalchemy.ext.asyncio import AsyncSession

from core.event_bus import StreamBus
from task.service import TaskService


class TaskSnapshots:
    """在调用方的数据库会话上读出本会话全量任务，发一帧 task_snapshot。"""

    def __init__(self, db: AsyncSession, bus: StreamBus) -> None:
        self.db = db
        self.bus = bus

    async def emit_snapshot(self, session_id: int, reason: str | None = None) -> None:
        snapshot = await self.db.run_sync(
            lambda sync_db: TaskService(sync_db).snapshot_event(session_id, reason)
        )
        await self.bus.emit(snapshot)
