from dataclasses import dataclass
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from core.events import RuntimeEvent
from session.access_service import SessionAccessService
from task.models import TaskRecord
from task.repository import TaskRepository
from task.schemas import TaskResponse

VALID_TASK_STATUSES = {"pending", "in_progress", "completed"}


@dataclass(frozen=True)
class TaskChange:
    """任务写入的结果：改动后的任务，与改动后本会话的全量任务快照事件（由调用方发出）。"""

    task: TaskResponse
    snapshot: RuntimeEvent


@dataclass(frozen=True)
class TaskClaim:
    """认领结果：成功时带全量任务快照事件；失败不改数据，没有快照。"""

    claimed: bool
    reason: str
    snapshot: RuntimeEvent | None = None


class TaskService:
    def __init__(self, db: AsyncSession):
        """初始化任务服务依赖。

        数据层不持有事件总线：写入方法把全量快照事件交回，由调用方发出。
        """
        self.db = db
        self.repo = TaskRepository(db)

    async def snapshot_event(self, session_id: UUID, reason: str | None = None) -> RuntimeEvent:
        """拉当前 session 全量任务，构造一帧 task_snapshot 事件。

        读取的是当前事务内的数据（可能未 commit），与主循环回合末尾的落库一致；
        若该回合后续异常回滚，前端会先看到一个乐观快照，由下次操作或首帧 baseline 自愈。
        """
        tasks: list[TaskRecord] = await self.repo.list_by_session(session_id)
        payload = [TaskResponse.model_validate(t).model_dump(mode="json") for t in tasks]
        return RuntimeEvent.task_snapshot(session_id, payload, reason)

    async def list_by_session(self, session_id: UUID) -> list[TaskRecord]:
        """查询指定会话下的任务列表。"""
        await SessionAccessService(self.db).get_required(session_id)
        return await self.repo.list_by_session(session_id)

    async def get(self, session_id: UUID, task_id: UUID) -> TaskRecord | None:
        """按会话读取单个任务。

        任务工具和其他跨域调用统一通过本 Service 访问任务表，避免绕过会话校验
        直接触碰 ``TaskRepository``。
        """
        await SessionAccessService(self.db).get_required(session_id)
        return await self.repo.get(session_id, task_id)

    async def list_by_session_for_user(
        self,
        session_id: UUID,
        user_id: UUID,
        workspace_id: UUID,
    ) -> list[TaskRecord]:
        """按会话读取权限查询任务，供 HTTP API 使用。"""
        await SessionAccessService(self.db).require_read_access(
            session_id,
            user_id,
            workspace_id,
        )
        return await self.repo.list_by_session(session_id)

    async def create(
        self,
        session_id: UUID,
        subject: str,
        description: str = "",
        owner: str = "agent",
        blocked_by: list[UUID] | None = None,
    ) -> TaskChange:
        """创建任务，初始状态固定为 pending；连同创建后的全量快照事件一起交回。"""
        await SessionAccessService(self.db).get_required(session_id)
        self._validate_status("pending")
        normalized_blocked_by: list[UUID] = await self._validate_blocked_by(
            session_id, blocked_by or []
        )
        task: TaskRecord = await self.repo.create(
            session_id=session_id,
            subject=subject,
            description=description,
            owner=owner,
            blocked_by=normalized_blocked_by,
        )
        snapshot = await self.snapshot_event(session_id, "created")
        return TaskChange(TaskResponse.model_validate(task), snapshot)

    async def update(
        self,
        session_id: UUID,
        task_id: UUID,
        subject: str | None = None,
        description: str | None = None,
        status: str | None = None,
        owner: str | None = None,
        blocked_by: list[UUID] | None = None,
        add_blocked_by: list[UUID] | None = None,
        remove_blocked_by: list[UUID] | None = None,
    ) -> TaskChange:
        """更新任务字段，传 None 的字段保持不变；任务完成时自动解除它对其他任务的阻塞。

        连同更新后的全量快照事件一起交回。
        """
        await SessionAccessService(self.db).get_required(session_id)
        task = await self.repo.get(session_id, task_id)
        if task is None:
            raise AgentException.message("任务不存在")
        if status is not None:
            self._validate_status(status)
        normalized_blocked_by = self._merge_blocked_by(
            current=[UUID(blocker_id) for blocker_id in task.blocked_by],
            replace=blocked_by,
            add=add_blocked_by,
            remove=remove_blocked_by,
        )
        if normalized_blocked_by is not None:
            normalized_blocked_by = await self._validate_blocked_by(
                session_id,
                normalized_blocked_by,
                current_task_id=task_id,
            )
        updated: TaskRecord = await self.repo.update(
            task,
            subject=subject,
            description=description,
            status=status,
            owner=owner,
            blocked_by=normalized_blocked_by,
        )
        if status == "completed":
            await self.repo.remove_blocker_from_others(session_id, task_id)
        # 级联解锁后再拉快照:被摘除 blocker 的下游任务的新 blocked_by 天然进快照。
        snapshot = await self.snapshot_event(session_id, "updated")
        return TaskChange(TaskResponse.model_validate(updated), snapshot)

    # ----- 任务认领(多实例安全) -----
    # 供 team 域子代理认领任务;跨域调用一律经本 service,不暴露 repository。

    async def list_claimable_tasks(self, session_id: UUID) -> list[TaskRecord]:
        """查本会话可认领的任务: 待处理、无负责人、无阻塞。"""
        await SessionAccessService(self.db).get_required(session_id)
        return await self.repo.list_claimable_tasks(session_id)

    async def claim_task(self, session_id: UUID, task_id: UUID, owner: str) -> TaskClaim:
        """以条件 UPDATE 认领任务,返回是否成功与原因。

        并发下多个子代理可能同时抢同一条,失败方拿到 (False, "unavailable"),
        由调用方跳过即可,不视为错误。
        认领成功会把状态推进到 in_progress,故与 update() 一致交回一帧快照事件;失败不改数据,不带快照。
        """
        await SessionAccessService(self.db).get_required(session_id)
        claimed, reason = await self.repo.claim_task(session_id, task_id, owner)
        if not claimed:
            return TaskClaim(claimed, reason)
        return TaskClaim(claimed, reason, await self.snapshot_event(session_id, "claimed"))

    def _validate_status(self, status: str) -> None:
        """校验任务状态是否合法。"""
        if status not in VALID_TASK_STATUSES:
            raise AgentException.message("任务状态无效")

    def _merge_blocked_by(
        self,
        current: list[UUID],
        replace: list[UUID] | None,
        add: list[UUID] | None,
        remove: list[UUID] | None,
    ) -> list[UUID] | None:
        """合并阻塞任务改动：先整体替换（未传则基于当前值），再追加，最后移除。

        三者都未传时返回 None，表示不修改 blocked_by。
        """
        if replace is None and add is None and remove is None:
            return None
        base = list(replace) if replace is not None else list(current)
        if add:
            base.extend(add)
        if remove:
            removal = set(remove)
            base = [item for item in base if item not in removal]
        return base

    async def _validate_blocked_by(
        self,
        session_id: UUID,
        blocked_by: list[UUID],
        current_task_id: UUID | None = None,
    ) -> list[UUID]:
        """去重排序后校验：不能阻塞自己，且所有阻塞任务都必须属于本会话。"""
        normalized = sorted(set(blocked_by))
        if current_task_id is not None and current_task_id in normalized:
            raise AgentException.message("任务不能阻塞自己")
        found_tasks = await self.repo.get_many(session_id, normalized)
        existing = {task.id for task in found_tasks}
        missing = [task_id for task_id in normalized if task_id not in existing]
        if missing:
            raise AgentException.message("阻塞任务不存在", {"missing": missing})
        return normalized


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def list_session_tasks(
    db: AsyncSession,
    session_id: UUID,
    user_id: UUID,
    workspace_id: UUID,
) -> list[TaskResponse]:
    """可读会话的全部任务。"""
    tasks = await TaskService(db).list_by_session_for_user(session_id, user_id, workspace_id)
    return [TaskResponse.model_validate(item) for item in tasks]
