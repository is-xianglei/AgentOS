from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from memory import policy
from memory.repository import MemoryPhysicalDeleteCounts, MemoryRepository
from workspace.service import WorkspaceService

_ARCHIVED_ITEM_DAYS_KEY = "archived_item_retention_days"
_TERMINAL_JOB_DAYS_KEY = "terminal_job_retention_days"
_MAX_RETENTION_DAYS = 36_500


@dataclass(frozen=True)
class MemoryRetentionResult:
    """一次保留策略扫描的范围和物理删除计数。"""

    spaces_scanned: int
    counts: MemoryPhysicalDeleteCounts
    next_space_id: UUID | None = None


class MemoryRetentionService:
    """工作区控制清理开关和默认期限，保留空间原有的自定义期限。"""

    def __init__(self, db: AsyncSession) -> None:
        self.repo = MemoryRepository(db)
        self.workspaces = WorkspaceService(db)

    async def cleanup_batch(
        self,
        *,
        now: datetime | None = None,
        batch_size: int | None = None,
        space_id: UUID | None = None,
        after_space_id: UUID | None = None,
    ) -> MemoryRetentionResult:
        """分别限制 Item 和 Job 删除批量，并扫描所有 Space 防止饥饿。"""
        effective_now = now or datetime.now(UTC)
        effective_batch_size = batch_size
        if effective_batch_size is None:
            effective_batch_size = policy.RETENTION_BATCH_SIZE
        if effective_batch_size < 1:
            raise ValueError("Memory保留策略批量大小必须大于0")

        # Item 与 Job 各自一份删除额度，一方用完不影响另一方继续清理。
        remaining_items = effective_batch_size
        remaining_jobs = effective_batch_size
        counts = MemoryPhysicalDeleteCounts()
        spaces_scanned = 0
        current_space_id = after_space_id
        # 按 Space ID 游标分页扫描，每页 100 到 500 个 Space。
        page_size = min(max(effective_batch_size, 100), 500)

        while remaining_items > 0 or remaining_jobs > 0:
            spaces = await self.repo.list_spaces_for_retention(
                after_space_id=current_space_id,
                limit=page_size,
                space_id=space_id,
            )
            if not spaces:
                break
            # 每页一次查询。清理与管理员修改策略按工作区串行，避免按过期配置删除数据。
            workspace_ids = {space.workspace_id for space in spaces}
            policies = await self.workspaces.get_memory_settings_by_ids(workspace_ids, lock=True)
            for space in spaces:
                spaces_scanned += 1
                current_space_id = space.id
                options = policies.get(space.workspace_id)
                if options is None or not options.retention_enabled:
                    continue
                if remaining_items > 0:
                    item_days = self._retention_days(
                        space.settings,
                        _ARCHIVED_ITEM_DAYS_KEY,
                        options.archived_item_retention_days,
                    )
                    item_counts = await self.repo.purge_archived_items_before(
                        space.id,
                        cutoff=effective_now - timedelta(days=item_days),
                        limit=remaining_items,
                    )
                    remaining_items -= item_counts.items
                    counts += item_counts
                if remaining_jobs > 0:
                    job_days = self._retention_days(
                        space.settings,
                        _TERMINAL_JOB_DAYS_KEY,
                        options.terminal_job_retention_days,
                    )
                    job_counts = await self.repo.purge_terminal_jobs_before(
                        space.id,
                        cutoff=effective_now - timedelta(days=job_days),
                        limit=remaining_jobs,
                    )
                    remaining_jobs -= job_counts.jobs
                    counts += job_counts
                if remaining_items == 0 and remaining_jobs == 0:
                    # 额度用完时记住扫描位置，下一批从后面的 Space 继续，
                    # 避免排在前面的 Space 每次都占满额度；只扫单个 Space 时无需续扫。
                    if space_id is not None:
                        next_space_id = None
                    else:
                        next_space_id = current_space_id
                    return MemoryRetentionResult(
                        spaces_scanned=spaces_scanned,
                        counts=counts,
                        next_space_id=next_space_id,
                    )
            if len(spaces) < page_size:
                break

        # 已扫到最后一个 Space，下一批从头开始。
        return MemoryRetentionResult(
            spaces_scanned=spaces_scanned,
            counts=counts,
            next_space_id=None,
        )

    @staticmethod
    def _retention_days(
        space_settings: dict[str, Any],
        key: str,
        default: int,
    ) -> int:
        """读取空间自定义保留天数，类型或范围不合法时使用工作区策略。"""
        value = space_settings.get(key, default)
        # bool 是 int 的子类，需单独排除 true/false 被当成 1/0 天。
        if isinstance(value, bool) or not isinstance(value, int):
            return default
        if not 0 <= value <= _MAX_RETENTION_DAYS:
            return default
        return value
