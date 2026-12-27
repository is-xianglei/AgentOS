from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import CursorResult, func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from tools.models import ToolCallRecord, ToolRecord

# 账本键的部分唯一索引（uq_tool_calls_run_caller_tool_use）：INSERT … ON CONFLICT 按它判重。
_LEDGER_KEY_COLUMNS = ("run_id", "caller_key", "tool_use_id")
_LEDGER_KEY_WHERE = text(
    "run_id IS NOT NULL AND caller_key IS NOT NULL AND tool_use_id IS NOT NULL"
)


class ToolCatalogRepository:
    """管理数据库中的内置工具目录。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def sync_builtin(
        self,
        *,
        tool_key: str,
        name: str,
        description: str,
        runtime_name: str,
        input_schema: dict[str, Any],
    ) -> None:
        stmt = insert(ToolRecord).values(
            tool_key=tool_key,
            name=name,
            description=description,
            tool_type="builtin",
            runtime_name=runtime_name,
            input_schema=input_schema,
            implementation_config={},
            is_system=True,
            is_enabled=True,
            is_deleted=False,
            deleted_at=None,
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[ToolRecord.tool_key],
            set_={
                "name": name,
                "description": description,
                "tool_type": "builtin",
                "runtime_name": runtime_name,
                "input_schema": input_schema,
                "implementation_config": {},
                "is_system": True,
                "is_deleted": False,
                "deleted_at": None,
                "updated_at": func.now(),
            },
        )
        await self.db.execute(stmt)

    async def mark_missing_deleted(self, runtime_names: set[str]) -> dict[UUID, str]:
        """返回本次下架的内置工具 ID 和运行时名称，供同一事务清理绑定与权限。"""
        stmt = (
            update(ToolRecord)
            .where(
                ToolRecord.tool_type == "builtin",
                ToolRecord.runtime_name.not_in(runtime_names),
                ToolRecord.is_deleted.is_(False),
            )
            .values(
                is_deleted=True,
                deleted_at=func.now(),
                updated_at=func.now(),
            )
            .returning(ToolRecord.id, ToolRecord.runtime_name)
        )
        removed = await self.db.execute(stmt)
        return {tool_id: name for tool_id, name in removed}

    async def get_by_id(self, tool_id: UUID) -> ToolRecord | None:
        return await self.db.get(ToolRecord, tool_id)

    async def get_by_runtime_name(self, runtime_name: str) -> ToolRecord | None:
        stmt = select(ToolRecord).where(ToolRecord.runtime_name == runtime_name)
        return (await self.db.scalars(stmt)).first()

    async def list_by_ids(self, tool_ids: list[UUID]) -> list[ToolRecord]:
        if not tool_ids:
            return []
        stmt = select(ToolRecord).where(ToolRecord.id.in_(tool_ids))
        return list(await self.db.scalars(stmt))

    async def list_by_runtime_names(self, runtime_names: list[str]) -> list[ToolRecord]:
        if not runtime_names:
            return []
        stmt = select(ToolRecord).where(ToolRecord.runtime_name.in_(runtime_names))
        return list(await self.db.scalars(stmt))

    async def list_by_tool_keys(self, tool_keys: list[str]) -> list[ToolRecord]:
        if not tool_keys:
            return []
        stmt = select(ToolRecord).where(ToolRecord.tool_key.in_(tool_keys))
        return list(await self.db.scalars(stmt))

    async def list_page(
        self,
        *,
        keyword: str | None,
        is_enabled: bool | None,
        limit: int,
        offset: int,
    ) -> tuple[list[ToolRecord], int]:
        filters = []
        if keyword:
            pattern = f"%{keyword.strip()}%"
            filters.append(
                or_(
                    ToolRecord.tool_key.ilike(pattern),
                    ToolRecord.name.ilike(pattern),
                    ToolRecord.description.ilike(pattern),
                )
            )
        if is_enabled is not None:
            filters.append(ToolRecord.is_enabled.is_(is_enabled))
        stmt = (
            select(ToolRecord)
            .where(*filters)
            .order_by(ToolRecord.name, ToolRecord.id)
            .limit(limit)
            .offset(offset)
        )
        count_stmt = select(func.count(ToolRecord.id)).where(*filters)
        records = list(await self.db.scalars(stmt))
        total = int(await self.db.scalar(count_stmt) or 0)
        return records, total


class ToolRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def get(self, tool_call_id: UUID) -> ToolCallRecord | None:
        # 账本的条件更新不回填会话缓存，重读时以库里的执行次数、状态和结果为准。
        return await self.db.get(ToolCallRecord, tool_call_id, populate_existing=True)

    # ---- 工具效果账本：条件写，返回是否命中 ----

    async def insert_ledger(self, values: dict[str, Any]) -> UUID | None:
        """带账本键插入一条调用记录；同一键已有记录时不插入，返回 None（§7.4 冲突即不执行）。"""
        stmt = (
            insert(ToolCallRecord)
            .values(**values)
            .on_conflict_do_nothing(
                index_elements=list(_LEDGER_KEY_COLUMNS),
                index_where=_LEDGER_KEY_WHERE,
            )
            .returning(ToolCallRecord.id)
        )
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def claim_ledger(
        self,
        record_id: UUID,
        *,
        from_status: str,
        attempt: int,
        input_args: dict[str, Any],
    ) -> int | None:
        """CAS 回到 running 并把执行次数加一：from_status 与 attempt 都对上才命中，返回新的执行次数。"""
        stmt = (
            update(ToolCallRecord)
            .where(
                ToolCallRecord.id == record_id,
                ToolCallRecord.status == from_status,
                ToolCallRecord.attempt == attempt,
            )
            # 开始时间记这一次执行开始的时刻：审批后执行的记录挂起时就插入了，safe 重放的是上一次的开始时间。
            .values(
                status="running",
                attempt=ToolCallRecord.attempt + 1,
                input_args=input_args,
                started_at=func.now(),
            )
            .returning(ToolCallRecord.attempt)
            .execution_options(synchronize_session=False)
        )
        return (await self.db.execute(stmt)).scalar_one_or_none()

    async def settle_awaiting_ledger(
        self,
        record_id: UUID,
        *,
        status: str,
        output_data: Any,
        error_message: str | None,
    ) -> bool:
        """等待人工交互的记录不经执行收尾：只在仍是 awaiting_interaction 时写入，返回是否命中。"""
        stmt = (
            update(ToolCallRecord)
            .where(
                ToolCallRecord.id == record_id,
                ToolCallRecord.status == "awaiting_interaction",
            )
            .values(
                status=status,
                output_data=output_data,
                error_message=error_message,
                finished_at=datetime.now(UTC),
            )
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(stmt)
        return (cast(CursorResult[Any], result).rowcount or 0) > 0

    async def settle_ledger(
        self,
        record_id: UUID,
        attempt: int,
        *,
        status: str,
        output_data: Any,
        error_message: str | None,
    ) -> bool:
        """本次执行的结果：只在记录仍是 running 且执行次数是本次时写入。"""
        stmt = (
            update(ToolCallRecord)
            .where(
                ToolCallRecord.id == record_id,
                ToolCallRecord.status == "running",
                ToolCallRecord.attempt == attempt,
            )
            .values(
                status=status,
                output_data=output_data,
                error_message=error_message,
                finished_at=datetime.now(UTC),
            )
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(stmt)
        return (cast(CursorResult[Any], result).rowcount or 0) > 0

    async def list_ledger(
        self,
        run_id: UUID,
        caller_key: str,
        tool_use_ids: Sequence[str],
    ) -> list[ToolCallRecord]:
        stmt = (
            select(ToolCallRecord)
            .where(
                ToolCallRecord.run_id == run_id,
                ToolCallRecord.caller_key == caller_key,
                ToolCallRecord.tool_use_id.in_(list(tool_use_ids)),
            )
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def list_builtin_calls(
        self, session_id: UUID, run_id: UUID, caller_key: str, tool_name: str,
    ) -> list[ToolCallRecord]:
        """只取该发起方实际登记的内置工具调用，包括失败和未执行的记录。"""
        stmt = (
            select(ToolCallRecord)
            .where(
                ToolCallRecord.session_id == session_id,
                ToolCallRecord.run_id == run_id,
                ToolCallRecord.caller_key == caller_key,
                ToolCallRecord.tool_name == tool_name,
                ToolCallRecord.source.is_(None),
            )
            .order_by(ToolCallRecord.finished_at, ToolCallRecord.id)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def close_ledger(
        self,
        run_id: UUID,
        *,
        from_status: str,
        status: str,
        message: str,
        caller_key: str | None = None,
    ) -> int:
        """运行收尾：这个运行里（可再限定到一个发起方）仍处于 from_status 的记录改为终态
        （执行中 → unknown，等待审批 → rejected）。"""
        conditions = [ToolCallRecord.run_id == run_id, ToolCallRecord.status == from_status]
        if caller_key is not None:
            conditions.append(ToolCallRecord.caller_key == caller_key)
        stmt = (
            update(ToolCallRecord)
            .where(*conditions)
            .values(status=status, error_message=message, finished_at=datetime.now(UTC))
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(stmt)
        return cast(CursorResult[Any], result).rowcount or 0

    async def list_by_status(self, run_ids: Sequence[UUID], status: str) -> list[ToolCallRecord]:
        """这些运行里处于 status 的记录，按开始先后。"""
        if not run_ids:
            return []
        stmt = (
            select(ToolCallRecord)
            .where(ToolCallRecord.run_id.in_(list(run_ids)), ToolCallRecord.status == status)
            .order_by(ToolCallRecord.started_at, ToolCallRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def callers_with_unsafe_effects(self, run_id: UUID, caller_keys: Sequence[str]) -> set[str]:
        """这些发起方里，账本有 safe 以外、已开始执行（执行次数大于 0）的调用的那些。

        没声明重放策略的旧记录按 never 算；被拒、预算耗尽等没执行的记录执行次数为 0，不算。
        """
        if not caller_keys:
            return set()
        stmt = (
            select(ToolCallRecord.caller_key)
            .where(
                ToolCallRecord.run_id == run_id,
                ToolCallRecord.caller_key.in_(list(caller_keys)),
                ToolCallRecord.attempt > 0,
                or_(ToolCallRecord.replay.is_(None), ToolCallRecord.replay != "safe"),
            )
            .distinct()
        )
        return {key for key in await self.db.scalars(stmt) if key is not None}
