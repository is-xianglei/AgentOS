"""MCP server 域的数据访问：mcp_servers、mcp_server_secrets 与 OAuth 的两张表，事务由调用方边界提交。"""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID

from sqlalchemy import ColumnElement, CursorResult, Select, Update, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from mcp_server.models import (
    McpOAuthClientRecord,
    McpOAuthTokenRecord,
    McpServerRecord,
    McpServerSecretRecord,
)

# 私有 server 上限的咨询锁命名空间，即 pg_advisory_xact_lock(int4, int4) 的第一个键（ASCII "MCPS"），
# 第二个键是用户 UUID 的哈希；与 "USER"、"DEPT" 命名空间互不阻塞。
PRIVATE_QUOTA_LOCK_NAMESPACE = 0x4D435053


class McpServerRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    @staticmethod
    def _in_workspace(workspace_id: UUID) -> Select[tuple[McpServerRecord]]:
        return select(McpServerRecord).where(McpServerRecord.workspace_id == workspace_id)

    async def get(self, workspace_id: UUID, server_id: UUID) -> McpServerRecord | None:
        stmt = self._in_workspace(workspace_id).where(McpServerRecord.id == server_id)
        return await self.db.scalar(stmt)

    async def get_for_update(self, workspace_id: UUID, server_id: UUID) -> McpServerRecord | None:
        """加行锁读：更新、删除与写探测结果之间串行，配置版本按锁内读到的值核对。"""
        stmt = (
            self._in_workspace(workspace_id)
            .where(McpServerRecord.id == server_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return await self.db.scalar(stmt)

    async def list_visible(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        include_disabled_shared: bool,
        limit: int,
        offset: int,
    ) -> tuple[list[McpServerRecord], int]:
        """共享 server（按需排除停用的）加上 user_id 本人的私有 server，私有在后、各自按 key 排序。"""
        shared: ColumnElement[bool] = McpServerRecord.owner_user_id.is_(None)
        if not include_disabled_shared:
            shared = shared & McpServerRecord.is_enabled.is_(True)
        stmt = self._in_workspace(workspace_id).where(
            McpServerRecord.is_deleted.is_(False),
            or_(shared, McpServerRecord.owner_user_id == user_id),
        )
        total = await self.db.scalar(stmt.with_only_columns(func.count(McpServerRecord.id)))
        page = stmt.order_by(
            McpServerRecord.owner_user_id.is_not(None),
            McpServerRecord.server_key,
            McpServerRecord.id,
        ).limit(limit).offset(offset)
        return list(await self.db.scalars(page)), int(total or 0)

    async def list_enabled_usable(self, workspace_id: UUID, user_id: UUID) -> list[McpServerRecord]:
        """回合可用的 server：已启用的共享 server，加上 user_id 本人已启用的私有 server。"""
        stmt = (
            self._in_workspace(workspace_id)
            .where(
                McpServerRecord.is_enabled.is_(True),
                or_(
                    McpServerRecord.owner_user_id.is_(None),
                    McpServerRecord.owner_user_id == user_id,
                ),
            )
            .order_by(McpServerRecord.server_key)
        )
        return list(await self.db.scalars(stmt))

    async def list_by_ids(
        self,
        workspace_id: UUID,
        server_ids: Sequence[UUID],
    ) -> list[McpServerRecord]:
        """本工作区内这些 ID 对应的有效 server（共享与私有都在内），按 ID 排序。"""
        if not server_ids:
            return []
        stmt = (
            self._in_workspace(workspace_id)
            .where(McpServerRecord.id.in_(list(server_ids)))
            .order_by(McpServerRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def key_taken(self, workspace_id: UUID, server_key: str) -> bool:
        """server_key 是否已被本工作区任一有效 server 占用，共享和私有一起算。"""
        stmt = (
            select(McpServerRecord.id)
            .where(
                McpServerRecord.workspace_id == workspace_id,
                McpServerRecord.server_key == server_key,
            )
            .limit(1)
        )
        return await self.db.scalar(stmt) is not None

    async def count_private(self, workspace_id: UUID, owner_user_id: UUID) -> int:
        stmt = select(func.count(McpServerRecord.id)).where(
            McpServerRecord.workspace_id == workspace_id,
            McpServerRecord.owner_user_id == owner_user_id,
        )
        return int(await self.db.scalar(stmt) or 0)

    async def add(self, record: McpServerRecord) -> McpServerRecord:
        """插入一条 server；撞部分唯一索引时 flush 抛 IntegrityError，由 Service 转成 409。"""
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)
        return record

    async def save(
        self,
        record: (
            McpServerRecord | McpServerSecretRecord | McpOAuthClientRecord | McpOAuthTokenRecord
        ),
    ) -> None:
        self.db.add(record)
        await self.db.flush()
        await self.db.refresh(record)

    async def soft_delete(self, record: McpServerRecord) -> None:
        record.is_deleted = True
        record.deleted_at = datetime.now(UTC)
        await self.db.flush()

    # ---------- 凭证：只有需要凭证的方法才调用，列表与详情不读这张表 ----------

    async def get_secret(self, server_id: UUID) -> McpServerSecretRecord | None:
        stmt = select(McpServerSecretRecord).where(McpServerSecretRecord.server_id == server_id)
        return await self.db.scalar(stmt)

    async def list_secrets(self, server_ids: Sequence[UUID]) -> dict[UUID, McpServerSecretRecord]:
        if not server_ids:
            return {}
        stmt = select(McpServerSecretRecord).where(
            McpServerSecretRecord.server_id.in_(list(server_ids)),
        )
        return {row.server_id: row for row in await self.db.scalars(stmt)}

    async def soft_delete_secrets(self, server_id: UUID) -> None:
        """软删这个 server 的有效凭证行；没有凭证时什么也不做。"""
        await self.db.execute(
            update(McpServerSecretRecord)
            .where(
                McpServerSecretRecord.server_id == server_id,
                McpServerSecretRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=datetime.now(UTC)),
        )

    async def get_shared_by_key(
        self,
        workspace_id: UUID,
        server_key: str,
    ) -> McpServerRecord | None:
        stmt = self._in_workspace(workspace_id).where(
            McpServerRecord.owner_user_id.is_(None),
            McpServerRecord.server_key == server_key,
        )
        return await self.db.scalar(stmt)

    async def lock_private_quota(self, owner_user_id: UUID) -> None:
        """按用户加事务级咨询锁，让同一用户并发创建私有 server 时串行核对上限；提交或回滚时释放。"""
        await self.db.execute(
            select(
                func.pg_advisory_xact_lock(
                    PRIVATE_QUOTA_LOCK_NAMESPACE, func.hashtext(str(owner_user_id))
                ),
            ),
        )

    # ---------- OAuth：客户端注册与用户 token，只有建连、刷新与授权流程才读 ----------

    async def get_oauth_client(self, server_id: UUID) -> McpOAuthClientRecord | None:
        stmt = select(McpOAuthClientRecord).where(McpOAuthClientRecord.server_id == server_id)
        return await self.db.scalar(stmt)

    async def soft_delete_oauth_clients(self, server_id: UUID) -> None:
        await self.db.execute(
            update(McpOAuthClientRecord)
            .where(
                McpOAuthClientRecord.server_id == server_id,
                McpOAuthClientRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=datetime.now(UTC)),
        )

    async def get_oauth_token(self, server_id: UUID, user_id: UUID) -> McpOAuthTokenRecord | None:
        """读一个用户的有效 token，不加锁。"""
        stmt = select(McpOAuthTokenRecord).where(
            McpOAuthTokenRecord.server_id == server_id,
            McpOAuthTokenRecord.user_id == user_id,
        )
        return await self.db.scalar(stmt)

    async def lock_oauth_token_skip_locked(
        self,
        server_id: UUID,
        user_id: UUID,
    ) -> McpOAuthTokenRecord | None:
        """给有效 token 行加 FOR NO KEY UPDATE 锁；行正被别的事务锁着就返回 None，不等锁。"""
        stmt = (
            select(McpOAuthTokenRecord)
            .where(
                McpOAuthTokenRecord.server_id == server_id,
                McpOAuthTokenRecord.user_id == user_id,
            )
            .with_for_update(key_share=True, skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return await self.db.scalar(stmt)

    async def acquire_refresh_lease(
        self,
        token_id: UUID,
        version: int,
        owner: str,
        seconds: float,
    ) -> bool:
        """CAS 取刷新租约：版本未变，且租约空闲、已过期或本就属于 owner；到期时间按数据库时钟算。"""
        now = func.clock_timestamp()
        stmt = (
            update(McpOAuthTokenRecord)
            .where(
                McpOAuthTokenRecord.id == token_id,
                McpOAuthTokenRecord.version == version,
                McpOAuthTokenRecord.is_deleted.is_(False),
                or_(
                    McpOAuthTokenRecord.refresh_lease_owner.is_(None),
                    McpOAuthTokenRecord.refresh_lease_owner == owner,
                    McpOAuthTokenRecord.refresh_lease_expires_at < now,
                ),
            )
            .values(
                refresh_lease_owner=owner,
                refresh_lease_expires_at=now + timedelta(seconds=seconds),
            )
        )
        return await self._applied(stmt)

    async def write_refreshed_token(
        self,
        token_id: UUID,
        owner: str,
        version: int,
        columns: dict[str, Any],
    ) -> bool:
        """条件写回新 token：仍持租约、版本未变、未被软删；版本加一并清租约。"""
        stmt = (
            update(McpOAuthTokenRecord)
            .where(*self._leased(token_id, owner, version))
            .values(
                **columns,
                version=McpOAuthTokenRecord.version + 1,
                refresh_lease_owner=None,
                refresh_lease_expires_at=None,
            )
        )
        return await self._applied(stmt)

    async def soft_delete_leased_token(self, token_id: UUID, owner: str, version: int) -> bool:
        """与写回同条件的软删：授权服务器明确拒绝刷新时把 token 标记为失效。"""
        stmt = (
            update(McpOAuthTokenRecord)
            .where(*self._leased(token_id, owner, version))
            .values(
                is_deleted=True,
                deleted_at=datetime.now(UTC),
                refresh_lease_owner=None,
                refresh_lease_expires_at=None,
            )
        )
        return await self._applied(stmt)

    async def release_refresh_lease(self, token_id: UUID, owner: str) -> bool:
        """只清 owner 自己的租约，不动 token。"""
        stmt = (
            update(McpOAuthTokenRecord)
            .where(
                McpOAuthTokenRecord.id == token_id,
                McpOAuthTokenRecord.refresh_lease_owner == owner,
            )
            .values(refresh_lease_owner=None, refresh_lease_expires_at=None)
        )
        return await self._applied(stmt)

    async def soft_delete_token_unless_refreshing(
        self,
        server_id: UUID,
        user_id: UUID,
        access_token: str,
    ) -> bool:
        """库里仍是这份 access_token 且没有未过期的刷新租约时软删，返回是否软删了。"""
        stmt = (
            update(McpOAuthTokenRecord)
            .where(
                McpOAuthTokenRecord.server_id == server_id,
                McpOAuthTokenRecord.user_id == user_id,
                McpOAuthTokenRecord.is_deleted.is_(False),
                McpOAuthTokenRecord.token["access_token"].astext == access_token,
                or_(
                    McpOAuthTokenRecord.refresh_lease_owner.is_(None),
                    McpOAuthTokenRecord.refresh_lease_expires_at < func.clock_timestamp(),
                ),
            )
            .values(is_deleted=True, deleted_at=datetime.now(UTC))
        )
        return await self._applied(stmt)

    @staticmethod
    def _leased(token_id: UUID, owner: str, version: int) -> tuple[ColumnElement[bool], ...]:
        return (
            McpOAuthTokenRecord.id == token_id,
            McpOAuthTokenRecord.refresh_lease_owner == owner,
            McpOAuthTokenRecord.version == version,
            McpOAuthTokenRecord.is_deleted.is_(False),
        )

    async def _applied(self, stmt: Update) -> bool:
        """执行单行条件更新，返回是否命中。条件里有数据库时钟，不回写会话里已加载的实例。"""
        result = await self.db.execute(stmt.execution_options(synchronize_session=False))
        return int(cast(CursorResult[Any], result).rowcount or 0) == 1

    async def list_oauth_tokens(
        self,
        server_ids: Sequence[UUID],
        user_id: UUID,
    ) -> dict[UUID, McpOAuthTokenRecord]:
        if not server_ids:
            return {}
        stmt = select(McpOAuthTokenRecord).where(
            McpOAuthTokenRecord.server_id.in_(list(server_ids)),
            McpOAuthTokenRecord.user_id == user_id,
        )
        return {row.server_id: row for row in await self.db.scalars(stmt)}

    async def soft_delete_oauth_tokens(self, server_id: UUID, user_id: UUID | None = None) -> int:
        """软删有效 token：给了 user_id 只删这个用户的，否则删这个 server 的全部；返回软删的行数。"""
        stmt = update(McpOAuthTokenRecord).where(
            McpOAuthTokenRecord.server_id == server_id,
            McpOAuthTokenRecord.is_deleted.is_(False),
        )
        if user_id is not None:
            stmt = stmt.where(McpOAuthTokenRecord.user_id == user_id)
        result = await self.db.execute(stmt.values(is_deleted=True, deleted_at=datetime.now(UTC)))
        return int(cast(CursorResult[Any], result).rowcount or 0)

    async def get_by_id_for_update(
        self,
        server_id: UUID,
        *,
        skip_locked: bool = False,
    ) -> McpServerRecord | None:
        """按 ID 加行锁读（不限定工作区）：OAuth 快照回写由适配器按 server_id 调用，身份来自可信回合。

        skip_locked 时行已被别的事务锁住就返回 None，不等待。
        """
        stmt = (
            select(McpServerRecord)
            .where(McpServerRecord.id == server_id)
            .with_for_update(skip_locked=skip_locked)
            .execution_options(populate_existing=True)
        )
        return await self.db.scalar(stmt)
