"""mcp_server 域对 harness 端口的生产实现。"""

import asyncio
import logging
from collections.abc import Callable, Sequence
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from database.engine import AsyncSessionLocal
from harness.domain.mcp import (
    McpProbeResult,
    McpServerConfig,
    McpServerEntry,
    McpToolSummary,
)
from harness.domain.mcp_config import (
    McpServerDraft,
    McpServerUpdate,
    McpServerView,
    McpWritableServer,
)
from harness.domain.mcp_oauth import McpOAuthClient, McpOAuthGrant, McpOAuthToken, McpTokenRefresh
from harness.domain.tool import ToolScope
from mcp_server import service as mcp_scripts
from mcp_server.service import (
    TokenRefreshLease,
    claim_oauth_refresh,
    expire_oauth_token,
    finish_oauth_refresh,
    read_oauth_client,
    read_oauth_token,
    release_oauth_refresh,
    write_oauth_client,
    write_tools_snapshot,
)

logger = logging.getLogger(__name__)

# 刷新租约时长 = 刷新请求时限 + 余量：活着的刷新者在租约到期前一定已经写回或放手（§12.1）。
REFRESH_LEASE_MARGIN_SECONDS = 5.0
# 别人在刷新时重读的间隔。
REFRESH_POLL_SECONDS = 0.2


class McpTokenRefreshTimeout(AgentException):
    """刷新没有在时限内完成：本次刷新请求超时，或等别处的刷新超过租约时长。调用方判为需要重新授权。"""

    status_code = 409


class McpServerCatalog:
    """按回合身份列出可用 server 的配置与凭证，结构化满足 harness/app/mcp_port.py 的 McpServerSource。"""

    async def list_servers(self, scope: ToolScope) -> Sequence[McpServerEntry]:
        """已启用的共享 server 加上 scope.user_id 本人的私有 server。"""
        async with AsyncSessionLocal() as db:
            return await mcp_scripts.list_usable_servers(db, scope.workspace_id, scope.user_id)


class McpOAuthCatalog:
    """管理界面和后台工具共用 OAuth 存储，后台刷新分段提交租约与结果。"""

    def __init__(
        self,
        *,
        refresh_timeout: float,
        lease_owner: Callable[[], str],
    ) -> None:
        self._refresh_timeout = refresh_timeout
        self._lease_seconds = refresh_timeout + REFRESH_LEASE_MARGIN_SECONDS
        self._lease_owner = lease_owner

    async def get_client(
        self, db: AsyncSession | None, server_id: UUID
    ) -> McpOAuthClient | None:
        if db is not None:
            return await read_oauth_client(db, server_id)
        async with AsyncSessionLocal() as client_db:
            return await read_oauth_client(client_db, server_id)

    async def save_client(self, db: AsyncSession, server_id: UUID, client: McpOAuthClient) -> None:
        await write_oauth_client(db, server_id, client)

    async def get_token(
        self,
        server_id: UUID,
        user_id: UUID,
    ) -> McpOAuthToken | None:
        async with AsyncSessionLocal() as db:
            return await read_oauth_token(db, server_id, user_id)

    async def refresh_token_leased(
        self,
        server_id: UUID,
        user_id: UUID,
        stale_access_token: str,
        refresh: McpTokenRefresh,
    ) -> McpOAuthToken | None:
        """持刷新租约刷新：取租约后在事务之外调用 refresh，再按租约条件写回。

        库里已不是 stale_access_token 就直接返回库里的（没有有效 token 返回 None）；别人持租约时每 200 毫秒重读，
        持有者写回就用新 token，持有者失联、租约过期就接手，总等待不超过租约时长，超过抛 McpTokenRefreshTimeout。
        写回落空（租约被接手、token 已被更新或撤销）丢弃本次结果、回到第一段重读；重读时 token 未变且租约空闲
        （接手者没拿到结果就放手了），用已拿到的结果写回，不再发第二次刷新请求：refresh_token 可能已被轮换。
        """
        owner = self._lease_owner()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._lease_seconds
        exchanged = False
        refreshed: McpOAuthToken | None = None
        while True:
            async with AsyncSessionLocal.begin() as db:
                claim = await claim_oauth_refresh(
                    db,
                    server_id,
                    user_id,
                    stale_access_token,
                    owner,
                    self._lease_seconds,
                )
            if claim.lease is None:
                if not claim.busy:
                    return claim.token
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise McpTokenRefreshTimeout.message(
                        "等待别处刷新 MCP 授权超时",
                        {"server_id": server_id},
                    )
                await asyncio.sleep(min(REFRESH_POLL_SECONDS, remaining))
                continue
            if not exchanged:
                refreshed = await self._exchange(claim.lease, refresh)
                exchanged = True
            async with AsyncSessionLocal.begin() as db:
                written = await finish_oauth_refresh(db, claim.lease, refreshed)
            if written:
                return refreshed

    async def _exchange(
        self,
        lease: TokenRefreshLease,
        refresh: McpTokenRefresh,
    ) -> McpOAuthToken | None:
        """事务外调刷新回调，限时 refresh_timeout（小于租约时长）；没有结果就放手租约再把异常交给调用方。"""
        try:
            async with asyncio.timeout(self._refresh_timeout):
                return await refresh(lease.token)
        except TimeoutError as exc:
            await self._release(lease)
            raise McpTokenRefreshTimeout.message(
                "刷新 MCP 授权超时",
                {"server_id": lease.server_id},
            ) from exc
        except BaseException:
            # 含取消：释放租约后再重抛取消，等待者不必等到租约过期。
            await self._release(lease)
            raise

    async def _release(self, lease: TokenRefreshLease) -> None:
        """放手失败只记日志：租约到期后照样可以被接手，不能用它盖掉刷新本身的异常。"""
        try:
            async with AsyncSessionLocal.begin() as db:
                await release_oauth_refresh(db, lease)
        except Exception as exc:  # noqa: BLE001  见上
            logger.warning(
                "MCP OAuth 刷新租约放手失败，等它到期，server_id=%s，错误类型=%s",
                lease.server_id,
                type(exc).__name__,
                extra={"mcp_server_id": lease.server_id, "user_id": lease.user_id},
            )

    async def invalidate_token(
        self, server_id: UUID, user_id: UUID, access_token: str
    ) -> bool:
        async with AsyncSessionLocal.begin() as db:
            return await expire_oauth_token(db, server_id, user_id, access_token)

    async def record_tools_snapshot(
        self,
        db: AsyncSession | None,
        server_id: UUID,
        config_rev: int,
        tools: Sequence[McpToolSummary],
    ) -> bool:
        if db is not None:
            return await write_tools_snapshot(db, server_id, config_rev, tools)
        async with AsyncSessionLocal.begin() as snapshot_db:
            return await write_tools_snapshot(snapshot_db, server_id, config_rev, tools)


class McpServerGatewayRegistry:
    """MCP 管理入口在当前请求会话中读写 server 配置。"""

    def __init__(self, db: AsyncSession) -> None:
        self._db = db

    async def list_servers(
        self, workspace_id: UUID, actor_user_id: UUID, *, limit: int, offset: int
    ) -> tuple[tuple[McpServerView, ...], int]:
        return await mcp_scripts.list_visible_servers(
            self._db, workspace_id, actor_user_id, limit=limit, offset=offset
        )

    async def get_server(
        self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
    ) -> McpServerView:
        return await mcp_scripts.read_server(self._db, workspace_id, actor_user_id, server_id)

    async def prepare_create(
        self, workspace_id: UUID, actor_user_id: UUID, draft: McpServerDraft
    ) -> None:
        await mcp_scripts.check_create(self._db, workspace_id, actor_user_id, draft)

    async def create_server(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        draft: McpServerDraft,
        probe: McpProbeResult,
    ) -> McpServerView:
        return await mcp_scripts.create_server(
            self._db, workspace_id, actor_user_id, draft, probe
        )

    async def load_for_write(
        self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
    ) -> McpWritableServer:
        return await mcp_scripts.load_server_for_write(
            self._db, workspace_id, actor_user_id, server_id
        )

    async def apply_update(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        update: McpServerUpdate,
        probe: McpProbeResult | None,
    ) -> McpServerView:
        return await mcp_scripts.apply_server_update(
            self._db, workspace_id, actor_user_id, server_id, update, probe
        )

    async def delete_server(
        self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
    ) -> None:
        await mcp_scripts.delete_server(self._db, workspace_id, actor_user_id, server_id)

    async def record_probe(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        probe: McpProbeResult,
        base_rev: int,
    ) -> McpServerView:
        return await mcp_scripts.record_server_probe(
            self._db, workspace_id, actor_user_id, server_id, probe, base_rev
        )

    async def require_oauth_server(
        self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
    ) -> McpServerConfig:
        return await mcp_scripts.read_oauth_server(
            self._db, workspace_id, actor_user_id, server_id
        )

    async def save_oauth_token(
        self, workspace_id: UUID, actor_user_id: UUID, grant: McpOAuthGrant
    ) -> McpServerView:
        return await mcp_scripts.save_oauth_grant(
            self._db, workspace_id, actor_user_id, grant
        )

    async def revoke_oauth_token(
        self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
    ) -> bool:
        return await mcp_scripts.revoke_oauth_grant(
            self._db, workspace_id, actor_user_id, server_id
        )
