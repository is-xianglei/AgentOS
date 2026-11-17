"""mcp_server 域对 harness 端口的生产实现（动作层，docs/short-transaction-design.md §3.1）。

数据层 McpServerService 是同步的，应用层端口是 async 的，这里的转发器把两者接起来：
- McpServerCatalog（McpServerSource）：每回合经组装根注入的会话工厂开短会话，读 server 配置、凭证与当前用户的
  OAuth token，只读不写；
- McpOAuthCatalog（McpOAuthStore）：OAuth 适配器读写客户端注册与 token，经不属于任何执行的工作单元网关执行
  mcp_server/service.py 末尾的事务脚本，每次调用都是独立的短事务；刷新持租约，HTTP 在事务之外（§12.1）；
- McpServerRequestRegistry（McpServerRegistry）：McpAdminService 的 server 配置读写，绑定请求的会话与事务。

McpServerCatalog 与 McpServerRequestRegistry 仍是第 2 步的过渡写法（AsyncSession.run_sync），第 10 步改为经网关。
读写规则仍归 McpServerService，这里只负责事务的划分与等待。
"""

import asyncio
import logging
from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager

from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.app.uow_port import UnitOfWork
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
from mcp_server.service import (
    McpServerService,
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

# 打开一个独立数据库会话的工厂（如 async_sessionmaker），由组装根注入。
type SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]

# 刷新租约时长 = 刷新请求时限 + 余量：活着的刷新者在租约到期前一定已经写回或放手（§12.1）。
REFRESH_LEASE_MARGIN_SECONDS = 5.0
# 别人在刷新时重读的间隔。
REFRESH_POLL_SECONDS = 0.2


class McpTokenRefreshTimeout(AgentException):
    """刷新没有在时限内完成：本次刷新请求超时，或等别处的刷新超过租约时长。调用方判为需要重新授权。"""

    status_code = 409


class McpServerCatalog:
    """按回合身份列出可用 server 的配置与凭证，结构化满足 harness/app/mcp_port.py 的 McpServerSource。"""

    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def list_servers(self, scope: ToolScope) -> Sequence[McpServerEntry]:
        """已启用的共享 server 加上 scope.user_id 本人的私有 server；短会话只读，退出时回滚并关闭。"""
        async with self._session_factory() as db:
            return await db.run_sync(
                lambda sync_db: McpServerService(sync_db).list_usable(
                    scope.workspace_id,
                    scope.user_id,
                )
            )


class McpOAuthCatalog:
    """OAuth 客户端注册与 token 的读写，结构化满足 harness/app/mcp_port.py 的 McpOAuthStore。

    不借用回合或请求的事务：每次调用经网关开独立短事务并当场提交。刷新换来的新 token 必须落库，授权服务器那边
    旧的 refresh_token 可能已经作废，不能随回合回滚而丢。调用方即使处在外层事务里（回合、请求），这里的短事务
    也在另一条连接上，彼此不等待；外层事务不持有 token 行锁（回合事务不写 token 表，完成授权的请求拉快照时不走
    刷新路径），取租约也不等行锁（见 McpServerService.claim_token_refresh）。
    """

    def __init__(
        self,
        uow: UnitOfWork,
        *,
        refresh_timeout: float,
        lease_owner: Callable[[], str],
    ) -> None:
        self._uow = uow
        self._refresh_timeout = refresh_timeout
        self._lease_seconds = refresh_timeout + REFRESH_LEASE_MARGIN_SECONDS
        self._lease_owner = lease_owner

    async def get_client(self, server_id: int) -> McpOAuthClient | None:
        return await self._uow.read(read_oauth_client, server_id)

    async def save_client(self, server_id: int, client: McpOAuthClient) -> None:
        await self._uow.write(None, write_oauth_client, server_id, client)

    async def get_token(self, server_id: int, user_id: int) -> McpOAuthToken | None:
        return await self._uow.read(read_oauth_token, server_id, user_id)

    async def refresh_token_leased(
        self,
        server_id: int,
        user_id: int,
        stale_access_token: str,
        refresh: McpTokenRefresh,
    ) -> McpOAuthToken | None:
        """持刷新租约刷新：短事务取租约 → 事务外调 refresh → 短事务按租约条件写回（§12.1）。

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
            claim = await self._uow.write(
                None,
                claim_oauth_refresh,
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
            if await self._uow.write(None, finish_oauth_refresh, claim.lease, refreshed):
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
            # 含取消：网关把放手这个工作单元跑完再重抛取消，等待者不必等到租约过期。
            await self._release(lease)
            raise

    async def _release(self, lease: TokenRefreshLease) -> None:
        """放手失败只记日志：租约到期后照样可以被接手，不能用它盖掉刷新本身的异常。"""
        try:
            await self._uow.write(None, release_oauth_refresh, lease)
        except Exception as exc:  # noqa: BLE001  见上
            logger.warning(
                "MCP OAuth 刷新租约放手失败，等它到期，server_id=%s，错误类型=%s",
                lease.server_id,
                type(exc).__name__,
                extra={"mcp_server_id": lease.server_id, "user_id": lease.user_id},
            )

    async def invalidate_token(self, server_id: int, user_id: int, access_token: str) -> bool:
        return await self._uow.write(
            None,
            expire_oauth_token,
            server_id,
            user_id,
            access_token,
        )

    async def record_tools_snapshot(
        self,
        server_id: int,
        config_rev: int,
        tools: Sequence[McpToolSummary],
    ) -> bool:
        return await self._uow.write(None, write_tools_snapshot, server_id, config_rev, tools)


class McpServerRequestRegistry:
    """绑定请求会话的 server 配置读写，结构化满足 harness/app/mcp_port.py 的 McpServerRegistry。

    每个方法原样转发给同步的 McpServerService，校验与规则都在数据层；写入随请求事务（get_db）提交。
    """

    def __init__(self, db: AsyncSession) -> None:
        self._db = db

    async def list_servers(self, workspace_id: int, actor_user_id: int) -> list[McpServerView]:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).list_servers(workspace_id, actor_user_id)
        )

    async def get_server(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
    ) -> McpServerView:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).get_server(
                workspace_id,
                actor_user_id,
                server_id,
            )
        )

    async def prepare_create(
        self,
        workspace_id: int,
        actor_user_id: int,
        draft: McpServerDraft,
    ) -> None:
        await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).prepare_create(
                workspace_id,
                actor_user_id,
                draft,
            )
        )

    async def create_server(
        self,
        workspace_id: int,
        actor_user_id: int,
        draft: McpServerDraft,
        probe: McpProbeResult,
    ) -> McpServerView:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).create_server(
                workspace_id,
                actor_user_id,
                draft,
                probe,
            )
        )

    async def load_for_write(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
    ) -> McpWritableServer:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).load_for_write(
                workspace_id,
                actor_user_id,
                server_id,
            )
        )

    async def apply_update(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
        update: McpServerUpdate,
        probe: McpProbeResult | None,
    ) -> McpServerView:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).apply_update(
                workspace_id,
                actor_user_id,
                server_id,
                update,
                probe,
            )
        )

    async def delete_server(self, workspace_id: int, actor_user_id: int, server_id: int) -> None:
        await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).delete_server(
                workspace_id,
                actor_user_id,
                server_id,
            )
        )

    async def record_probe(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
        probe: McpProbeResult,
    ) -> McpServerView:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).record_probe(
                workspace_id,
                actor_user_id,
                server_id,
                probe,
            )
        )

    async def require_oauth_server(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
    ) -> McpServerConfig:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).require_oauth_server(
                workspace_id,
                actor_user_id,
                server_id,
            )
        )

    async def save_oauth_token(
        self,
        workspace_id: int,
        actor_user_id: int,
        grant: McpOAuthGrant,
    ) -> McpServerView:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).save_oauth_token(
                workspace_id,
                actor_user_id,
                grant,
            )
        )

    async def revoke_oauth_token(
        self,
        workspace_id: int,
        actor_user_id: int,
        server_id: int,
    ) -> bool:
        return await self._db.run_sync(
            lambda sync_db: McpServerService(sync_db).revoke_oauth_token(
                workspace_id,
                actor_user_id,
                server_id,
            )
        )
