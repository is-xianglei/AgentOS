"""mcp_server 域对 harness 端口的生产实现（动作层，docs/short-transaction-design.md §3.1）。

数据层 McpServerService 是同步的，应用层端口是 async 的，这里的转发器把两者接起来：
- McpServerCatalog（McpServerSource）：每回合经组装根注入的会话工厂开短会话，读 server 配置、凭证与当前用户的
  OAuth token，只读不写；
- McpOAuthCatalog（McpOAuthStore）：OAuth 适配器读写客户端注册与 token，每次调用自开短事务并提交；
- McpServerRequestRegistry（McpServerRegistry）：McpAdminService 的 server 配置读写，绑定请求的会话与事务。

第 2 步过渡期经 AsyncSession.run_sync 调用同步数据层，事务边界与拆分前一致（§18 第 2 步）；
第 10 步改为经工作单元网关。读写规则仍归 McpServerService，这里只负责会话与事务的生命周期。
"""

from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager

from sqlalchemy.ext.asyncio import AsyncSession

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
from mcp_server.service import McpServerService

# 打开一个独立数据库会话的工厂（如 async_sessionmaker），由组装根注入。
type SessionFactory = Callable[[], AbstractAsyncContextManager[AsyncSession]]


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

    事务例外（CLAUDE.md 事务规则第 5 条）：这里的写入不借用回合或请求的会话，每次调用自开短事务并当场提交。
    原因是生命周期不同：刷新换来的新 token 必须落库，授权服务器那边旧的 refresh_token 可能已经失效，
    不能随回合回滚而丢；行锁也要在 HTTP 往返结束后随提交立即释放，不能挂到回合结束。
    """

    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def get_client(self, server_id: int) -> McpOAuthClient | None:
        async with self._session_factory() as db:
            return await db.run_sync(
                lambda sync_db: McpServerService(sync_db).get_oauth_client(server_id)
            )

    async def save_client(self, server_id: int, client: McpOAuthClient) -> None:
        async with self._session_factory() as db:
            await db.run_sync(
                lambda sync_db: McpServerService(sync_db).save_oauth_client(server_id, client)
            )
            await db.commit()

    async def get_token(self, server_id: int, user_id: int) -> McpOAuthToken | None:
        async with self._session_factory() as db:
            return await db.run_sync(
                lambda sync_db: McpServerService(sync_db).get_oauth_token(server_id, user_id)
            )

    async def refresh_token_locked(
        self,
        server_id: int,
        user_id: int,
        refresh: McpTokenRefresh,
    ) -> McpOAuthToken | None:
        """专用短事务覆盖「加锁读 → 刷新的 HTTP 往返 → 写回」，提交时释放行锁；回调抛异常则回滚、不写库。

        第 2 步只把加锁读与写回拆成两段同步数据层调用，HTTP 往返仍在同一事务里持锁，行为与拆分前一致；
        改成刷新租约、不再持锁跨 HTTP 是设计稿 §12.1（第 4 步）。
        """
        async with self._session_factory() as db:
            try:
                locked = await db.run_sync(
                    lambda sync_db: McpServerService(sync_db).lock_token_for_refresh(
                        server_id,
                        user_id,
                    )
                )
                token = None
                if locked is not None:
                    refreshed = await refresh(locked.token)
                    token = await db.run_sync(
                        lambda sync_db: McpServerService(sync_db).finish_token_refresh(
                            locked,
                            refreshed,
                        )
                    )
                await db.commit()
            except BaseException:
                await db.rollback()
                raise
            return token

    async def invalidate_token(self, server_id: int, user_id: int, access_token: str) -> bool:
        async with self._session_factory() as db:
            changed = await db.run_sync(
                lambda sync_db: McpServerService(sync_db).invalidate_oauth_token(
                    server_id,
                    user_id,
                    access_token,
                )
            )
            await db.commit()
            return changed

    async def record_tools_snapshot(
        self,
        server_id: int,
        config_rev: int,
        tools: Sequence[McpToolSummary],
    ) -> bool:
        async with self._session_factory() as db:
            written = await db.run_sync(
                lambda sync_db: McpServerService(sync_db).record_tools_snapshot(
                    server_id,
                    config_rev,
                    tools,
                )
            )
            await db.commit()
            return written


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
