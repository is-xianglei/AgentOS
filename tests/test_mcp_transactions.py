"""MCP 工具发现和 OAuth 刷新只在数据库操作期间打开事务。"""

from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid7

import pytest
from mcp import Client
from mcp_types import Tool as SdkTool

from harness.adapters.mcp import provider
from harness.adapters.mcp.runtime import McpRuntime
from harness.app.tool_resolver import TurnToolResolver
from harness.app.tool_set import ToolSet
from harness.domain.mcp import McpServerConfig, McpServerEntry
from harness.domain.mcp_oauth import McpOAuthToken
from harness.domain.tool import ToolScope
from mcp_server import actions
from mcp_server.service import TokenRefreshClaim, TokenRefreshLease

pytestmark = pytest.mark.anyio


async def test_scoped_tool_lookup_closes_session_before_remote_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = object()
    scope = ToolScope(workspace_id=uuid7(), user_id=uuid7())
    entry = McpServerEntry(
        config=McpServerConfig(
            server_id=uuid7(),
            workspace_id=scope.workspace_id,
            owner_user_id=None,
            server_key="test",
            url="https://example.test/mcp",
        ),
    )
    steps: list[str] = []

    @asynccontextmanager
    async def open_session() -> AsyncIterator[object]:
        steps.append("打开会话")
        try:
            yield session
        finally:
            steps.append("关闭会话")

    async def list_usable_servers(
        db: object, workspace_id: UUID, user_id: UUID,
    ) -> list[McpServerEntry]:
        assert (db, workspace_id, user_id) == (session, scope.workspace_id, scope.user_id)
        steps.append("读取配置")
        return [entry]

    async def list_remote_tools(client: Client) -> list[SdkTool]:
        assert steps[-1] == "关闭会话"
        steps.append("读取远端工具")
        return []

    runtime = MagicMock(spec=McpRuntime)
    lease = MagicMock()

    async def run_remote_tool_listing(pending: Awaitable[list[SdkTool]]) -> list[SdkTool]:
        return await pending

    lease.run = AsyncMock(side_effect=run_remote_tool_listing)
    runtime.connection.return_value.__aenter__.return_value = lease
    monkeypatch.setattr(actions, "AsyncSessionLocal", open_session)
    monkeypatch.setattr(actions.mcp_scripts, "list_usable_servers", list_usable_servers)
    monkeypatch.setattr(provider, "list_all_tools", list_remote_tools)
    source = provider.McpToolProvider(
        runtime=runtime,
        servers=actions.McpServerCatalog(),
        limits=provider.McpProviderLimits(
            list_timeout=1,
            call_timeout=1,
            max_output_chars=100,
            max_schema_bytes=100,
        ),
    )
    resolver = TurnToolResolver(ToolSet(()), (source,), total_timeout=1)

    resolved = await resolver.resolve(scope)

    assert resolved.faults == ()
    assert steps == ["打开会话", "读取配置", "关闭会话", "读取远端工具"]


async def test_oauth_refresh_commits_lease_before_exchange_and_result_after(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    lease = TokenRefreshLease(
        token_id=uuid7(),
        server_id=uuid7(),
        user_id=uuid7(),
        owner="test-worker",
        version=1,
        token=McpOAuthToken(access_token="stale"),
    )
    refreshed = McpOAuthToken(access_token="fresh")
    sessions: list[object] = []
    steps: list[str] = []

    @asynccontextmanager
    async def begin() -> AsyncIterator[object]:
        session = object()
        sessions.append(session)
        yield session
        steps.append("提交事务")

    async def claim(
        db: object,
        server_id: UUID,
        user_id: UUID,
        stale_access_token: str,
        owner: str,
        lease_seconds: float,
    ) -> TokenRefreshClaim:
        assert (server_id, user_id, stale_access_token) == (lease.server_id, lease.user_id, "stale")
        assert (db, owner) == (sessions[0], lease.owner)
        steps.append("写入租约")
        return TokenRefreshClaim.leased(lease)

    async def exchange(token: McpOAuthToken) -> McpOAuthToken:
        assert token is lease.token
        assert steps == ["写入租约", "提交事务"]
        steps.append("向授权服务刷新")
        return refreshed

    async def finish(
        db: object, current_lease: TokenRefreshLease, token: McpOAuthToken | None,
    ) -> bool:
        assert db is sessions[1]
        assert current_lease is lease
        assert token is refreshed
        steps.append("写入新凭证")
        return True

    factory = MagicMock()
    factory.begin.side_effect = begin
    monkeypatch.setattr(actions, "AsyncSessionLocal", factory)
    monkeypatch.setattr(actions, "claim_oauth_refresh", claim)
    monkeypatch.setattr(actions, "finish_oauth_refresh", finish)
    catalog = actions.McpOAuthCatalog(refresh_timeout=1, lease_owner=lambda: lease.owner)

    result = await catalog.refresh_token_leased(lease.server_id, lease.user_id, "stale", exchange)

    assert result is refreshed
    assert steps == ["写入租约", "提交事务", "向授权服务刷新", "写入新凭证", "提交事务"]
