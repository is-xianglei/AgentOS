"""MCP server 域的业务规则：共享与私有 server 的可见性、写权限、上限、重名、配置版本与快照。

只处理数据库与业务规则，不做网络 I/O：探测由应用层 McpAdminService 经 McpServerConnector 完成。
应用层的 McpServerRegistry、McpServerSource、McpOAuthStore 端口由 mcp_server/actions.py 实现，
使用调用方提供的 AsyncSession 调用本服务。
- 共享 server 需要共享管理权限；私有 server 只有 owner 本人能写，普通成员可以建私有 server；
- 别人的私有 server 一律按不存在处理（404），列表里也看不到；
- 凭证表只在需要凭证的方法里读，列表与详情不读它；
- OAuth：客户端注册按 server 一行，token 按 (server, 用户) 一行，都只经本类读写；列表与详情只附带
  当前用户的授权状态（不含 token）。刷新按用户串行靠刷新租约与版本条件写回，由 McpOAuthCatalog 使用调用方的
  AsyncSession 执行本模块末尾的数据库操作。
"""

import logging
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from database.integrity import unique_conflicts
from harness.domain.mcp import (
    ApprovalMode,
    McpAuthType,
    McpProbeResult,
    McpSecret,
    McpServerConfig,
    McpServerEntry,
    McpToolSummary,
    model_tool_names,
    server_key_of,
)
from harness.domain.mcp_config import (
    McpServerDraft,
    McpServerUpdate,
    McpServerView,
    McpWritableServer,
)
from harness.domain.mcp_oauth import (
    McpOAuthAuthorization,
    McpOAuthClient,
    McpOAuthGrant,
    McpOAuthToken,
    oauth_authorization,
)
from mcp_server.models import (
    McpOAuthClientRecord,
    McpOAuthTokenRecord,
    McpServerRecord,
    McpServerSecretRecord,
)
from mcp_server.repository import McpServerRepository
from workspace.service import WorkspaceService

logger = logging.getLogger(__name__)
# 每个 server 只有一条有效的 OAuth 客户端注册（部分唯一索引）：并发发起授权时按它识别后到的注册。
OAUTH_CLIENT_INDEX = "uq_mcp_oauth_clients_active_server"



def _server_not_found() -> AgentException:
    # 别人的私有 server、别的工作区、已删除、成员眼里停用的共享 server 一律同一句话，不泄露存在与否。
    return AgentException.message("MCP server 不存在", status_code=404)


def _key_taken(server_key: str) -> AgentException:
    # 不透露 key 被谁占用：可能是别人的私有 server。
    return AgentException.message(
        "server_key 已被占用",
        {"field": "server_key"},
        status_code=409,
        error_code="MCP_SERVER_KEY_CONFLICT",
    )


def record_config(record: McpServerRecord) -> McpServerConfig:
    """ORM 行 → 领域配置值。"""
    return McpServerConfig(
        server_id=record.id,
        workspace_id=record.workspace_id,
        owner_user_id=record.owner_user_id,
        server_key=record.server_key,
        url=record.url,
        auth_type=McpAuthType(record.auth_type),
        approval_mode=ApprovalMode(record.approval_mode),
        tool_allowlist=tuple(record.tool_allowlist),
        tool_denylist=tuple(record.tool_denylist),
        call_timeout_seconds=record.call_timeout_seconds,
        config_rev=record.config_rev,
        is_enabled=record.is_enabled,
    )


def record_tools(record: McpServerRecord) -> tuple[McpToolSummary, ...]:
    return tuple(McpToolSummary.from_dict(item) for item in record.tools_snapshot)


def record_secret(record: McpServerSecretRecord | None) -> McpSecret | None:
    if record is None or not record.headers:
        return None
    return McpSecret.from_headers(record.headers)


@dataclass(frozen=True)
class TokenRefreshLease:
    """一次刷新持有的租约与要刷新的那份 token；写回、软删与释放都以 token 行、持有者和取租约时的版本为条件。"""

    token_id: UUID
    server_id: UUID
    user_id: UUID
    owner: str
    version: int
    token: McpOAuthToken = field(repr=False)


@dataclass(frozen=True)
class TokenRefreshClaim:
    """刷新第一段的结论，经工厂方法构造。

    - leased：已取得租约（lease），要刷新的 token 在租约里；
    - waiting：别人正在刷新（租约未过期，或 token 行正被别的事务锁着），调用方过一会儿重读；
    - settled：不必刷新，token 就是结果：库里已不是调用方手里那份（别处刷新过或重新授权），或为 None（没有有效 token）。
    """

    token: McpOAuthToken | None = None
    lease: TokenRefreshLease | None = None
    busy: bool = False

    @classmethod
    def settled(cls, token: McpOAuthToken | None) -> TokenRefreshClaim:
        return cls(token=token)

    @classmethod
    def waiting(cls) -> TokenRefreshClaim:
        return cls(busy=True)

    @classmethod
    def leased(cls, lease: TokenRefreshLease) -> TokenRefreshClaim:
        return cls(lease=lease)


def record_token(record: McpOAuthTokenRecord | None) -> McpOAuthToken | None:
    """token 行 → 领域值；payload 损坏（缺 access_token）按没有 token 处理。"""
    if record is None or not record.token.get("access_token"):
        return None
    return McpOAuthToken.from_payload(
        record.token,
        issuer=record.issuer,
        expires_at=record.expires_at,
        scope=record.scope,
    )


def _token_columns(token: McpOAuthToken) -> dict[str, Any]:
    """token 落库的各列：payload 进 token 列，过期时间、issuer、scope 另存一列。"""
    return {
        "token": token.payload(),
        "issuer": token.issuer,
        "expires_at": token.expires_at,
        "scope": token.scope,
    }


def _apply_token(record: McpOAuthTokenRecord, token: McpOAuthToken) -> None:
    for column, value in _token_columns(token).items():
        setattr(record, column, value)


def _view(
    record: McpServerRecord,
    *,
    writable: bool,
    header_names: Iterable[str] | None = None,
    oauth: McpOAuthAuthorization | None = None,
) -> McpServerView:
    return McpServerView(
        config=record_config(record),
        name=record.name,
        description=record.description,
        created_by=record.created_by,
        writable=writable,
        last_probe_at=record.last_probe_at,
        last_probe_error=record.last_probe_error,
        tools=record_tools(record),
        created_at=record.created_at,
        updated_at=record.updated_at,
        header_names=tuple(sorted(header_names)) if header_names is not None else None,
        oauth=oauth,
    )


class McpServerService:
    """MCP server 的增删改查与业务规则；持有调用方的异步数据库会话，不提交。"""

    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = McpServerRepository(db)

    # ---------- 访问规则 ----------

    async def _is_admin(self, workspace_id: UUID, actor_user_id: UUID) -> bool:
        """校验活跃成员身份，返回是否拥有共享管理权限。"""
        member = await WorkspaceService(self.db).require_active_membership(
            workspace_id,
            actor_user_id,
        )
        return await AuthorizationService(self.db).allows_member(
            workspace_id, member.id, Permission.MCP_MANAGE
        )

    @staticmethod
    def _visible(record: McpServerRecord, actor_user_id: UUID, *, is_admin: bool) -> bool:
        if record.owner_user_id is not None:
            return record.owner_user_id == actor_user_id
        return is_admin or record.is_enabled

    @staticmethod
    def _writable(record: McpServerRecord, actor_user_id: UUID, *, is_admin: bool) -> bool:
        if record.owner_user_id is not None:
            return record.owner_user_id == actor_user_id
        return is_admin

    async def _require_visible(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        *,
        for_update: bool = False,
    ) -> tuple[McpServerRecord, bool]:
        """取一个对当前用户可见的 server，返回 (记录, 是否管理员)；看不到一律 404。"""
        is_admin = await self._is_admin(workspace_id, actor_user_id)
        if for_update:
            record = await self.repo.get_for_update(workspace_id, server_id)
        else:
            record = await self.repo.get(workspace_id, server_id)
        if record is None or not self._visible(record, actor_user_id, is_admin=is_admin):
            raise _server_not_found()
        return record, is_admin

    async def _require_writable(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        *,
        lock: bool,
    ) -> McpServerRecord:
        """取一个可写的 server（lock 时加行锁）：看不到报 404，看得到但不能改（成员对共享 server）报 403。"""
        record, is_admin = await self._require_visible(
            workspace_id,
            actor_user_id,
            server_id,
            for_update=lock,
        )
        if not self._writable(record, actor_user_id, is_admin=is_admin):
            raise AgentException.message("只有工作区管理员可以修改共享 MCP server", status_code=403)
        return record

    # ---------- 读：列表与详情不读凭证表 ----------

    async def list_servers(
        self, workspace_id: UUID, actor_user_id: UUID, *, limit: int, offset: int
    ) -> tuple[tuple[McpServerView, ...], int]:
        """管理员看全部共享 server，成员只看已启用的，另加本人的私有 server；共享在前。"""
        is_admin = await self._is_admin(workspace_id, actor_user_id)
        records, total = await self.repo.list_visible(
            workspace_id,
            actor_user_id,
            include_disabled_shared=is_admin,
            limit=limit,
            offset=offset,
        )
        authorizations = await self._oauth_authorizations(records, actor_user_id)
        views = tuple(
            _view(
                record,
                writable=self._writable(record, actor_user_id, is_admin=is_admin),
                oauth=authorizations.get(record.id),
            )
            for record in records
        )
        return views, total

    async def get_server(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
    ) -> McpServerView:
        record, is_admin = await self._require_visible(workspace_id, actor_user_id, server_id)
        authorizations = await self._oauth_authorizations([record], actor_user_id)
        return _view(
            record,
            writable=self._writable(record, actor_user_id, is_admin=is_admin),
            oauth=authorizations.get(record.id),
        )

    async def _oauth_authorizations(
        self,
        records: Sequence[McpServerRecord],
        user_id: UUID,
    ) -> dict[UUID, McpOAuthAuthorization]:
        """当前用户在这些 OAuth server 上的授权状态；只读 token 表的状态字段，不回显 token。"""
        oauth_ids = [r.id for r in records if r.auth_type == McpAuthType.OAUTH.value]
        if not oauth_ids:
            return {}
        tokens = await self.repo.list_oauth_tokens(oauth_ids, user_id)
        now = datetime.now(UTC)
        return {
            server_id: oauth_authorization(record_token(tokens.get(server_id)), now)
            for server_id in oauth_ids
        }

    # ---------- 新建 ----------

    async def prepare_create(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        draft: McpServerDraft,
    ) -> None:
        """探测前的业务校验：共享 server 要共享管理权限；私有 server 要活跃成员且没超过每人上限；
        server_key 共享和私有一起算，已被占用时只说「已被占用」，不透露是谁。"""
        if draft.private:
            await WorkspaceService(self.db).require_active_membership(
                workspace_id,
                actor_user_id,
            )
            await self._require_private_quota(workspace_id, actor_user_id)
        else:
            await AuthorizationService(self.db).require(
                workspace_id, actor_user_id, Permission.MCP_MANAGE
            )
        if await self.repo.key_taken(workspace_id, draft.server_key):
            raise _key_taken(draft.server_key)

    async def _require_private_quota(self, workspace_id: UUID, owner_user_id: UUID) -> None:
        limit = settings.mcp_max_private_servers_per_user
        if await self.repo.count_private(workspace_id, owner_user_id) >= limit:
            raise AgentException.message(
                "私有 MCP server 数量已达上限",
                {"limit": limit},
                status_code=409,
            )

    async def create_server(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        draft: McpServerDraft,
        probe: McpProbeResult,
    ) -> McpServerView:
        """探测成功后写库，连同凭证与工具快照。

        探测可能耗时数十秒，所以这里重新核对角色；私有 server 的上限在按用户的咨询锁里重新核对，
        防止同一用户并发创建越过上限。server_key 的并发竞态由部分唯一索引兜底，转成 409。
        """
        if not probe.ok:
            raise AgentException.message("探测失败的 MCP server 不能写库", status_code=400)
        owner_user_id: UUID | None = None
        if draft.private:
            await WorkspaceService(self.db).require_active_membership(
                workspace_id,
                actor_user_id,
            )
            await self.repo.lock_private_quota(actor_user_id)
            await self._require_private_quota(workspace_id, actor_user_id)
            owner_user_id = actor_user_id
        else:
            await AuthorizationService(self.db).require(
                workspace_id, actor_user_id, Permission.MCP_MANAGE
            )
        record = McpServerRecord(
            workspace_id=workspace_id,
            owner_user_id=owner_user_id,
            server_key=draft.server_key,
            name=draft.name,
            description=draft.description,
            url=draft.url,
            auth_type=draft.auth_type.value,
            approval_mode=draft.approval_mode.value,
            tool_allowlist=list(draft.tool_allowlist),
            tool_denylist=list(draft.tool_denylist),
            call_timeout_seconds=draft.call_timeout_seconds,
            config_rev=1,
            is_enabled=draft.is_enabled,
            last_probe_at=datetime.now(UTC),
            last_probe_error=None,
            tools_snapshot=[tool.to_dict() for tool in probe.tools],
            created_by=actor_user_id,
        )
        try:
            record = await self.repo.add(record)
        except IntegrityError as exc:
            raise _key_taken(draft.server_key) from exc
        headers: dict[str, str] = draft.secret.as_dict() if draft.secret is not None else {}
        if headers:
            await self.repo.save(McpServerSecretRecord(server_id=record.id, headers=headers))
        logger.info(
            "MCP server 已创建，server_key=%s，私有=%s",
            record.server_key,
            draft.private,
            extra=self._log_context(record),
        )
        return _view(record, writable=True, header_names=headers)

    # ---------- 修改、删除与探测结果：写都先加行锁，同一 server 的写操作串行 ----------

    async def load_for_write(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
    ) -> McpWritableServer:
        """校验写权限并读出配置与凭证（读取操作，不加锁）：探测在事务之外，写回时加锁并按 config_rev 核对。"""
        record = await self._require_writable(workspace_id, actor_user_id, server_id, lock=False)
        secret_record = await self.repo.get_secret(record.id)
        secret = record_secret(secret_record)
        header_names = secret.as_dict().keys() if secret is not None else ()
        return McpWritableServer(
            view=_view(record, writable=True, header_names=header_names),
            secret=secret,
        )

    async def apply_update(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        update: McpServerUpdate,
        probe: McpProbeResult | None,
    ) -> McpServerView:
        """按更新计划写库：配置版本与计划所依据的不符说明期间被改过，报 409 不覆盖；
        带探测结果时同时刷新快照与探测时间。"""
        record = await self._require_writable(workspace_id, actor_user_id, server_id, lock=True)
        if record.config_rev != update.base_rev:
            raise AgentException.message(
                "MCP server 配置已被修改，请刷新后重试",
                status_code=409,
            )
        config = update.config
        # 地址或认证方式变了，旧 token 的受众（resource）已不是这个 server，全部作废，用户重新授权。
        drop_tokens = record.url != config.url or record.auth_type != config.auth_type.value
        record.name = update.name
        record.description = update.description
        record.url = config.url
        record.auth_type = config.auth_type.value
        record.approval_mode = config.approval_mode.value
        record.tool_allowlist = list(config.tool_allowlist)
        record.tool_denylist = list(config.tool_denylist)
        record.call_timeout_seconds = (
            int(config.call_timeout_seconds) if config.call_timeout_seconds is not None else None
        )
        record.is_enabled = config.is_enabled
        record.config_rev = config.config_rev
        if probe is not None:
            self._apply_probe(record, probe)
        await self.repo.save(record)
        if drop_tokens:
            await self.repo.soft_delete_oauth_tokens(record.id)
        headers = await self._replace_secret(record.id, update)
        logger.info(
            "MCP server 已修改，server_key=%s，config_rev=%s",
            record.server_key,
            record.config_rev,
            extra=self._log_context(record),
        )
        return _view(record, writable=True, header_names=headers)

    async def _replace_secret(self, server_id: UUID, update: McpServerUpdate) -> list[str]:
        """凭证有变化时软删旧行再写新行，返回更新后的请求头名称；没变化时原样保留。"""
        headers = update.secret.as_dict() if update.secret is not None else {}
        if not update.secret_changed:
            return list(headers)
        await self.repo.soft_delete_secrets(server_id)
        if headers:
            await self.repo.save(McpServerSecretRecord(server_id=server_id, headers=headers))
        return list(headers)

    async def delete_server(self, workspace_id: UUID, actor_user_id: UUID, server_id: UUID) -> None:
        """软删 server 与它的凭证（含 OAuth 注册与全部用户的 token），并经 agent 域解除全部 Agent 绑定，同一事务。"""
        # 局部导入打破导入环：agent.service 在模块级导入本模块（绑定时校验 server）。
        from agent.service import AgentDefinitionService

        record = await self._require_writable(workspace_id, actor_user_id, server_id, lock=True)
        await self.repo.soft_delete_secrets(record.id)
        await self.repo.soft_delete_oauth_tokens(record.id)
        await self.repo.soft_delete_oauth_clients(record.id)
        await self.repo.soft_delete(record)
        await AgentDefinitionService(self.db).unbind_mcp_server(record.id)
        logger.info(
            "MCP server 已删除，server_key=%s",
            record.server_key,
            extra=self._log_context(record),
        )

    async def record_probe(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
        probe: McpProbeResult,
        base_rev: int,
    ) -> McpServerView:
        """记下一次探测的时间与结果；成功时用新清单替换快照，失败时保留旧快照。不改 config_rev。

        base_rev 是探测所用配置的版本：探测在事务之外，期间配置被改过时报 409，旧配置的清单不记到新配置上。
        """
        record = await self._require_writable(workspace_id, actor_user_id, server_id, lock=True)
        if record.config_rev != base_rev:
            raise AgentException.message(
                "MCP server 配置已被修改，请刷新后重试",
                status_code=409,
            )
        self._apply_probe(record, probe)
        await self.repo.save(record)
        return _view(record, writable=True)

    @staticmethod
    def _apply_probe(record: McpServerRecord, probe: McpProbeResult) -> None:
        record.last_probe_at = datetime.now(UTC)
        if probe.ok:
            record.last_probe_error = None
            # OAuth server 的探测不带 token、不拉清单，快照留给授权成功与回合解析回写。
            if probe.tools_listed:
                record.tools_snapshot = [tool.to_dict() for tool in probe.tools]
        else:
            record.last_probe_error = probe.error

    @staticmethod
    def _log_context(record: McpServerRecord) -> dict[str, UUID | str]:
        return {
            "workspace_id": record.workspace_id,
            "mcp_server_id": record.id,
            "mcp_server_key": record.server_key,
        }

    # ---------- 给回合与别的域用的查询 ----------

    async def list_usable(self, workspace_id: UUID, user_id: UUID) -> list[McpServerEntry]:
        """回合可用的 server 配置与凭证：已启用的共享 server，加上 user_id 本人已启用的私有 server。

        McpServerSource 的数据来源；身份由运行时从可信回合身份给出，这里不再校验成员资格。
        OAuth server 附带 user_id 本人的 token（没有授权时为 None）。
        """
        records = await self.repo.list_enabled_usable(workspace_id, user_id)
        secrets = await self.repo.list_secrets([record.id for record in records])
        oauth_ids = [r.id for r in records if r.auth_type == McpAuthType.OAUTH.value]
        tokens = await self.repo.list_oauth_tokens(oauth_ids, user_id)
        return [
            McpServerEntry(
                config=record_config(record),
                secret=record_secret(secrets.get(record.id)),
                oauth_token=record_token(tokens.get(record.id)),
            )
            for record in records
        ]

    async def require_usable(
        self,
        workspace_id: UUID,
        server_ids: Sequence[UUID],
        *,
        actor_user_id: UUID,
    ) -> dict[UUID, str]:
        """校验这些 server 都能绑定到 Agent，返回 server_id → server_key。

        - 查不到（别的工作区、已删除）报 404；别人的私有 server 同样 404，不泄露它的存在；
        - 本人的私有 server 报 400：Agent 是工作区共享资源，别的成员用它时并没有这个 server；
        - 停用的共享 server 报 409。
        调用方（agent 域）已校验过写权限，这里只按 actor_user_id 判断私有 server 是不是本人的。
        """
        normalized = list(dict.fromkeys(server_ids))
        records = {
            record.id: record for record in await self.repo.list_by_ids(workspace_id, normalized)
        }
        missing = [
            server_id
            for server_id in normalized
            if server_id not in records
            or records[server_id].owner_user_id not in (None, actor_user_id)
        ]
        if missing:
            raise AgentException.message(
                "MCP server 不存在",
                {"server_ids": missing},
                status_code=404,
            )
        private = [
            server_id for server_id in normalized if records[server_id].owner_user_id is not None
        ]
        if private:
            raise AgentException.message(
                "私有 MCP server 不能绑定到 Agent，只能绑定工作区共享的 server",
                {"server_ids": private},
                status_code=400,
            )
        disabled = [server_id for server_id in normalized if not records[server_id].is_enabled]
        if disabled:
            raise AgentException.message(
                "MCP server 已停用，不能绑定",
                {"server_ids": disabled},
                status_code=409,
            )
        return {server_id: records[server_id].server_key for server_id in normalized}

    async def enabled_shared_keys(
        self,
        workspace_id: UUID,
        server_ids: Sequence[UUID],
    ) -> dict[UUID, str]:
        """这些 server 里仍可用（本工作区、未删除、已启用的共享 server）的 server_id → server_key。

        给 Agent 的运行配置用：不可用的直接略过、不报错，停用的 server 重新启用后绑定随之恢复。
        """
        records = await self.repo.list_by_ids(workspace_id, list(dict.fromkeys(server_ids)))
        return {
            record.id: record.server_key
            for record in records
            if record.owner_user_id is None and record.is_enabled
        }

    async def is_known_shared_tool(self, workspace_id: UUID, tool_name: str) -> bool:
        """权限规则的工具名校验（9.1 节）：工具名是否属于本工作区某个共享 server。

        - 有快照的 server：按快照里的原名算出模型名，精确匹配；
        - 快照为空的 OAuth server（拿不到清单）：只要 server_key 对得上，即按 mcp__{key}__ 前缀匹配；
        - 私有 server 不参与：管理员看不到它们，校验结果也不能泄露它们的存在。
        停用的共享 server 仍算已知：规则可以先配好，启用后生效。
        """
        server_key = server_key_of(tool_name)
        if server_key is None:
            return False
        record = await self.repo.get_shared_by_key(workspace_id, server_key)
        if record is None:
            return False
        tools = record_tools(record)
        if not tools:
            return record.auth_type == McpAuthType.OAUTH.value
        naming = model_tool_names(record.server_key, [tool.name for tool in tools])
        return tool_name in naming.names.values()

    # ---------- OAuth：管理入口（经请求的网关）----------

    async def require_oauth_server(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
    ) -> McpServerConfig:
        """当前用户能对它发起授权的 OAuth server。

        看不到（别人的私有 server、别的工作区、已删除、成员眼里停用的共享 server）一律 404，
        私有 server 因此只有 owner 本人能授权；管理员眼里停用的共享 server 409；不是 OAuth server 400。
        """
        record = await self._require_oauth_record(workspace_id, actor_user_id, server_id)
        return record_config(record)

    async def save_oauth_token(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        grant: McpOAuthGrant,
    ) -> McpServerView:
        """授权完成后写入或替换当前用户的 token（软删旧行再插新行），返回带授权状态的视图。

        授权期间 server 被删、停用或改了地址与认证（config_rev 变化）时拒绝写入：新 token 的受众可能已不是它。
        不给 server 行加锁：同一用户并发写 token 由部分唯一索引兜底，转成 409。
        """
        record = await self._require_oauth_record(workspace_id, actor_user_id, grant.server_id)
        if record.config_rev != grant.config_rev:
            raise AgentException.message(
                "授权期间 MCP server 配置已被修改，请重新发起授权",
                status_code=409,
            )
        await self.repo.soft_delete_oauth_tokens(record.id, actor_user_id)
        row = McpOAuthTokenRecord(server_id=record.id, user_id=actor_user_id)
        _apply_token(row, grant.token)
        try:
            await self.repo.save(row)
        except IntegrityError as exc:
            raise AgentException.message(
                "授权正在由另一个请求保存，请刷新后查看",
                status_code=409,
            ) from exc
        logger.info(
            "MCP OAuth 授权已保存，server_key=%s，user_id=%s",
            record.server_key,
            actor_user_id,
            extra={**self._log_context(record), "user_id": actor_user_id},
        )
        authorization = oauth_authorization(grant.token, datetime.now(UTC))
        is_admin = await self._is_admin(workspace_id, actor_user_id)
        return _view(
            record,
            writable=self._writable(record, actor_user_id, is_admin=is_admin),
            oauth=authorization,
        )

    async def _require_oauth_record(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
    ) -> McpServerRecord:
        record, _ = await self._require_visible(workspace_id, actor_user_id, server_id)
        if record.auth_type != McpAuthType.OAUTH.value:
            raise AgentException.message("该 MCP server 不使用 OAuth 认证", status_code=400)
        if not record.is_enabled:
            raise AgentException.message("MCP server 已停用，不能授权", status_code=409)
        return record

    async def revoke_oauth_token(
        self,
        workspace_id: UUID,
        actor_user_id: UUID,
        server_id: UUID,
    ) -> bool:
        """撤销自己的授权：软删自己的 token，之后可以重新授权。看不到的 server 404；停用的也能撤销。"""
        record, _ = await self._require_visible(workspace_id, actor_user_id, server_id)
        if record.auth_type != McpAuthType.OAUTH.value:
            raise AgentException.message("该 MCP server 不使用 OAuth 认证", status_code=400)
        revoked = await self.repo.soft_delete_oauth_tokens(record.id, actor_user_id) > 0
        logger.info(
            "MCP OAuth 授权已撤销，server_key=%s，user_id=%s，有效 token=%s",
            record.server_key,
            actor_user_id,
            revoked,
            extra={**self._log_context(record), "user_id": actor_user_id},
        )
        return revoked

    # ---------- OAuth：给适配器用（经 McpOAuthCatalog 的数据库事务调用，身份来自可信回合）----------

    async def get_oauth_client(self, server_id: UUID) -> McpOAuthClient | None:
        row = await self.repo.get_oauth_client(server_id)
        if row is None or not row.client_info.get("client_id"):
            return None
        return McpOAuthClient(
            client_id=str(row.client_info["client_id"]),
            issuer=row.issuer,
            info=dict(row.client_info),
        )

    async def save_oauth_client(self, server_id: UUID, client: McpOAuthClient) -> None:
        """写入或替换客户端注册：软删旧行再插新行，有效行始终只有一行。"""
        await self.repo.soft_delete_oauth_clients(server_id)
        await self.repo.save(
            McpOAuthClientRecord(
                server_id=server_id,
                issuer=client.issuer,
                client_info=dict(client.info),
            ),
        )
        logger.info(
            "MCP OAuth 客户端注册已保存，server_id=%s，issuer=%s",
            server_id,
            client.issuer,
            extra={"mcp_server_id": server_id},
        )

    async def get_oauth_token(self, server_id: UUID, user_id: UUID) -> McpOAuthToken | None:
        return record_token(await self.repo.get_oauth_token(server_id, user_id))

    async def claim_token_refresh(
        self,
        server_id: UUID,
        user_id: UUID,
        stale_access_token: str,
        owner: str,
        lease_seconds: float,
    ) -> TokenRefreshClaim:
        """刷新第一段：读当前 token，库里仍是调用方手里那份才 CAS 取刷新租约（§12.1 第 2 步）。

        token 行正被别的事务锁着（别人在取租约、写回、撤销）不等锁，按「别人在刷」返回：
        刷新路径因此不会被调用方自己的事务挡住，等待由调用方按上限轮询。
        """
        row = await self.repo.lock_oauth_token_skip_locked(server_id, user_id)
        if row is None:
            current = record_token(await self.repo.get_oauth_token(server_id, user_id))
            if current is None or current.access_token != stale_access_token:
                return TokenRefreshClaim.settled(current)
            return TokenRefreshClaim.waiting()
        current = record_token(row)
        if current is None or current.access_token != stale_access_token:
            return TokenRefreshClaim.settled(current)
        previous = row.refresh_lease_owner
        if not await self.repo.acquire_refresh_lease(row.id, row.version, owner, lease_seconds):
            return TokenRefreshClaim.waiting()
        if previous is not None and previous != owner:
            logger.warning(
                "MCP OAuth 刷新租约已过期，由本进程接手，server_id=%s，user_id=%s，原持有者=%s",
                server_id,
                user_id,
                previous,
                extra={"mcp_server_id": server_id, "user_id": user_id},
            )
        lease = TokenRefreshLease(
            token_id=row.id,
            server_id=server_id,
            user_id=user_id,
            owner=owner,
            version=row.version,
            token=current,
        )
        return TokenRefreshClaim.leased(lease)

    async def finish_token_refresh(
        self,
        lease: TokenRefreshLease,
        refreshed: McpOAuthToken | None,
    ) -> bool:
        """刷新第三段：仍持租约、版本未变、未被软删时写回，版本加一并清租约；返回是否写入（§12.1 第 4 步）。

        refreshed 为 None 表示授权服务器明确拒绝（或没有 refresh_token），同条件软删（标记失效）。
        落空（租约被接手、token 已被更新或撤销）不写任何东西，由调用方丢弃本次结果、重读。
        """
        context = {"mcp_server_id": lease.server_id, "user_id": lease.user_id}
        if refreshed is not None:
            written = await self.repo.write_refreshed_token(
                lease.token_id,
                lease.owner,
                lease.version,
                _token_columns(refreshed),
            )
        else:
            written = await self.repo.soft_delete_leased_token(lease.token_id, lease.owner, lease.version)
            if written:
                logger.info(
                    "MCP OAuth 刷新被授权服务器拒绝，token 已标记失效，server_id=%s，user_id=%s",
                    lease.server_id,
                    lease.user_id,
                    extra=context,
                )
        if not written:
            logger.info(
                "MCP OAuth 刷新写回落空（租约被接手或 token 已变），丢弃本次结果，server_id=%s，user_id=%s",
                lease.server_id,
                lease.user_id,
                extra=context,
            )
        return written

    async def release_token_refresh(self, lease: TokenRefreshLease) -> bool:
        """刷新没有结果（网络错误、超时、取消）时放手：只清自己的租约、不动 token，等待者随即可以接手。"""
        return await self.repo.release_refresh_lease(lease.token_id, lease.owner)

    async def invalidate_oauth_token(
        self,
        server_id: UUID,
        user_id: UUID,
        access_token: str,
    ) -> bool:
        """把 token 标记为失效（软删），返回是否软删了。

        条件写：库里仍是这个 access_token、且没有未过期的刷新租约时才软删。别的实例刚刷新出的新 token 不受影响；
        正在刷新的那一份交给刷新者处理（写回新 token，或被拒绝时由它软删）。
        """
        invalidated = await self.repo.soft_delete_token_unless_refreshing(
            server_id,
            user_id,
            access_token,
        )
        if invalidated:
            logger.info(
                "MCP OAuth token 已标记失效，server_id=%s，user_id=%s",
                server_id,
                user_id,
                extra={"mcp_server_id": server_id, "user_id": user_id},
            )
        return invalidated

    async def record_tools_snapshot(
        self,
        server_id: UUID,
        config_rev: int,
        tools: Sequence[McpToolSummary],
    ) -> bool:
        """OAuth server 的快照回写（第 7 节）：只有工具元数据，不含用户数据。

        配置版本已变（清单可能来自旧地址）或清单与快照一致时不写；返回是否写入。
        """
        # 管理员正在改这个 server（持有行锁）时跳过，不排队：快照下次解析成功时还会回写。
        record = await self.repo.get_by_id_for_update(server_id, skip_locked=True)
        if record is None or record.auth_type != McpAuthType.OAUTH.value:
            return False
        if record.config_rev != config_rev:
            return False
        snapshot = [tool.to_dict() for tool in sorted(tools, key=lambda tool: tool.name)]
        if record.tools_snapshot == snapshot:
            return False
        record.tools_snapshot = snapshot
        await self.repo.save(record)
        logger.info(
            "MCP OAuth server 工具快照已回写，server_key=%s，工具数=%s",
            record.server_key,
            len(snapshot),
            extra=self._log_context(record),
        )
        return True


# ---------- 数据库操作：mcp_server/actions.py 的 McpOAuthCatalog 经不属于任何执行的事务执行（§5、§12.1）----------
# 写入操作直接返回值：OAuth 存储不属于任何执行，产生不了事件与唤醒提示。


async def read_oauth_client(db: AsyncSession, server_id: UUID) -> McpOAuthClient | None:
    return await McpServerService(db).get_oauth_client(server_id)


async def write_oauth_client(db: AsyncSession, server_id: UUID, client: McpOAuthClient) -> None:
    """保存客户端注册；还没有有效注册时并发发起授权都会插入，后到者撞 OAUTH_CLIENT_INDEX 返回 409。"""
    conflict = AgentException.message(
        "该 MCP server 的 OAuth 客户端正由另一个授权请求注册，请稍后重新发起授权",
        {"server_id": server_id},
        status_code=409,
    )
    with unique_conflicts({OAUTH_CLIENT_INDEX: conflict}):
        await McpServerService(db).save_oauth_client(server_id, client)


async def read_oauth_token(
    db: AsyncSession,
    server_id: UUID,
    user_id: UUID,
) -> McpOAuthToken | None:
    return await McpServerService(db).get_oauth_token(server_id, user_id)


async def claim_oauth_refresh(
    db: AsyncSession,
    server_id: UUID,
    user_id: UUID,
    stale_access_token: str,
    owner: str,
    lease_seconds: float,
) -> TokenRefreshClaim:
    return await McpServerService(db).claim_token_refresh(
        server_id,
        user_id,
        stale_access_token,
        owner,
        lease_seconds,
    )


async def finish_oauth_refresh(
    db: AsyncSession,
    lease: TokenRefreshLease,
    refreshed: McpOAuthToken | None,
) -> bool:
    return await McpServerService(db).finish_token_refresh(lease, refreshed)


async def release_oauth_refresh(db: AsyncSession, lease: TokenRefreshLease) -> bool:
    return await McpServerService(db).release_token_refresh(lease)


async def expire_oauth_token(
    db: AsyncSession,
    server_id: UUID,
    user_id: UUID,
    access_token: str,
) -> bool:
    return await McpServerService(db).invalidate_oauth_token(server_id, user_id, access_token)


async def write_tools_snapshot(
    db: AsyncSession,
    server_id: UUID,
    config_rev: int,
    tools: Sequence[McpToolSummary],
) -> bool:
    return await McpServerService(db).record_tools_snapshot(server_id, config_rev, tools)



# ---------- MCP 管理接口与回合的 server 来源操作 ----------
# 探测、授权等网络动作在应用层执行，使用读取结果完成外部调用，再按 config_rev 条件写回。


async def list_usable_servers(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> list[McpServerEntry]:
    """回合可用的 server 配置与凭证（McpServerSource 的读取操作）。"""
    return await McpServerService(db).list_usable(workspace_id, user_id)


async def list_visible_servers(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    *,
    limit: int,
    offset: int,
) -> tuple[tuple[McpServerView, ...], int]:
    return await McpServerService(db).list_servers(
        workspace_id, actor_user_id, limit=limit, offset=offset
    )


async def read_server(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
) -> McpServerView:
    return await McpServerService(db).get_server(workspace_id, actor_user_id, server_id)


async def check_create(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    draft: McpServerDraft,
) -> None:
    """探测前的业务校验（读取操作）；写回时 create_server 再校验一次。"""
    await McpServerService(db).prepare_create(workspace_id, actor_user_id, draft)


async def create_server(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    draft: McpServerDraft,
    probe: McpProbeResult,
) -> McpServerView:
    return await McpServerService(db).create_server(workspace_id, actor_user_id, draft, probe)


async def load_server_for_write(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
) -> McpWritableServer:
    return await McpServerService(db).load_for_write(workspace_id, actor_user_id, server_id)


async def apply_server_update(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    server_id: UUID,
    update: McpServerUpdate,
    probe: McpProbeResult | None,
) -> McpServerView:
    """条件写回：配置版本仍是计划所依据的 base_rev 才写。"""
    return await McpServerService(db).apply_update(workspace_id, actor_user_id, server_id, update, probe)


async def delete_server(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    server_id: UUID,
) -> None:
    await McpServerService(db).delete_server(workspace_id, actor_user_id, server_id)


async def record_server_probe(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    server_id: UUID,
    probe: McpProbeResult,
    base_rev: int,
) -> McpServerView:
    """条件写回：配置版本仍是探测所用的 base_rev 才记。"""
    return await McpServerService(db).record_probe(
        workspace_id, actor_user_id, server_id, probe, base_rev
    )


async def read_oauth_server(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, server_id: UUID
) -> McpServerConfig:
    return await McpServerService(db).require_oauth_server(workspace_id, actor_user_id, server_id)


async def save_oauth_grant(
    db: AsyncSession, workspace_id: UUID, actor_user_id: UUID, grant: McpOAuthGrant
) -> McpServerView:
    """条件写回：授权期间配置版本没变才写 token。"""
    return await McpServerService(db).save_oauth_token(workspace_id, actor_user_id, grant)


async def revoke_oauth_grant(
    db: AsyncSession,
    workspace_id: UUID,
    actor_user_id: UUID,
    server_id: UUID,
) -> bool:
    return await McpServerService(db).revoke_oauth_token(workspace_id, actor_user_id, server_id)
