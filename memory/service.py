import base64
import binascii
import hashlib
import hmac
import json
import logging
import re
import secrets
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from core.config import settings
from core.errors import AgentException
from memory.models import (
    MemoryItemRecord,
    MemoryRevisionRecord,
    MemorySourceRecord,
    MemorySpaceRecord,
)
from memory.repository import (
    MemoryCatalogSnapshot,
    MemoryExportBundle,
    MemoryPhysicalDeleteCounts,
    MemoryRepository,
)
from memory.schemas import (
    MemoryCreateRequest,
    MemoryDeleteResponse,
    MemoryDetailResponse,
    MemoryExportContextResponse,
    MemoryExportItemResponse,
    MemoryExportJobResponse,
    MemoryExportResponse,
    MemoryExportRevisionResponse,
    MemoryExportSourceResponse,
    MemoryExportSpaceResponse,
    MemoryItemSummaryResponse,
    MemoryListResponse,
    MemoryPurgeConfirmationResponse,
    MemoryPurgeResponse,
    MemoryRevisionResponse,
    MemorySearchRequest,
    MemorySearchResponse,
    MemorySourceResponse,
    MemoryUpdateRequest,
)
from memory.scope import UNASSIGNED_SCOPE, USER_SCOPE, MemoryScope
from workspace.schemas import WorkspaceMemorySettings
from workspace.service import WorkspaceService

logger = logging.getLogger(__name__)

MEMORY_BODY_MAX_BYTES = 16 * 1024
MEMORY_CATALOG_MAX_BYTES = 25 * 1024
MEMORY_CATALOG_MAX_ITEMS = 200
MEMORY_TYPES = frozenset({"user", "feedback", "project", "reference"})
_MEMORY_KEY_PATTERN = re.compile(r"^[a-z0-9]+(?:[-_][a-z0-9]+)*$")
_PURGE_CONFIRMATION_TTL_SECONDS = 5 * 60
_PURGE_TOKEN_VERSION = 1


async def read_memory_policy(
    db: AsyncSession, workspace_id: UUID, *, lock: bool = False,
) -> WorkspaceMemorySettings | None:
    """工作区已停用或策略损坏时，跳过自动记忆处理，不影响主对话。"""
    policies = await WorkspaceService(db).get_memory_settings_by_ids({workspace_id}, lock=lock)
    return policies.get(workspace_id)


@dataclass(frozen=True)
class MemoryPage:
    """Memory 分页查询结果。"""

    items: tuple[MemoryItemRecord, ...]
    total: int
    limit: int
    offset: int


@dataclass(frozen=True)
class MemoryDetail:
    """Memory 详情及其审计信息。"""

    item: MemoryItemRecord
    catalog_version: int
    revisions: tuple[MemoryRevisionRecord, ...]
    sources: tuple[MemorySourceRecord, ...]


@dataclass(frozen=True)
class MemoryDeleteResult:
    """Memory 软删除结果。"""

    memory_id: UUID
    version: int
    catalog_version: int


@dataclass(frozen=True)
class RenderedMemoryCatalog:
    """从数据库投影确定性生成的 Catalog。"""

    snapshot: MemoryCatalogSnapshot
    content: str
    byte_count: int

    @classmethod
    def render(cls, snapshot: MemoryCatalogSnapshot) -> RenderedMemoryCatalog:
        """写入预检和召回共用相同的目录格式，版本号和行间换行都计入字节数。"""
        lines: list[str] = []
        for entry in snapshot.entries:
            description = entry.description.replace("\r", " ").replace("\n", " ")
            lines.append(
                f"- [{entry.memory_key}](memory:{entry.id}@{entry.version}) - {description}"
            )
        content = "\n".join(lines)
        return cls(snapshot, content, len(content.encode("utf-8")))

    @property
    def over_budget(self) -> bool:
        return (
            len(self.snapshot.entries) > MEMORY_CATALOG_MAX_ITEMS
            or self.byte_count > MEMORY_CATALOG_MAX_BYTES
        )


@dataclass(frozen=True)
class MemoryExportResult:
    """直接从 PostgreSQL 生成的结构化数据导出。"""

    exported_at: datetime
    bundle: MemoryExportBundle


@dataclass(frozen=True)
class MemoryPurgeConfirmation:
    """绑定租户、Space 和 Catalog 版本的短时确认。"""

    confirmation_token: str
    expected_catalog_version: int
    expires_at: datetime


class MemoryService:
    def __init__(self, db: AsyncSession):
        self.repo = MemoryRepository(db)

    async def list_memories(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        status: str | None,
        memory_type: str | None,
        limit: int,
        offset: int,
    ) -> MemoryPage:
        """分页列出当前用户在工作区内的 Memory。"""
        items, total = await self.repo.list_items(
            workspace_id,
            user_id,
            status=status,
            memory_type=memory_type,
            limit=limit,
            offset=offset,
        )
        return MemoryPage(tuple(items), total, limit, offset)

    async def search_memories(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        query: str,
        memory_type: str | None,
        limit: int,
    ) -> tuple[MemoryItemRecord, ...]:
        """搜索当前 Space 的 active Memory。"""
        items = await self.repo.search_items(
            workspace_id,
            user_id,
            query=query,
            memory_type=memory_type,
            limit=limit,
        )
        return tuple(items)

    async def get_memory(
        self,
        workspace_id: UUID,
        user_id: UUID,
        memory_id: UUID,
    ) -> MemoryDetail:
        """读取 Memory 正文、修订和来源。"""
        item = await self.repo.get_item(workspace_id, user_id, memory_id)
        if item is None:
            raise AgentException.message("Memory 不存在", status_code=404)
        return await self._build_detail(workspace_id, user_id, item)

    async def create_memory(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        memory_key: str,
        memory_type: str,
        name: str,
        description: str,
        body: str,
    ) -> MemoryDetail:
        """显式创建 Memory，并在同一事务写入 Revision、Source 和 Catalog 版本。"""
        self._validate_memory(memory_key, memory_type, name, description, body)

        # 先锁住 Space，后面的 key 查重和数量检查才不会被并发创建绕过。
        space = await self.repo.get_or_create_space_for_update(workspace_id, user_id)
        # 管理接口没有轮次绑定，只有明确的个人偏好可跨会话使用。
        scope = USER_SCOPE if memory_type == "user" else UNASSIGNED_SCOPE
        existing = await self.repo.get_active_item_by_key(
            workspace_id, user_id, memory_key, scope=scope,
        )
        if existing is not None:
            raise AgentException.message(
                "memory_key 已存在",
                {"memory_key": memory_key},
                status_code=409,
            )
        active_count = await self.repo.count_active_items(workspace_id, user_id, space.id)
        if active_count >= MEMORY_CATALOG_MAX_ITEMS:
            raise AgentException.message(
                f"active Memory 数量不能超过 {MEMORY_CATALOG_MAX_ITEMS} 条",
                status_code=409,
            )

        item = await self.repo.create_item(
            workspace_id,
            user_id,
            space=space,
            scope=scope,
            memory_key=memory_key,
            memory_type=memory_type,
            name=name,
            description=description,
            body=body,
            source_kind="explicit",
        )
        revision = await self.repo.create_revision(
            workspace_id,
            user_id,
            space,
            item,
            actor_type="user",
            actor_id=str(user_id),
        )
        source = await self.repo.create_source(
            workspace_id,
            user_id,
            space=space,
            item=item,
            revision=revision,
            source_kind="explicit",
        )
        # 写入后按新状态重新渲染 Catalog 校验预算；超限时抛错，整个写入操作回滚。
        await self._validate_current_catalog(workspace_id, user_id)
        catalog_version = await self.repo.increment_catalog_version(workspace_id, user_id, space)
        return MemoryDetail(item, catalog_version, (revision,), (source,))

    async def update_memory(
        self,
        workspace_id: UUID,
        user_id: UUID,
        memory_id: UUID,
        *,
        expected_version: int,
        memory_type: str | None = None,
        name: str | None = None,
        description: str | None = None,
        body: str | None = None,
    ) -> MemoryDetail:
        """按乐观锁版本更新 Memory；无有效变化时不产生新修订。"""
        space, item = await self._get_locked_space_and_item(
            workspace_id,
            user_id,
            memory_id,
        )
        self._validate_expected_version(item, expected_version)

        # 参数为 None 表示该字段不修改，沿用当前值。
        next_memory_type = memory_type if memory_type is not None else item.memory_type
        next_name = name if name is not None else item.name
        next_description = description if description is not None else item.description
        next_body = body if body is not None else item.body
        self._validate_memory(
            item.memory_key,
            next_memory_type,
            next_name,
            next_description,
            next_body,
        )
        if (
            next_memory_type == item.memory_type
            and next_name == item.name
            and next_description == item.description
            and next_body == item.body
        ):
            return await self._build_detail(workspace_id, user_id, item, space=space)

        # 只有用户在管理接口显式改分类才会改变共享边界，后台整理不得提升范围。
        if (item.memory_type == "user") != (next_memory_type == "user"):
            scope = USER_SCOPE if next_memory_type == "user" else UNASSIGNED_SCOPE
            existing = await self.repo.get_active_item_by_key(
                workspace_id, user_id, item.memory_key, scope=scope,
            )
            if existing is not None and existing.id != item.id:
                raise AgentException.message("目标范围已有同名记忆", status_code=409)
            item.scope_kind = scope.kind
            item.scope_id = scope.target_id
        item = await self.repo.update_item(
            workspace_id,
            user_id,
            space,
            item,
            memory_type=next_memory_type,
            name=next_name,
            description=next_description,
            body=next_body,
        )
        revision = await self.repo.create_revision(
            workspace_id,
            user_id,
            space,
            item,
            actor_type="user",
            actor_id=str(user_id),
        )
        await self.repo.create_source(
            workspace_id,
            user_id,
            space=space,
            item=item,
            revision=revision,
            source_kind="explicit",
        )
        await self._validate_current_catalog(workspace_id, user_id)
        catalog_version = await self.repo.increment_catalog_version(workspace_id, user_id, space)
        revisions = await self.repo.list_revisions(workspace_id, user_id, item.id)
        sources = await self.repo.list_sources(workspace_id, user_id, item.id)
        return MemoryDetail(item, catalog_version, tuple(revisions), tuple(sources))

    async def delete_memory(
        self,
        workspace_id: UUID,
        user_id: UUID,
        memory_id: UUID,
        *,
        expected_version: int,
    ) -> MemoryDeleteResult:
        """按乐观锁版本软删除 Memory，并保留删除修订和来源。"""
        space, item = await self._get_locked_space_and_item(
            workspace_id,
            user_id,
            memory_id,
        )
        self._validate_expected_version(item, expected_version)
        await self.repo.soft_delete_item(workspace_id, user_id, space, item)
        revision = await self.repo.create_revision(
            workspace_id,
            user_id,
            space,
            item,
            actor_type="user",
            actor_id=str(user_id),
        )
        await self.repo.create_source(
            workspace_id,
            user_id,
            space=space,
            item=item,
            revision=revision,
            source_kind="explicit",
        )
        # 删除只会缩小目录，允许分批清理已超限的历史数据。
        catalog_version = await self.repo.increment_catalog_version(workspace_id, user_id, space)
        return MemoryDeleteResult(item.id, item.version, catalog_version)

    async def get_rendered_catalog(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        local_scope: MemoryScope,
    ) -> RenderedMemoryCatalog:
        """仅供召回读取本轮可见的目录，历史超限时按完整条目裁剪。"""
        if local_scope is None:
            raise ValueError("记忆召回必须指定范围")
        snapshot = await self.repo.get_catalog_snapshot(
            workspace_id, user_id, limit=MEMORY_CATALOG_MAX_ITEMS + 1, local_scope=local_scope,
        )
        catalog = RenderedMemoryCatalog.render(snapshot)
        if not catalog.over_budget:
            return catalog

        used_bytes = 0
        count = 0
        for line in catalog.content.split("\n"):
            size = len(line.encode("utf-8")) + (1 if count else 0)
            if count >= MEMORY_CATALOG_MAX_ITEMS or used_bytes + size > MEMORY_CATALOG_MAX_BYTES:
                break
            used_bytes += size
            count += 1
        logger.warning(
            "历史记忆目录超限，本轮仅召回预算内的完整条目",
            extra={
                "space_id": str(snapshot.space_id),
                "catalog_version": snapshot.catalog_version,
                "catalog_bytes": catalog.byte_count,
                "included_count": count,
            },
        )
        return RenderedMemoryCatalog.render(replace(snapshot, entries=snapshot.entries[:count]))

    async def read_full_catalog(self, workspace_id: UUID, user_id: UUID) -> RenderedMemoryCatalog:
        """读取写入校验用的目录，多读一条以识别数量超限。"""
        snapshot = await self.repo.get_catalog_snapshot(
            workspace_id,
            user_id,
            limit=MEMORY_CATALOG_MAX_ITEMS + 1,
            local_scope=None,
        )
        return RenderedMemoryCatalog.render(snapshot)

    async def export_memories(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> MemoryExportResult:
        """导出由多条查询拼成：调用方须在 REPEATABLE READ 快照里执行（经网关的读取操作 export_memories），
        各查询读到同一时点的一致状态，不会拼出跨 Catalog 版本的视图。"""
        space = await self.repo.get_space(workspace_id, user_id)
        bundle = await self.repo.get_export_bundle(
            workspace_id,
            user_id,
            space=space,
        )
        return MemoryExportResult(datetime.now(UTC), bundle)

    async def issue_purge_confirmation(
        self,
        workspace_id: UUID,
        user_id: UUID,
    ) -> MemoryPurgeConfirmation:
        """签发不可跨用户、工作区、Space 或 Catalog 使用的删除确认。"""
        space = await self.repo.get_space(workspace_id, user_id)
        if space is None:
            raise AgentException.message("Memory 空间不存在", status_code=404)
        expires_at = datetime.now(UTC) + timedelta(seconds=_PURGE_CONFIRMATION_TTL_SECONDS)
        claims: dict[str, int | str] = {
            "v": _PURGE_TOKEN_VERSION,
            "workspace_id": str(workspace_id),
            "user_id": str(user_id),
            "space_id": str(space.id),
            "catalog_version": space.catalog_version,
            "expires_at": int(expires_at.timestamp()),
        }
        return MemoryPurgeConfirmation(
            confirmation_token=self._sign_purge_claims(claims),
            expected_catalog_version=space.catalog_version,
            expires_at=expires_at,
        )

    async def purge_memories(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        confirmation_token: str,
        expected_catalog_version: int,
    ) -> MemoryPhysicalDeleteCounts:
        """校验双重确认后物理删除当前租户完整 Memory Space。"""
        space = await self.repo.get_space(workspace_id, user_id, for_update=True)
        if space is None:
            raise AgentException.message("Memory 空间不存在", status_code=404)
        if space.catalog_version != expected_catalog_version:
            raise AgentException.message(
                "Memory Catalog 版本冲突，请重新确认后再删除",
                {
                    "expected_catalog_version": expected_catalog_version,
                    "current_catalog_version": space.catalog_version,
                },
                status_code=409,
            )
        claims = self._verify_purge_token(confirmation_token)
        # 令牌必须是为当前租户、当前 Space 和当前 Catalog 版本签发的。
        expected_claims = {
            "v": _PURGE_TOKEN_VERSION,
            "workspace_id": str(workspace_id),
            "user_id": str(user_id),
            "space_id": str(space.id),
            "catalog_version": expected_catalog_version,
        }
        if any(claims.get(key) != value for key, value in expected_claims.items()):
            raise AgentException.message("彻底删除确认令牌无效", status_code=409)
        return await self.repo.purge_space(workspace_id, user_id, space)

    async def _get_locked_space_and_item(
        self,
        workspace_id: UUID,
        user_id: UUID,
        memory_id: UUID,
    ) -> tuple[MemorySpaceRecord, MemoryItemRecord]:
        """统一锁顺序，降低不同写操作之间的死锁风险。"""
        space = await self.repo.get_space(workspace_id, user_id, for_update=True)
        if space is None:
            raise AgentException.message("Memory 不存在", status_code=404)
        item = await self.repo.get_item(
            workspace_id,
            user_id,
            memory_id,
            for_update=True,
        )
        if item is None:
            raise AgentException.message("Memory 不存在", status_code=404)
        return space, item

    async def _build_detail(
        self,
        workspace_id: UUID,
        user_id: UUID,
        item: MemoryItemRecord,
        *,
        space: MemorySpaceRecord | None = None,
    ) -> MemoryDetail:
        revisions = await self.repo.list_revisions(workspace_id, user_id, item.id)
        sources = await self.repo.list_sources(workspace_id, user_id, item.id)
        current_space = space or await self.repo.get_space(workspace_id, user_id)
        catalog_version = current_space.catalog_version if current_space is not None else 0
        return MemoryDetail(item, catalog_version, tuple(revisions), tuple(sources))

    async def _validate_current_catalog(self, workspace_id: UUID, user_id: UUID) -> None:
        catalog = await self.read_full_catalog(workspace_id, user_id)
        if len(catalog.snapshot.entries) > MEMORY_CATALOG_MAX_ITEMS:
            raise AgentException.message(
                f"active Memory 数量不能超过 {MEMORY_CATALOG_MAX_ITEMS} 条",
                status_code=409,
            )
        if catalog.byte_count > MEMORY_CATALOG_MAX_BYTES:
            raise AgentException.message(
                f"Memory Catalog 不能超过 {MEMORY_CATALOG_MAX_BYTES} 字节",
                {"byte_count": catalog.byte_count},
                status_code=409,
            )

    @staticmethod
    def _validate_memory(
        memory_key: str,
        memory_type: str,
        name: str,
        description: str,
        body: str,
    ) -> None:
        if len(memory_key) > 160 or not _MEMORY_KEY_PATTERN.fullmatch(memory_key):
            raise AgentException.message(
                "memory_key 必须由小写字母、数字、连字符或下划线组成，最多 160 字符"
            )
        if memory_type not in MEMORY_TYPES:
            raise AgentException.message("Memory 类型无效")
        MemoryService._validate_single_line(name, "Memory 标题", 200)
        MemoryService._validate_single_line(description, "Memory 摘要", 500)
        if not body.strip():
            raise AgentException.message("Memory 正文不能为空")
        body_bytes = len(body.encode("utf-8"))
        if body_bytes > MEMORY_BODY_MAX_BYTES:
            raise AgentException.message(
                f"Memory 正文不能超过 {MEMORY_BODY_MAX_BYTES} 字节",
                {"byte_count": body_bytes},
            )

    @staticmethod
    def _validate_single_line(value: str, label: str, max_length: int) -> None:
        if not value.strip() or len(value) > max_length:
            raise AgentException.message(f"{label}长度必须在 1 到 {max_length} 字符之间")
        if "\n" in value or "\r" in value:
            raise AgentException.message(f"{label}不能包含换行符")

    @staticmethod
    def _validate_expected_version(item: MemoryItemRecord, expected_version: int) -> None:
        if item.version != expected_version:
            raise AgentException.message(
                "Memory 版本冲突，请刷新后重试",
                {"expected_version": expected_version, "current_version": item.version},
                status_code=409,
            )

    @staticmethod
    def _sign_purge_claims(claims: dict[str, int | str]) -> str:
        """生成 `base64url(声明 JSON).base64url(HMAC-SHA256)` 形式的令牌，去掉 = 填充。"""
        payload = json.dumps(claims, sort_keys=True, separators=(",", ":")).encode("utf-8")
        encoded_payload = base64.urlsafe_b64encode(payload).rstrip(b"=")
        signature = hmac.new(
            settings.jwt_secret_key.encode("utf-8"),
            encoded_payload,
            hashlib.sha256,
        ).digest()
        encoded_signature = base64.urlsafe_b64encode(signature).rstrip(b"=")
        return f"{encoded_payload.decode('ascii')}.{encoded_signature.decode('ascii')}"

    @staticmethod
    def _verify_purge_token(token: str) -> dict[str, int | str]:
        """先验签再解析声明；任何格式或签名问题都统一报令牌无效，不暴露失败细节。"""
        try:
            encoded_payload, encoded_signature = token.split(".", 1)
            payload_bytes = encoded_payload.encode("ascii")
            supplied_signature = MemoryService._decode_urlsafe_base64(encoded_signature)
            expected_signature = hmac.new(
                settings.jwt_secret_key.encode("utf-8"),
                payload_bytes,
                hashlib.sha256,
            ).digest()
            if not secrets.compare_digest(supplied_signature, expected_signature):
                raise ValueError("签名不匹配")
            decoded = MemoryService._decode_urlsafe_base64(encoded_payload)
            claims = json.loads(decoded.decode("utf-8"))
            integer_keys = {"v", "catalog_version", "expires_at"}
            entity_keys = {"workspace_id", "user_id", "space_id"}
            required = integer_keys | entity_keys
            if not isinstance(claims, dict) or set(claims) != required:
                raise ValueError("声明字段不完整")
            if any(type(claims[key]) is not int for key in integer_keys):
                raise ValueError("声明类型无效")
            if any(not isinstance(claims[key], str) for key in entity_keys):
                raise ValueError("声明类型无效")
            if claims["expires_at"] < int(datetime.now(UTC).timestamp()):
                raise ValueError("确认令牌已过期")
            return claims
        except (UnicodeError, ValueError, TypeError, binascii.Error) as exc:
            raise AgentException.message("彻底删除确认令牌无效", status_code=409) from exc

    @staticmethod
    def _decode_urlsafe_base64(value: str) -> bytes:
        # 签发时去掉了 = 填充，解码前补齐到 4 的倍数。
        padding = "=" * (-len(value) % 4)
        return base64.b64decode(value + padding, altchars=b"-_", validate=True)


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


def _detail_response(detail: MemoryDetail) -> MemoryDetailResponse:
    summary = MemoryItemSummaryResponse.model_validate(detail.item)
    return MemoryDetailResponse(
        **summary.model_dump(),
        body=detail.item.body,
        catalog_version=detail.catalog_version,
        revisions=[MemoryRevisionResponse.model_validate(item) for item in detail.revisions],
        sources=[MemorySourceResponse.model_validate(item) for item in detail.sources],
    )


async def list_memories(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    status: str | None,
    memory_type: str | None,
    limit: int,
    offset: int,
) -> MemoryListResponse:
    page = await MemoryService(db).list_memories(
        workspace_id,
        user_id,
        status=status,
        memory_type=memory_type,
        limit=limit,
        offset=offset,
    )
    return MemoryListResponse(
        items=[MemoryItemSummaryResponse.model_validate(item) for item in page.items],
        total=page.total,
        limit=page.limit,
        offset=page.offset,
    )


async def create_memory(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, payload: MemoryCreateRequest
) -> MemoryDetailResponse:
    detail = await MemoryService(db).create_memory(
        workspace_id,
        user_id,
        memory_key=payload.memory_key,
        memory_type=payload.memory_type,
        name=payload.name,
        description=payload.description,
        body=payload.body,
    )
    return _detail_response(detail)


async def search_memories(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, payload: MemorySearchRequest
) -> MemorySearchResponse:
    items = await MemoryService(db).search_memories(
        workspace_id,
        user_id,
        query=payload.query,
        memory_type=payload.memory_type,
        limit=payload.limit,
    )
    return MemorySearchResponse(
        items=[MemoryItemSummaryResponse.model_validate(item) for item in items],
        total=len(items),
    )


async def export_memories(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
) -> MemoryExportResponse:
    """完整导出：读取操作的 REPEATABLE READ 快照保证多查询一致；先校验仍是工作区有效成员。"""
    await WorkspaceService(db).require_active_member(workspace_id, user_id)
    export_result = await MemoryService(db).export_memories(workspace_id, user_id)
    bundle = export_result.bundle
    revisions_by_item: dict[UUID, list[MemoryExportRevisionResponse]] = {}
    for revision in bundle.revisions:
        revisions_by_item.setdefault(revision.memory_id, []).append(
            MemoryExportRevisionResponse.model_validate(revision)
        )
    sources_by_item: dict[UUID, list[MemoryExportSourceResponse]] = {}
    for source in bundle.sources:
        sources_by_item.setdefault(source.memory_id, []).append(
            MemoryExportSourceResponse.model_validate(source)
        )

    items: list[MemoryExportItemResponse] = []
    for item in bundle.items:
        item_data = {
            "id": item.id,
            "space_id": item.space_id,
            "scope_kind": item.scope_kind,
            "scope_id": item.scope_id,
            "memory_key": item.memory_key,
            "memory_type": item.memory_type,
            "name": item.name,
            "description": item.description,
            "body": item.body,
            "status": item.status,
            "version": item.version,
            "superseded_by_id": item.superseded_by_id,
            "source_kind": item.source_kind,
            "last_used_at": item.last_used_at,
            "use_count": item.use_count,
            "created_at": item.created_at,
            "updated_at": item.updated_at,
            "is_deleted": item.is_deleted,
            "deleted_at": item.deleted_at,
            "revisions": revisions_by_item.get(item.id, []),
            "sources": sources_by_item.get(item.id, []),
        }
        items.append(MemoryExportItemResponse.model_validate(item_data))

    space = None
    if bundle.space is not None:
        space = MemoryExportSpaceResponse.model_validate(bundle.space)

    return MemoryExportResponse(
        exported_at=export_result.exported_at,
        workspace_id=workspace_id,
        user_id=user_id,
        space=space,
        items=items,
        jobs=[MemoryExportJobResponse.model_validate(job) for job in bundle.jobs],
        contexts=[
            MemoryExportContextResponse.model_validate(context) for context in bundle.contexts
        ],
    )


async def issue_purge_confirmation(
    db: AsyncSession, workspace_id: UUID, user_id: UUID
) -> MemoryPurgeConfirmationResponse:
    """签发彻底删除确认：只读，令牌绑定租户、Space 与 Catalog 版本。"""
    confirmation = await MemoryService(db).issue_purge_confirmation(workspace_id, user_id)
    return MemoryPurgeConfirmationResponse(
        confirmation_token=confirmation.confirmation_token,
        expected_catalog_version=confirmation.expected_catalog_version,
        expires_at=confirmation.expires_at,
    )


# 彻底删除整个 Memory 空间：逐类计数再级联物理删除，冻结上下文按该用户全部轮次删除，
# 耗时随用户的数据量增长，不受单次请求参数约束。
async def purge_memories(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    confirmation_token: str,
    expected_catalog_version: int,
) -> MemoryPurgeResponse:
    counts = await MemoryService(db).purge_memories(
        workspace_id,
        user_id,
        confirmation_token=confirmation_token,
        expected_catalog_version=expected_catalog_version,
    )
    return MemoryPurgeResponse(
        spaces_deleted=counts.spaces,
        items_deleted=counts.items,
        revisions_deleted=counts.revisions,
        sources_deleted=counts.sources,
        jobs_deleted=counts.jobs,
        contexts_deleted=counts.contexts,
    )


async def read_memory(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, memory_id: UUID
) -> MemoryDetailResponse:
    return _detail_response(await MemoryService(db).get_memory(workspace_id, user_id, memory_id))


async def update_memory(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    memory_id: UUID,
    payload: MemoryUpdateRequest,
) -> MemoryDetailResponse:
    """按版本更新：版本与库里不符时报冲突，不覆盖。"""
    detail = await MemoryService(db).update_memory(
        workspace_id,
        user_id,
        memory_id,
        expected_version=payload.version,
        memory_type=payload.memory_type,
        name=payload.name,
        description=payload.description,
        body=payload.body,
    )
    return _detail_response(detail)


async def delete_memory(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, memory_id: UUID, expected_version: int
) -> MemoryDeleteResponse:
    result = await MemoryService(db).delete_memory(
        workspace_id, user_id, memory_id, expected_version=expected_version
    )
    return MemoryDeleteResponse(
        id=result.memory_id,
        deleted=True,
        version=result.version,
        catalog_version=result.catalog_version,
    )
