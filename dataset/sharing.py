"""人工数据集分享与外部修改的数据层（docs/data-integration-design.html「分享」）。

令牌的生成、哈希与 Fernet 加解密在 dataset/actions.py；这里只存取哈希与密文。公开接口按令牌哈希定位分享，
不经工作区；审批通过时与新版本同一事务把变更置为 approved。
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.models import DatasetShareChangeRecord, DatasetShareRecord
from dataset.repository import DatasetRepository
from dataset.schemas import (
    CreateShareRequest,
    PublicShareInfo,
    ShareChange,
    ShareChangePage,
    ShareRevoked,
)
from dataset.service import (
    DatasetService,
    ManualSnapshot,
    NewDatasetSpec,
    dataset_error,
    utc_now,
)

_PUBLIC_CHANGES = 20
_ACTION = "分享维护"


@dataclass(frozen=True)
class ShareSecretRow:
    """列表回显用：动作层解密 token_encrypted 并用哈希核对。"""

    id: UUID
    token_hash: str
    token_encrypted: str
    permission: str
    label: str
    expires_at: datetime | None
    revoked_at: datetime | None
    created_at: datetime | None


@dataclass(frozen=True)
class NewShare:
    id: UUID
    permission: str
    dataset_name: str
    expires_at: datetime | None


@dataclass(frozen=True)
class ReviewTicket:
    change_id: UUID
    dataset_id: UUID
    workspace_id: UUID
    base_version_no: int
    edits: dict[str, Any]


@dataclass(frozen=True)
class PublicContext:
    """公开页读写所需：分享信息、数据集快照、本链接的提交记录与是否有待审批。"""

    share_id: UUID
    share: PublicShareInfo
    snapshot: ManualSnapshot
    changes: tuple[ShareChange, ...]
    has_pending: bool


def change_view(
    record: DatasetShareChangeRecord,
    *,
    dataset_name: str | None = None,
    share_label: str | None = None,
    permission: str | None = None,
    with_edits: bool = False,
) -> ShareChange:
    return ShareChange(
        id=record.id,
        dataset_id=record.dataset_id,
        base_version_no=record.base_version_no,
        status=record.status,
        summary=dict(record.summary or {}),
        review_comment=record.review_comment or "",
        submitted_at=record.created_at,
        reviewed_at=record.reviewed_at,
        applied_version_no=record.applied_version_no,
        dataset_name=dataset_name,
        share_label=share_label,
        permission=permission,
        edits=dict(record.edits or {}) if with_edits else None,
    )


def share_active(share: DatasetShareRecord, now: datetime) -> bool:
    return share.revoked_at is None and (share.expires_at is None or share.expires_at > now)


class DatasetShareService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)
        self.datasets = DatasetService(db)

    # -------------------------------------------------------------- 管理端

    async def create(
        self,
        workspace_id: UUID,
        user_id: UUID,
        dataset_id: UUID,
        request: CreateShareRequest,
        token_hash: str,
        token_encrypted: str,
    ) -> NewShare:
        dataset = await self.datasets.get(workspace_id, dataset_id)
        self.datasets.require_manual(dataset, _ACTION)
        permission = request.permission.strip().lower()
        if permission not in {"view", "edit"}:
            raise dataset_error("validation_failed", "permission 仅支持 view 或 edit")
        days = request.expires_in_days
        if days is not None and not 1 <= days <= 365:
            raise dataset_error("validation_failed", "有效期须为 1 至 365 天，或留空表示长期有效")
        record = await self.repo.add(
            DatasetShareRecord(
                dataset_id=dataset.id,
                token_hash=token_hash,
                token_encrypted=token_encrypted,
                permission=permission,
                label=request.label.strip()[:200],
                created_by_user_id=user_id,
                expires_at=utc_now() + timedelta(days=days) if days is not None else None,
            )
        )
        return NewShare(
            id=record.id,
            permission=record.permission,
            dataset_name=dataset.name,
            expires_at=record.expires_at,
        )

    async def secrets(self, workspace_id: UUID, user_id: UUID, dataset_id: UUID) -> list[ShareSecretRow]:
        dataset = await self.datasets.get(workspace_id, dataset_id)
        self.datasets.require_manual(dataset, _ACTION)
        created_by = None if await self.datasets.is_manager(workspace_id, user_id) else user_id
        return [
            ShareSecretRow(
                id=item.id,
                token_hash=item.token_hash,
                token_encrypted=item.token_encrypted,
                permission=item.permission,
                label=item.label,
                expires_at=item.expires_at,
                revoked_at=item.revoked_at,
                created_at=item.created_at,
            )
            for item in await self.repo.shares(dataset.id, created_by)
        ]

    async def revoke(self, workspace_id: UUID, user_id: UUID, share_id: UUID) -> ShareRevoked:
        share = await self.repo.share(share_id, for_update=True)
        dataset = await self.datasets.find(workspace_id, share.dataset_id) if share else None
        if share is None or dataset is None:
            raise dataset_error("share_not_found", "分享记录不存在")
        if share.created_by_user_id != user_id and not await self.datasets.is_manager(
            workspace_id, user_id
        ):
            raise dataset_error("dataset_permission_denied", "仅分享创建者或管理员可以吊销分享")
        if share.revoked_at is None:
            share.revoked_at = utc_now()
        return ShareRevoked(status="revoked", id=share.id)

    async def changes(
        self,
        workspace_id: UUID,
        *,
        dataset_id: UUID | None,
        status: str | None,
        search: str,
        page: int,
        page_size: int,
    ) -> ShareChangePage:
        if status is not None and status not in {"pending", "approved", "rejected"}:
            raise dataset_error("validation_failed", "status 仅支持 pending、approved 或 rejected")
        rows, total = await self.repo.changes_page(
            workspace_id,
            dataset_id=dataset_id,
            status=status,
            search=search.strip(),
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        return ShareChangePage(
            items=[
                change_view(
                    change,
                    dataset_name=dataset.name,
                    share_label=share.label,
                    permission=share.permission,
                    with_edits=True,
                )
                for change, dataset, share in rows
            ],
            total=total,
            page=page,
            page_size=page_size,
        )

    async def _pending(
        self, workspace_id: UUID, change_id: UUID, *, for_update: bool = True
    ) -> DatasetShareChangeRecord:
        change = await self.repo.change(change_id, for_update=for_update)
        if change is None or await self.datasets.find(workspace_id, change.dataset_id) is None:
            raise dataset_error("change_not_found", "审批任务不存在")
        if change.status != "pending":
            raise dataset_error("conflict", f"该任务已是 {change.status} 状态，不能重复审批")
        return change

    async def review_ticket(self, workspace_id: UUID, change_id: UUID) -> ReviewTicket:
        # 读取操作走只读事务，不加锁；批准的写入操作里会再锁住复核。
        change = await self._pending(workspace_id, change_id, for_update=False)
        return ReviewTicket(
            change_id=change.id,
            dataset_id=change.dataset_id,
            workspace_id=workspace_id,
            base_version_no=change.base_version_no,
            edits=dict(change.edits or {}),
        )

    async def reject(self, workspace_id: UUID, user_id: UUID, change_id: UUID, comment: str) -> ShareChange:
        change = await self._pending(workspace_id, change_id)
        change.status = "rejected"
        change.review_comment = comment.strip()
        change.reviewed_by_user_id = user_id
        change.reviewed_at = utc_now()
        await self.db.flush()
        return change_view(change)

    async def approve(
        self,
        workspace_id: UUID,
        user_id: UUID,
        change_id: UUID,
        comment: str,
        spec: NewDatasetSpec,
        owner: str,
    ) -> ShareChange:
        change = await self._pending(workspace_id, change_id)
        dataset = await self.datasets.get(workspace_id, change.dataset_id, for_update=True)
        latest = await self.datasets.latest_version(dataset)
        current = latest.version_no if latest is not None else 0
        if current != change.base_version_no:
            raise dataset_error(
                "manual_share_base_version_conflict",
                f"该数据集已更新到 v{current}，外部修改基于 v{change.base_version_no}。"
                "为避免覆盖新数据，请驳回并让维护者刷新后重新提交。",
                {"current_version_no": current},
            )
        version = await self.datasets.add_version(workspace_id, dataset.id, spec, owner)
        change.status = "approved"
        change.review_comment = comment.strip()
        change.reviewed_by_user_id = user_id
        change.reviewed_at = utc_now()
        change.applied_version_no = version.version_no
        await self.db.flush()
        return change_view(change)

    # -------------------------------------------------------------- 公开端

    async def _active_share(self, token_hash: str) -> DatasetShareRecord:
        share = await self.repo.share_by_hash(token_hash)
        if share is None or not share_active(share, utc_now()):
            raise dataset_error("share_not_found", "分享链接不存在或已失效")
        return share

    async def public_context(self, token_hash: str) -> PublicContext:
        share = await self._active_share(token_hash)
        snapshot = await self.datasets.manual_snapshot(
            None, share.dataset_id, _ACTION, with_bindings=True
        )
        changes: tuple[ShareChange, ...] = ()
        if share.permission == "edit":
            share_changes = await self.repo.share_changes(share.id, _PUBLIC_CHANGES)
            changes = tuple(change_view(item) for item in share_changes)
        return PublicContext(
            share_id=share.id,
            share=PublicShareInfo(
                permission=share.permission, label=share.label, expires_at=share.expires_at
            ),
            snapshot=snapshot,
            changes=changes,
            has_pending=await self.repo.pending_change(share.id) is not None,
        )

    async def submit(
        self,
        token_hash: str,
        edits: Mapping[str, Any],
        summary: Mapping[str, Any],
    ) -> ShareChange:
        share = await self._active_share(token_hash)
        if share.permission != "edit":
            raise dataset_error("dataset_permission_denied", "该分享链接仅支持查看，不能提交修改")
        dataset = await self.datasets.get(None, share.dataset_id, for_update=True)
        latest = await self.datasets.latest_version(dataset)
        current = latest.version_no if latest is not None else 0
        base = int(edits.get("base_version_no") or 0)
        if current != base:
            raise dataset_error(
                "conflict",
                f"数据已更新到 v{current}，请刷新页面后重新修改",
                {"current_version_no": current},
            )
        pending = await self.repo.pending_change(share.id)
        if pending is not None:
            raise dataset_error(
                "conflict",
                "已有一份修改正在审批，请等待审批完成后再提交",
                {"change_id": pending.id},
            )
        record = await self.repo.add(
            DatasetShareChangeRecord(
                share_id=share.id,
                dataset_id=dataset.id,
                base_version_no=base,
                edits=dict(edits),
                summary=dict(summary),
                status="pending",
            )
        )
        return change_view(record)


# ====================================================================== 脚本


async def create_share(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    dataset_id: UUID,
    request: CreateShareRequest,
    token_hash: str,
    token_encrypted: str,
) -> NewShare:
    return await DatasetShareService(db).create(
        workspace_id, user_id, dataset_id, request, token_hash, token_encrypted
    )


async def read_share_secrets(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, dataset_id: UUID
) -> list[ShareSecretRow]:
    return await DatasetShareService(db).secrets(workspace_id, user_id, dataset_id)


async def revoke_share(db: AsyncSession, workspace_id: UUID, user_id: UUID, share_id: UUID) -> ShareRevoked:
    return await DatasetShareService(db).revoke(workspace_id, user_id, share_id)


async def list_share_changes(
    db: AsyncSession,
    workspace_id: UUID,
    dataset_id: UUID | None,
    status: str | None,
    search: str,
    page: int,
    page_size: int,
) -> ShareChangePage:
    return await DatasetShareService(db).changes(
        workspace_id,
        dataset_id=dataset_id,
        status=status,
        search=search,
        page=page,
        page_size=page_size,
    )


async def read_review_ticket(db: AsyncSession, workspace_id: UUID, change_id: UUID) -> ReviewTicket:
    return await DatasetShareService(db).review_ticket(workspace_id, change_id)


async def reject_share_change(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, change_id: UUID, comment: str
) -> ShareChange:
    return await DatasetShareService(db).reject(workspace_id, user_id, change_id, comment)


async def approve_share_change(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    change_id: UUID,
    comment: str,
    spec: NewDatasetSpec,
    owner: str,
) -> ShareChange:
    return await DatasetShareService(db).approve(workspace_id, user_id, change_id, comment, spec, owner)


async def read_public_context(db: AsyncSession, token_hash: str) -> PublicContext:
    return await DatasetShareService(db).public_context(token_hash)


async def submit_share_change(
    db: AsyncSession, token_hash: str, edits: dict[str, Any], summary: dict[str, Any]
) -> ShareChange:
    return await DatasetShareService(db).submit(token_hash, edits, summary)
