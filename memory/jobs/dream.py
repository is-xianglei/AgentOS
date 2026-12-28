from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from harness.app.ports import ModelClient, ModelUsageContext
from harness.domain.prompts.memory_jobs import DREAM_PROMPT_VERSION
from memory import policy
from memory.jobs.repository import MemoryJobRepository
from memory.models import (
    MemoryItemRecord,
    MemoryJobRecord,
    MemoryRevisionRecord,
    MemorySpaceRecord,
)
from memory.repository import MemoryDreamEntry, MemoryRepository
from memory.schemas import MemoryDreamRollbackResponse, MemoryReference
from memory.scope import UNASSIGNED_SCOPE, MemoryScope
from memory.service import MEMORY_BODY_MAX_BYTES, MemoryService, read_memory_policy
from model_service.policy import DEFAULT_SCENARIO_MAX_TOKENS

logger = logging.getLogger(__name__)

_MEMORY_KEY_PATTERN = re.compile(r"^[a-z0-9]+(?:[-_][a-z0-9]+)*$")


class DreamMemoryTarget(BaseModel):
    """Dream 更新后的完整 Memory 内容。"""

    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    memory_key: str = Field(min_length=1, max_length=160)
    type: Literal["user", "feedback", "project", "reference"]
    name: str = Field(min_length=1, max_length=200)
    description: str = Field(min_length=1, max_length=500)
    body: str = Field(min_length=1)

    @field_validator("memory_key")
    @classmethod
    def validate_memory_key(cls, value: str) -> str:
        if not _MEMORY_KEY_PATTERN.fullmatch(value):
            raise ValueError("memory_key格式无效")
        return value

    @field_validator("name", "description")
    @classmethod
    def validate_single_line(cls, value: str) -> str:
        if "\n" in value or "\r" in value:
            raise ValueError("标题和摘要必须为单行文本")
        return value

    @field_validator("body")
    @classmethod
    def validate_body_bytes(cls, value: str) -> str:
        if len(value.encode("utf-8")) > MEMORY_BODY_MAX_BYTES:
            raise ValueError("Dream正文超过UTF-8字节限制")
        return value


class DreamMergeOperation(BaseModel):
    """把多条 Memory 合并到 source_ids 第一条。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    action: Literal["merge"]
    source_ids: list[MemoryReference] = Field(min_length=2)
    target: DreamMemoryTarget

    @field_validator("source_ids")
    @classmethod
    def validate_source_ids(cls, value: list[UUID]) -> list[UUID]:
        if len(value) != len(set(value)):
            raise ValueError("merge来源ID不能重复")
        return value


class DreamUpdateOperation(BaseModel):
    """按预期版本更新一条 active Memory。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    action: Literal["update"]
    item_id: MemoryReference
    expected_version: int = Field(gt=0)
    target: DreamMemoryTarget


class DreamSupersedeOperation(BaseModel):
    """使用另一条 active Memory 替代当前记录。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    action: Literal["supersede"]
    item_id: MemoryReference
    by_item_id: MemoryReference

    @model_validator(mode="after")
    def validate_distinct_items(self) -> DreamSupersedeOperation:
        if self.item_id == self.by_item_id:
            raise ValueError("Memory不能替代自身")
        return self


class DreamArchiveOperation(BaseModel):
    """归档一条低价值 active Memory。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    action: Literal["archive"]
    item_id: MemoryReference


DreamOperation = Annotated[
    DreamMergeOperation | DreamUpdateOperation | DreamSupersedeOperation | DreamArchiveOperation,
    Field(discriminator="action"),
]


class MemoryDreamResult(BaseModel):
    """Dream 模型返回的严格且可判别操作集。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    operations: list[DreamOperation] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_operation_count(self) -> MemoryDreamResult:
        if len(self.operations) > policy.DREAM_MAX_OPERATIONS:
            raise ValueError("Dream操作数量超过配置上限")
        return self

    @property
    def referenced_item_ids(self) -> set[UUID]:
        """模型输出校验和落库加锁都要覆盖所有来源以及 supersede 的替代目标。"""
        required: set[UUID] = set()
        for operation in self.operations:
            if isinstance(operation, DreamMergeOperation):
                required.update(operation.source_ids)
            elif isinstance(operation, DreamSupersedeOperation):
                required.add(operation.item_id)
                required.add(operation.by_item_id)
            else:
                required.add(operation.item_id)
        return required


@dataclass(frozen=True)
class PreparedDream:
    """关闭 Prepare 事务后可安全传给模型的不可变 Dream 输入。"""

    job_id: UUID
    space_id: UUID
    user_id: UUID
    workspace_id: UUID
    model: str
    prompt_version: str
    base_catalog_version: int
    entries: tuple[MemoryDreamEntry, ...]
    max_tokens: int = DEFAULT_SCENARIO_MAX_TOKENS["memory_dream"]
    client: ModelClient | None = field(default=None, repr=False, compare=False)
    usage: ModelUsageContext | None = field(default=None, repr=False, compare=False)

    @property
    def revision_ids(self) -> tuple[UUID, ...]:
        return tuple(entry.revision_id for entry in self.entries)


@dataclass(frozen=True)
class DreamSource:
    """同一事务内读取的已校验租约任务、目标空间与有明确范围的活跃条目。"""

    job: MemoryJobRecord
    space: MemorySpaceRecord
    entries: tuple[MemoryDreamEntry, ...]


@dataclass(frozen=True)
class DreamModelRef:
    """解析 Dream 模型端点要的值：目标 Space 的归属与 Job 冻结的模型名、供应商（读取操作交回，动作层在事务外解析）。"""

    workspace_id: UUID
    user_id: UUID
    model: str | None
    provider_id: UUID | None


@dataclass(frozen=True)
class DreamApplyResult:
    """一次 Dream Apply 的非正文结果摘要。"""

    changed_item_ids: tuple[UUID, ...]
    operation_count: int
    base_catalog_version: int
    catalog_version: int

    def to_payload(self) -> dict[str, Any]:
        return {
            "changed_item_ids": [str(item_id) for item_id in self.changed_item_ids],
            "operation_count": self.operation_count,
            "base_catalog_version": self.base_catalog_version,
            "catalog_version": self.catalog_version,
        }


@dataclass(frozen=True)
class DreamRollbackResult:
    """一次 Dream 回滚的非正文结果摘要。"""

    restored_item_ids: tuple[UUID, ...]
    rolled_back_catalog_version: int
    catalog_version: int


class MemoryDreamFailure(Exception):
    """携带重试语义的 Dream 失败。"""

    def __init__(self, code: str, message: str, *, retryable: bool) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class _DreamAuditChange(BaseModel):
    """Job payload 中一条不含正文的 Item 变更审计。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    action: Literal["merge", "update", "supersede", "archive"]
    item_id: MemoryReference
    related_item_ids: list[MemoryReference] = Field(default_factory=list)
    before_revision_id: MemoryReference
    before_version: int = Field(gt=0)
    before_status: Literal["active", "superseded", "archived"]
    before_superseded_by_id: MemoryReference | None = Field(default=None)
    after_revision_id: MemoryReference
    after_version: int = Field(gt=0)
    after_status: Literal["active", "superseded", "archived"]
    after_superseded_by_id: MemoryReference | None = Field(default=None)


class _DreamAudit(BaseModel):
    """可用于 CAS 回滚的 Dream 审计快照。"""

    model_config = ConfigDict(extra="forbid", strict=True)

    schema_version: Literal[1] = 1
    base_catalog_version: int = Field(ge=0)
    after_catalog_version: int = Field(ge=0)
    changes: list[_DreamAuditChange]


class MemoryDreamService:
    """准备、执行、应用和按作用域回滚 Dream 操作集。"""

    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.job_repo = MemoryJobRepository(db)
        self.memory_repo = MemoryRepository(db)

    async def require_enabled(self, workspace_id: UUID, *, lock: bool = False) -> None:
        """预检、快照冻结和结果写回各自核对工作区策略。"""
        options = await read_memory_policy(self.db, workspace_id, lock=lock)
        if options is None or not options.dream_enabled:
            raise MemoryDreamFailure("dream_disabled", "工作区已停用自动整理", retryable=False)

    async def load_source(self, job_id: UUID, worker_id: str, *, lock: bool = True) -> DreamSource:
        """校验 Lease，读取目标 Space 与允许整理的条目，输入超限时整体失败。

        lock 为 False 时只读校验 Lease（只读事务里不能加锁），用于解析模型端点之前的预检；冻结快照时加锁重读。
        """
        if lock:
            job = await self.job_repo.require_owned_lease(job_id, worker_id)
        else:
            found = await self.job_repo.get_owned_lease(job_id, worker_id, for_update=False)
            if found is None:
                raise RuntimeError("Memory Job Lease已过期或不属于当前Worker")
            job = found
        if job.job_type != "dream":
            raise MemoryDreamFailure("invalid_job", "Job不是Dream任务", retryable=False)
        space = await self.memory_repo.get_space_for_worker(job.space_id)
        if space is None:
            raise MemoryDreamFailure("space_missing", "Dream目标空间不存在", retryable=False)
        await self.require_enabled(space.workspace_id)

        entries = tuple(
            await self.memory_repo.list_active_dream_entries(
                space.workspace_id,
                space.user_id,
                space.id,
            )
        )
        # 预检和实际发送均按范围拆分，所有请求共用一次任务的输入上限。
        self.scoped_prompts(entries)
        return DreamSource(job, space, entries)

    async def model_ref(self, job_id: UUID, worker_id: str) -> DreamModelRef:
        """解析模型端点之前的预检：与冻结时同样校验 Lease、Job 与输入上限（报错先后不变），交回端点解析要的值。"""
        source = await self.load_source(job_id, worker_id, lock=False)
        job, space = source.job, source.space
        provider_id = job.payload.get("model_provider_id")
        return DreamModelRef(
            workspace_id=space.workspace_id,
            user_id=space.user_id,
            model=job.model,
            provider_id=UUID(provider_id) if provider_id else None,
        )

    async def freeze(self, job_id: UUID, worker_id: str, *, model: str) -> PreparedDream:
        """加锁重读来源并冻结快照：模型端点已在事务之外解析好，model 是本次请求的模型名。"""
        return await self.freeze_source(await self.load_source(job_id, worker_id), model=model)

    async def freeze_source(self, source: DreamSource, *, model: str) -> PreparedDream:
        """冻结 Catalog 版本和 active Revision ID 集合；客户端由动作层在事务之外补上。"""
        job, space, entries = source.job, source.space, source.entries
        await self.job_repo.update_dream_snapshot(
            job,
            base_catalog_version=space.catalog_version,
            revision_ids=[entry.revision_id for entry in entries],
        )
        return PreparedDream(
            job_id=job.id,
            space_id=space.id,
            user_id=space.user_id,
            workspace_id=space.workspace_id,
            model=model,
            prompt_version=job.prompt_version or DREAM_PROMPT_VERSION,
            base_catalog_version=space.catalog_version,
            entries=entries,
        )

    async def apply(
        self,
        job_id: UUID,
        worker_id: str,
        prepared: PreparedDream,
        result: MemoryDreamResult,
    ) -> DreamApplyResult:
        """CAS 校验通过后，在一个同一数据库事务中应用完整 Dream 操作集。"""
        job = await self.job_repo.require_owned_lease(job_id, worker_id)
        if job.job_type != "dream" or job.id != prepared.job_id:
            raise MemoryDreamFailure("invalid_job", "Dream Job引用无效", retryable=False)
        if job.space_id != prepared.space_id:
            raise MemoryDreamFailure("space_scope_invalid", "Dream目标空间无效", retryable=False)

        space = await self.memory_repo.get_space_for_worker(job.space_id, for_update=True)
        if (
            space is None
            or space.workspace_id != prepared.workspace_id
            or space.user_id != prepared.user_id
        ):
            raise MemoryDreamFailure("space_scope_invalid", "Dream目标空间越界", retryable=False)
        # 模型调用期间不持锁，落库前要确认 Catalog 和 active Revision 集合都没变。
        self._validate_catalog_cas(job, space, prepared)

        current_entries = tuple(
            await self.memory_repo.list_active_dream_entries(
                prepared.workspace_id,
                prepared.user_id,
                prepared.space_id,
            )
        )
        if self._entry_versions(current_entries) != self._entry_versions(prepared.entries):
            raise MemoryDreamFailure(
                "catalog_changed",
                "Dream执行期间active Revision集合发生变化",
                retryable=True,
            )

        # 旧快照或异常输出不能让未归属条目进入整理，锁定时再次核对实际范围。
        required_ids = result.referenced_item_ids
        entries_by_id = {
            entry.item_id: entry for entry in prepared.entries if entry.scope != UNASSIGNED_SCOPE
        }
        if not required_ids.issubset(entries_by_id):
            raise MemoryDreamFailure(
                "operation_scope_invalid",
                "Dream操作引用了整理范围之外的记忆",
                retryable=False,
            )
        locked_items = await self.memory_repo.get_active_items_by_ids_for_update(
            prepared.workspace_id,
            prepared.user_id,
            prepared.space_id,
            sorted(required_ids),
        )
        items_by_id = {item.id: item for item in locked_items}
        if set(items_by_id) != required_ids:
            raise MemoryDreamFailure(
                "operation_scope_invalid",
                "Dream操作引用了非active或越权Memory",
                retryable=False,
            )

        self._validate_complete_operation_set(result.operations, entries_by_id, items_by_id)
        audit_changes: list[_DreamAuditChange] = []
        for operation in result.operations:
            if isinstance(operation, DreamMergeOperation):
                await self._apply_merge(
                    job.id,
                    worker_id,
                    space,
                    operation,
                    entries_by_id,
                    items_by_id,
                    audit_changes,
                )
            elif isinstance(operation, DreamUpdateOperation):
                await self._apply_update(
                    job.id,
                    worker_id,
                    space,
                    operation,
                    entries_by_id,
                    items_by_id,
                    audit_changes,
                )
            elif isinstance(operation, DreamSupersedeOperation):
                await self._apply_state_change(
                    job.id,
                    worker_id,
                    space,
                    item=items_by_id[operation.item_id],
                    before=entries_by_id[operation.item_id],
                    action="supersede",
                    status="superseded",
                    superseded_by_id=operation.by_item_id,
                    related_item_ids=[operation.by_item_id],
                    audit_changes=audit_changes,
                )
            else:
                await self._apply_state_change(
                    job.id,
                    worker_id,
                    space,
                    item=items_by_id[operation.item_id],
                    before=entries_by_id[operation.item_id],
                    action="archive",
                    status="archived",
                    superseded_by_id=None,
                    related_item_ids=[],
                    audit_changes=audit_changes,
                )

        # 同批归档或合并可以腾出空间，整批完成后才校验，超限由调用方回滚整个事务。
        if audit_changes:
            await self._validate_catalog_budget(space)
        catalog_version = await self.memory_repo.finalize_dream(
            prepared.workspace_id,
            prepared.user_id,
            space,
            completed_at=datetime.now(UTC),
            catalog_changed=bool(audit_changes),
        )
        audit = _DreamAudit(
            base_catalog_version=prepared.base_catalog_version,
            after_catalog_version=catalog_version,
            changes=audit_changes,
        )
        await self.job_repo.merge_payload(job, {"dream_audit": audit.model_dump(mode="json")})
        return DreamApplyResult(
            changed_item_ids=tuple(change.item_id for change in audit_changes),
            operation_count=len(result.operations),
            base_catalog_version=prepared.base_catalog_version,
            catalog_version=catalog_version,
        )

    async def rollback_dream(
        self,
        workspace_id: UUID,
        user_id: UUID,
        dream_job_id: UUID,
        *,
        expected_after_catalog_version: int,
        actor_id: str | None = None,
    ) -> DreamRollbackResult:
        """在可信作用域内按 Dream 前 Revision 恢复，并追加新的 Revision。"""
        job = await self.job_repo.get_by_id_for_scope(
            workspace_id,
            user_id,
            dream_job_id,
            for_update=True,
        )
        if job is None or job.job_type != "dream" or job.status != "succeeded":
            raise MemoryDreamFailure("dream_not_rollbackable", "Dream任务不可回滚", retryable=False)
        if (job.payload or {}).get("dream_rollback") is not None:
            raise MemoryDreamFailure(
                "dream_already_rolled_back", "Dream任务已经回滚", retryable=False
            )
        try:
            audit = _DreamAudit.model_validate((job.payload or {}).get("dream_audit"))
        except ValidationError as exc:
            raise MemoryDreamFailure(
                "dream_audit_invalid",
                "Dream审计快照缺失或无效",
                retryable=False,
            ) from exc
        if not audit.changes:
            raise MemoryDreamFailure("dream_no_changes", "Dream未修改Memory", retryable=False)
        if audit.after_catalog_version != expected_after_catalog_version:
            raise MemoryDreamFailure(
                "after_version_mismatch",
                "请求的Dream后Catalog版本与审计不一致",
                retryable=False,
            )

        space = await self.memory_repo.get_space(workspace_id, user_id, for_update=True)
        if space is None or space.id != job.space_id:
            raise MemoryDreamFailure("space_scope_invalid", "Dream目标空间越界", retryable=False)
        if space.catalog_version != expected_after_catalog_version:
            raise MemoryDreamFailure(
                "catalog_changed",
                "Dream完成后Catalog已变化，拒绝覆盖并发修改",
                retryable=False,
            )

        # 第一遍：按 Item ID 升序加锁，并确认每条 Item 仍停留在 Dream 刚完成时的状态，
        # 任何一条被改过都拒绝回滚，避免覆盖 Dream 之后的修改。
        items_by_id: dict[UUID, MemoryItemRecord] = {}
        revisions_by_id: dict[UUID, MemoryRevisionRecord] = {}
        for change in sorted(audit.changes, key=lambda value: value.item_id):
            item = await self.memory_repo.get_item(
                workspace_id,
                user_id,
                change.item_id,
                for_update=True,
            )
            before_revision = await self.memory_repo.get_revision_by_id_for_scope(
                workspace_id,
                user_id,
                space.id,
                change.before_revision_id,
            )
            if (
                item is None
                or before_revision is None
                or before_revision.memory_id != change.item_id
            ):
                raise MemoryDreamFailure(
                    "rollback_source_missing",
                    "Dream回滚所需Item或Revision不存在",
                    retryable=False,
                )
            current_revision = await self.memory_repo.get_current_revision(
                workspace_id,
                user_id,
                item,
            )
            if (
                item.version != change.after_version
                or item.status != change.after_status
                or item.superseded_by_id != change.after_superseded_by_id
                or current_revision is None
                or current_revision.id != change.after_revision_id
            ):
                raise MemoryDreamFailure(
                    "after_version_mismatch",
                    "Memory当前状态不再是Dream完成后的版本",
                    retryable=False,
                )
            if change.before_status != "active" or change.before_superseded_by_id is not None:
                raise MemoryDreamFailure(
                    "dream_audit_invalid",
                    "Dream审计中的前置状态不是active",
                    retryable=False,
                )
            items_by_id[item.id] = item
            revisions_by_id[before_revision.id] = before_revision

        # 第二遍：按应用顺序的逆序恢复到 Dream 前的 Revision，每条恢复都追加新 Revision。
        rollback_revisions: list[dict[str, int | str]] = []
        effective_actor_id = actor_id or f"rollback:{dream_job_id}"
        for change in reversed(audit.changes):
            item = await self.memory_repo.restore_item_from_revision(
                workspace_id,
                user_id,
                space,
                items_by_id[change.item_id],
                revisions_by_id[change.before_revision_id],
            )
            revision = await self._create_dream_revision(
                dream_job_id,
                effective_actor_id,
                space,
                item,
                workspace_id=workspace_id,
                user_id=user_id,
            )
            rollback_revisions.append(
                {
                    "item_id": str(item.id),
                    "revision_id": str(revision.id),
                    "version": item.version,
                    "status": item.status,
                }
            )

        await self._validate_catalog_budget(space)
        catalog_version = await self.memory_repo.increment_catalog_version(
            workspace_id,
            user_id,
            space,
        )
        await self.job_repo.merge_payload(
            job,
            {
                "dream_rollback": {
                    "schema_version": 1,
                    "rolled_back_catalog_version": expected_after_catalog_version,
                    "catalog_version": catalog_version,
                    "items": rollback_revisions,
                }
            },
        )
        return DreamRollbackResult(
            restored_item_ids=tuple(change.item_id for change in audit.changes),
            rolled_back_catalog_version=expected_after_catalog_version,
            catalog_version=catalog_version,
        )

    async def rollback_dream_for_api(
        self,
        workspace_id: UUID,
        user_id: UUID,
        dream_job_id: UUID,
        *,
        expected_after_catalog_version: int,
        actor_id: str | None = None,
    ) -> DreamRollbackResult:
        """API 入口：委托 rollback_dream，并将 MemoryDreamFailure 映射为 AgentException。"""
        try:
            return await self.rollback_dream(
                workspace_id,
                user_id,
                dream_job_id,
                expected_after_catalog_version=expected_after_catalog_version,
                actor_id=actor_id,
            )
        except MemoryDreamFailure as exc:
            logger.exception(
                "Dream回滚失败，workspace_id=%s user_id=%s dream_job_id=%s code=%s",
                workspace_id,
                user_id,
                dream_job_id,
                exc.code,
            )
            if exc.code in ("catalog_changed", "after_version_mismatch"):
                raise AgentException.message(
                    "Dream回滚版本冲突，请刷新后重试",
                    status_code=409,
                ) from exc
            if exc.code in ("dream_not_rollbackable", "dream_already_rolled_back", "catalog_full"):
                raise AgentException.message(str(exc), status_code=409) from exc
            if exc.code == "space_scope_invalid":
                raise AgentException.message("无权限回滚该 Dream", status_code=403) from exc
            # 其余失败码只记服务端日志，对外统一返回通用错误。
            raise AgentException.message("Dream回滚失败", status_code=422) from exc

    async def _validate_catalog_budget(self, space: MemorySpaceRecord) -> None:
        catalog = await MemoryService(self.db).read_full_catalog(space.workspace_id, space.user_id)
        if catalog.over_budget:
            raise MemoryDreamFailure(
                "catalog_full",
                "操作后的记忆目录超过条数或字节上限",
                retryable=False,
            )

    @staticmethod
    def _validate_catalog_cas(
        job: MemoryJobRecord,
        space: MemorySpaceRecord,
        prepared: PreparedDream,
    ) -> None:
        """Job 记录、当前 Space 和 Prepare 快照三方的 Catalog 版本与 Revision 集合必须一致。"""
        payload_revision_ids = (job.payload or {}).get("revision_ids")
        if (
            job.base_catalog_version != prepared.base_catalog_version
            or space.catalog_version != prepared.base_catalog_version
            or payload_revision_ids != [str(revision_id) for revision_id in prepared.revision_ids]
        ):
            raise MemoryDreamFailure(
                "catalog_changed",
                "Dream快照与当前Catalog版本不一致",
                retryable=True,
            )

    @staticmethod
    def _entry_versions(
        entries: tuple[MemoryDreamEntry, ...],
    ) -> tuple[tuple[UUID, UUID, int, MemoryScope], ...]:
        return tuple(
            (entry.item_id, entry.revision_id, entry.version, entry.scope)
            for entry in entries
        )

    @classmethod
    def _validate_complete_operation_set(
        cls,
        operations: list[DreamOperation],
        entries_by_id: dict[UUID, MemoryDreamEntry],
        items_by_id: dict[UUID, MemoryItemRecord],
    ) -> None:
        """在任何写入前校验引用、版本、依赖、key 和 user 类型保护。"""
        # 被本操作集修改的 Item（merge 的全部来源 + 其余操作的目标）
        mutated_ids: list[UUID] = []
        # supersede 指向的替代 Item，它们在同一操作集里不能再被修改
        supersede_targets: set[UUID] = set()
        active_keys = {(entry.scope, entry.memory_key) for entry in entries_by_id.values()}

        for operation in operations:
            if isinstance(operation, DreamMergeOperation):
                source_entries = [entries_by_id[item_id] for item_id in operation.source_ids]
                survivor = source_entries[0]
                if any(entry.scope != survivor.scope for entry in source_entries):
                    raise MemoryDreamFailure(
                        "operation_scope_invalid",
                        "Dream不能合并不同范围的记忆",
                        retryable=False,
                    )
                cls._validate_stable_key(operation.target.memory_key, survivor, active_keys)
                source_types = {entry.memory_type for entry in source_entries}
                if operation.target.type not in source_types:
                    raise MemoryDreamFailure(
                        "merge_type_invalid",
                        "merge目标类型必须来自source类型集合",
                        retryable=False,
                    )
                has_user_source = any(entry.memory_type == "user" for entry in source_entries)
                if has_user_source and (
                    survivor.memory_type != "user" or operation.target.type != "user"
                ):
                    raise MemoryDreamFailure(
                        "user_memory_protected",
                        "包含user Memory的merge必须保留user类型为survivor",
                        retryable=False,
                    )
                mutated_ids.extend(operation.source_ids)
                continue

            entry = entries_by_id[operation.item_id]
            if isinstance(operation, DreamUpdateOperation):
                if operation.expected_version != entry.version:
                    raise MemoryDreamFailure(
                        "item_version_mismatch",
                        "update预期版本与Dream快照不一致",
                        retryable=False,
                    )
                cls._validate_stable_key(operation.target.memory_key, entry, active_keys)
                if (entry.memory_type == "user") != (operation.target.type == "user"):
                    raise MemoryDreamFailure(
                        "user_memory_protected",
                        "Dream不能在用户记忆与其他类型之间转换",
                        retryable=False,
                    )
            elif isinstance(operation, DreamSupersedeOperation):
                replacement = entries_by_id[operation.by_item_id]
                if entry.scope != replacement.scope:
                    raise MemoryDreamFailure(
                        "operation_scope_invalid",
                        "Dream不能用不同范围的记忆替代原记忆",
                        retryable=False,
                    )
                if entry.memory_type == "user":
                    raise MemoryDreamFailure(
                        "user_memory_protected",
                        "Dream不能直接supersede user Memory",
                        retryable=False,
                    )
                supersede_targets.add(operation.by_item_id)
            else:
                # 剩下的是 archive
                if entry.memory_type == "user":
                    raise MemoryDreamFailure(
                        "user_memory_protected",
                        "Dream不能直接archive user Memory",
                        retryable=False,
                    )
            mutated_ids.append(operation.item_id)

        if len(mutated_ids) != len(set(mutated_ids)):
            raise MemoryDreamFailure(
                "operation_overlap",
                "同一Memory不能在一个Dream操作集中被修改多次",
                retryable=False,
            )
        if supersede_targets.intersection(mutated_ids):
            raise MemoryDreamFailure(
                "operation_dependency_invalid",
                "supersede目标不能在同一操作集中被修改",
                retryable=False,
            )
        # 加锁后的 Item 必须仍与快照一致；不一致说明模型调用期间被并发修改，可重试。
        for item_id, item in items_by_id.items():
            entry = entries_by_id[item_id]
            if (
                item.status != "active"
                or item.version != entry.version
                or MemoryScope(item.scope_kind, item.scope_id) != entry.scope
            ):
                raise MemoryDreamFailure(
                    "item_version_mismatch",
                    "锁定Item与Dream快照版本不一致",
                    retryable=True,
                )

    @staticmethod
    def _validate_stable_key(
        proposed_key: str,
        entry: MemoryDreamEntry,
        active_keys: set[tuple[MemoryScope, str]],
    ) -> None:
        """memory_key 不允许改动；占用了别人的 key 时报冲突，否则报不可修改。"""
        if proposed_key == entry.memory_key:
            return
        if (entry.scope, proposed_key) in active_keys:
            raise MemoryDreamFailure(
                "memory_key_conflict",
                "Dream目标memory_key已被其他active Memory占用",
                retryable=False,
            )
        raise MemoryDreamFailure(
            "memory_key_immutable",
            "memory_key是稳定业务标识，Dream不能修改",
            retryable=False,
        )

    async def _apply_merge(
        self,
        job_id: UUID,
        worker_id: str,
        space: MemorySpaceRecord,
        operation: DreamMergeOperation,
        entries_by_id: dict[UUID, MemoryDreamEntry],
        items_by_id: dict[UUID, MemoryItemRecord],
        audit_changes: list[_DreamAuditChange],
    ) -> None:
        survivor_id = operation.source_ids[0]
        survivor = await self._update_content(
            space,
            items_by_id[survivor_id],
            operation.target,
        )
        survivor_revision = await self._create_dream_revision(
            job_id,
            worker_id,
            space,
            survivor,
            workspace_id=space.workspace_id,
            user_id=space.user_id,
        )
        audit_changes.append(
            self._audit_change(
                "merge",
                entries_by_id[survivor_id],
                survivor,
                survivor_revision,
                operation.source_ids[1:],
            )
        )

        for source_id in operation.source_ids[1:]:
            await self._apply_state_change(
                job_id,
                worker_id,
                space,
                item=items_by_id[source_id],
                before=entries_by_id[source_id],
                action="merge",
                status="superseded",
                superseded_by_id=survivor_id,
                related_item_ids=[survivor_id],
                audit_changes=audit_changes,
            )

    async def _apply_update(
        self,
        job_id: UUID,
        worker_id: str,
        space: MemorySpaceRecord,
        operation: DreamUpdateOperation,
        entries_by_id: dict[UUID, MemoryDreamEntry],
        items_by_id: dict[UUID, MemoryItemRecord],
        audit_changes: list[_DreamAuditChange],
    ) -> None:
        item = await self._update_content(
            space,
            items_by_id[operation.item_id],
            operation.target,
        )
        revision = await self._create_dream_revision(
            job_id,
            worker_id,
            space,
            item,
            workspace_id=space.workspace_id,
            user_id=space.user_id,
        )
        audit_changes.append(
            self._audit_change(
                "update",
                entries_by_id[item.id],
                item,
                revision,
                [],
            )
        )

    async def _update_content(
        self,
        space: MemorySpaceRecord,
        item: MemoryItemRecord,
        target: DreamMemoryTarget,
    ) -> MemoryItemRecord:
        return await self.memory_repo.update_item(
            space.workspace_id,
            space.user_id,
            space,
            item,
            memory_type=target.type,
            name=target.name,
            description=target.description,
            body=target.body,
        )

    async def _apply_state_change(
        self,
        job_id: UUID,
        worker_id: str,
        space: MemorySpaceRecord,
        *,
        item: MemoryItemRecord,
        before: MemoryDreamEntry,
        action: Literal["merge", "supersede", "archive"],
        status: Literal["superseded", "archived"],
        superseded_by_id: UUID | None,
        related_item_ids: list[UUID],
        audit_changes: list[_DreamAuditChange],
    ) -> None:
        item = await self.memory_repo.update_item_state(
            space.workspace_id,
            space.user_id,
            space,
            item,
            status=status,
            superseded_by_id=superseded_by_id,
        )
        revision = await self._create_dream_revision(
            job_id,
            worker_id,
            space,
            item,
            workspace_id=space.workspace_id,
            user_id=space.user_id,
        )
        audit_changes.append(self._audit_change(action, before, item, revision, related_item_ids))

    async def _create_dream_revision(
        self,
        run_id: UUID,
        actor_id: str,
        space: MemorySpaceRecord,
        item: MemoryItemRecord,
        *,
        workspace_id: UUID,
        user_id: UUID,
    ) -> MemoryRevisionRecord:
        # actor_id 截断到列宽 String(120)。
        revision = await self.memory_repo.create_revision(
            workspace_id,
            user_id,
            space,
            item,
            actor_type="dream",
            actor_id=actor_id[:120],
            run_id=run_id,
        )
        await self.memory_repo.create_source(
            workspace_id,
            user_id,
            space=space,
            item=item,
            revision=revision,
            source_kind="dream",
        )
        return revision

    @staticmethod
    def _audit_change(
        action: Literal["merge", "update", "supersede", "archive"],
        before: MemoryDreamEntry,
        item: MemoryItemRecord,
        revision: MemoryRevisionRecord,
        related_item_ids: list[UUID],
    ) -> _DreamAuditChange:
        # Dream 只处理 active Item，前置状态固定为 active 且没有替代关系。
        audit_data = {
            "action": action,
            "item_id": item.id,
            "related_item_ids": related_item_ids,
            "before_revision_id": before.revision_id,
            "before_version": before.version,
            "before_status": "active",
            "before_superseded_by_id": None,
            "after_revision_id": revision.id,
            "after_version": item.version,
            "after_status": item.status,
            "after_superseded_by_id": item.superseded_by_id,
        }
        return _DreamAuditChange.model_validate(audit_data)

    @classmethod
    def scoped_prompts(
        cls, entries: tuple[MemoryDreamEntry, ...],
    ) -> tuple[tuple[frozenset[UUID], str], ...]:
        """每个范围独立生成模型输入和允许引用的 ID，优先整理有更多合并机会的范围。"""
        groups: dict[MemoryScope, list[MemoryDreamEntry]] = {}
        for entry in entries:
            if entry.scope == UNASSIGNED_SCOPE:
                continue
            groups.setdefault(entry.scope, []).append(entry)

        prompts: list[tuple[frozenset[UUID], str]] = []
        remaining = policy.DREAM_MAX_INPUT_CHARS
        for group in sorted(groups.values(), key=len, reverse=True):
            prompt = json.dumps(cls._prompt_payload(group), ensure_ascii=False)
            remaining -= len(prompt)
            if remaining < 0:
                raise MemoryDreamFailure(
                    "dream_input_too_large",
                    "Dream输入超过配置上限，不能静默遗漏active Memory",
                    retryable=False,
                )
            allowed_ids = frozenset(entry.item_id for entry in group)
            prompts.append((allowed_ids, prompt))
        return tuple(prompts)

    @staticmethod
    def _prompt_payload(entries: list[MemoryDreamEntry]) -> dict[str, Any]:
        """生成单个范围内的整理材料。"""
        active_memories: list[dict[str, Any]] = []
        for entry in entries:
            last_used_at = None
            if entry.last_used_at is not None:
                last_used_at = entry.last_used_at.isoformat()
            active_memories.append(
                {
                    "item_id": str(entry.item_id),
                    "revision_id": str(entry.revision_id),
                    "version": entry.version,
                    "memory_key": entry.memory_key,
                    "type": entry.memory_type,
                    "name": entry.name,
                    "description": entry.description,
                    "body": entry.body,
                    "source_kind": entry.source_kind,
                    "last_used_at": last_used_at,
                    "use_count": entry.use_count,
                }
            )
        return {"active_memories": active_memories}


# ---------- 数据库操作：HTTP 接口经 AsyncSession 直接执行，交回值对象 ----------


async def rollback_dream_by_user(
    db: AsyncSession,
    workspace_id: UUID,
    user_id: UUID,
    dream_job_id: UUID,
    expected_after_catalog_version: int,
) -> MemoryDreamRollbackResponse:
    """按审计快照回滚一次已完成的 Dream；Catalog 版本与预期不符时报冲突。"""
    result = await MemoryDreamService(db).rollback_dream_for_api(
        workspace_id,
        user_id,
        dream_job_id,
        expected_after_catalog_version=expected_after_catalog_version,
        actor_id=f"user:{user_id}",
    )
    return MemoryDreamRollbackResponse(
        dream_job_id=dream_job_id,
        restored_item_ids=list(result.restored_item_ids),
        rolled_back_catalog_version=result.rolled_back_catalog_version,
        catalog_version=result.catalog_version,
    )
