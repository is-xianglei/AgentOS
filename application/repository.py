"""应用域的持久化操作。"""

from collections.abc import Collection
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

from sqlalchemy import CursorResult, and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import Select

from application.build_types import BuildClaim
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationReleaseEventRecord,
    ApplicationRuntimeRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionOntologyBindingRecord,
    ApplicationVersionRecord,
    ApplicationWorkspaceRecord,
)


@dataclass(frozen=True)
class ApplicationSessionVersion:
    application_id: UUID
    version_id: UUID
    version_type: str
    can_develop: bool


class ApplicationRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def add_application(self, application: ApplicationRecord) -> None:
        self.db.add(application)
        await self.db.flush()

    async def get_workspace(
        self, version_id: UUID, *, lock: bool = False
    ) -> ApplicationWorkspaceRecord | None:
        stmt = select(ApplicationWorkspaceRecord).where(
            ApplicationWorkspaceRecord.application_version_id == version_id,
            ApplicationWorkspaceRecord.is_deleted.is_(False),
        )
        if lock:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def add_workspace(self, version_id: UUID, sequence: int) -> ApplicationWorkspaceRecord:
        row = ApplicationWorkspaceRecord(application_version_id=version_id, edit_sequence=sequence)
        self.db.add(row)
        await self.db.flush()
        return row

    async def lock_workspace_operation(
        self, row_id: UUID, operation_id: UUID, *, cleanup: bool = False
    ) -> ApplicationWorkspaceRecord | None:
        record = ApplicationWorkspaceRecord
        stmt = (
            select(record)
            .where(
                record.id == row_id,
                record.operation_id == operation_id,
                record.operation_deadline > func.clock_timestamp(),
                record.is_deleted.is_(cleanup),
            )
            .with_for_update()
            .execution_options(include_deleted=cleanup, populate_existing=True)
        )
        return await self.db.scalar(stmt)

    async def next_workspace_cleanup(self) -> ApplicationWorkspaceRecord | None:
        record = ApplicationWorkspaceRecord
        stmt = (
            select(record)
            .where(
                record.is_deleted.is_(True),
                record.cleaned_at.is_(None),
                or_(record.operation_deadline.is_(None), record.operation_deadline <= func.now()),
            )
            .order_by(record.deleted_at, record.id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .execution_options(include_deleted=True)
        )
        return await self.db.scalar(stmt)

    async def workspace_clock(self) -> datetime:
        # 各工作节点用同一时钟判定租约，不能依赖本机时间同步。
        result = await self.db.execute(select(func.clock_timestamp()))
        return result.scalar_one()

    async def has_child_versions(self, version_id: UUID) -> bool:
        children = select(ApplicationVersionRecord.id).where(
            ApplicationVersionRecord.base_version_id == version_id,
            ApplicationVersionRecord.is_deleted.is_(False),
        )
        return bool(await self.db.scalar(select(children.exists())))

    async def lock_drafts(self, application_id: UUID) -> list[ApplicationVersionRecord]:
        version_stmt = (
            select(ApplicationVersionRecord)
            .where(
                ApplicationVersionRecord.application_id == application_id,
                ApplicationVersionRecord.version_type == "draft",
                ApplicationVersionRecord.is_deleted.is_(False),
            )
            .order_by(ApplicationVersionRecord.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(version_stmt))

    async def delete_drafts(
        self,
        versions: list[ApplicationVersionRecord],
        deleted_at: datetime,
        *,
        deleting_application: bool,
    ) -> None:
        """调用方已锁定应用和待删草稿，按工作区、运行状态、构建的顺序停用预览。"""
        if not versions:
            return
        version_ids = [version.id for version in versions]
        error_code = "application_deleted" if deleting_application else "application_version_deleted"
        reason = "应用已删除" if deleting_application else "开发分支已删除"

        # 退役工作区时保留租约，等在途工具结束或失租再卸载。
        retire = (
            update(ApplicationWorkspaceRecord)
            .where(
                ApplicationWorkspaceRecord.application_version_id.in_(version_ids),
                ApplicationWorkspaceRecord.is_deleted.is_(False),
            )
            .values(is_deleted=True, deleted_at=deleted_at)
        )
        await self.db.execute(retire)

        runtime_stmt = (
            select(ApplicationRuntimeRecord)
            .where(
                ApplicationRuntimeRecord.application_version_id.in_(version_ids),
                ApplicationRuntimeRecord.is_deleted.is_(False),
            )
            .order_by(ApplicationRuntimeRecord.application_version_id)
            .with_for_update(of=ApplicationRuntimeRecord)
            .execution_options(populate_existing=True)
        )
        runtimes = list(await self.db.scalars(runtime_stmt))

        build_stmt = (
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_version_id.in_(version_ids),
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .order_by(ApplicationBuildRecord.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        builds = list(await self.db.scalars(build_stmt))

        for build in builds:
            if build.status in {"queued", "running"}:
                build.status = "failed"
                build.phase = None
                build.error_code = error_code
                build.error_message = f"{reason}，构建已取消"
                build.started_at = build.started_at or deleted_at
                build.finished_at = deleted_at
                build.lease_owner = None
                build.lease_token = None
                build.lease_expires_at = None
            build.is_deleted = True
            build.deleted_at = deleted_at

        for runtime in runtimes:
            runtime.status = "failed"
            runtime.phase = None
            runtime.candidate_build_id = None
            runtime.error_code = error_code
            runtime.error_message = f"{reason}，预览运行已停用"
            runtime.is_deleted = True
            runtime.deleted_at = deleted_at

        # 整应用删除保留历史会话及原绑定。单独移除分支时随草稿解除绑定。
        if not deleting_application:
            binding = ApplicationVersionOntologyBindingRecord
            unbind = (
                update(binding)
                .where(
                    binding.application_version_id.in_(version_ids),
                    binding.is_deleted.is_(False),
                )
                .values(is_deleted=True, deleted_at=deleted_at)
            )
            await self.db.execute(unbind)
        for version in versions:
            version.is_deleted = True
            version.deleted_at = deleted_at

        await self.db.flush()

    async def get_runtime(
        self, version_id: UUID, *, lock: bool = False
    ) -> ApplicationRuntimeRecord | None:
        stmt = select(ApplicationRuntimeRecord).where(
            ApplicationRuntimeRecord.application_version_id == version_id
        )
        if lock:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def get_build(
        self, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildRecord | None:
        return await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.id == build_id,
            )
        )

    async def get_build_with_version(
        self, application_id: UUID, version_id: UUID, build_id: UUID
    ) -> tuple[ApplicationBuildRecord, ApplicationVersionRecord, UUID | None] | None:
        """同一查询读取构建、编辑序号和最新构建指针。"""
        build = ApplicationBuildRecord
        version = ApplicationVersionRecord
        runtime = ApplicationRuntimeRecord
        stmt = (
            select(build, version, runtime.latest_build_id)
            .join(version, version.id == build.application_version_id)
            .outerjoin(runtime, runtime.application_version_id == version.id)
            .where(
                build.id == build_id,
                build.application_id == application_id,
                build.application_version_id == version_id,
            )
            .execution_options(populate_existing=True)
        )
        row = (await self.db.execute(stmt)).tuples().one_or_none()
        if row is None:
            return None
        record, current_version, latest_build_id = row
        return record, current_version, latest_build_id

    async def retain_preview(self, application_id: UUID, build_id: UUID) -> None:
        """签发开发预览票据时延长构建寿命，与回收方串行。"""
        build = ApplicationBuildRecord
        stmt = (
            update(build)
            .where(
                build.application_id == application_id,
                build.id == build_id,
                build.status == "succeeded",
                build.is_deleted.is_(False),
            )
            .values(updated_at=func.clock_timestamp())
        )
        await self.db.execute(stmt)

    async def get_artifact(
        self, artifact_id: UUID, *, kind: str, lock: bool = False
    ) -> ApplicationArtifactRecord | None:
        stmt = select(ApplicationArtifactRecord).where(
            ApplicationArtifactRecord.id == artifact_id, ApplicationArtifactRecord.kind == kind
        )
        if lock:
            # 允许不同草稿复用同一内容，同时阻止回收方在引用提交之前取得排他锁。
            stmt = stmt.with_for_update(read=True, key_share=True)
        return await self.db.scalar(stmt)

    async def register_artifact(
        self, kind: str, digest: str, key: str, size: int
    ) -> ApplicationArtifactRecord:
        stmt = insert(ApplicationArtifactRecord).values(
            kind=kind,
            content_hash=digest,
            storage_key=key,
            size_bytes=size,
            entrypoint="index.html" if kind == "frontend" else None,
        )
        # 同哈希上传先锁记录再写对象。即使复用旧制品，也要覆盖本次上传的授权窗口。
        renew = {"updated_at": func.clock_timestamp(), "is_deleted": False, "deleted_at": None}
        stmt = stmt.on_conflict_do_update(constraint="uq_application_artifacts_content", set_=renew)
        returning = stmt.returning(ApplicationArtifactRecord).execution_options(
            populate_existing=True
        )
        return (await self.db.execute(returning)).scalar_one()

    async def recover_artifacts(self, kind: str, objects: dict[str, tuple[str, int]]) -> int:
        """只补齐缺失元数据。已删除记录和扫描期间并发登记的记录都以数据库为准。"""
        if not objects:
            return 0
        artifact = ApplicationArtifactRecord
        known = (
            select(artifact.content_hash)
            .where(artifact.kind == kind, artifact.content_hash.in_(list(objects)))
            .execution_options(include_deleted=True)
        )
        missing = objects.keys() - set(await self.db.scalars(known))
        if not missing:
            return 0
        rows = []
        for digest in sorted(missing):
            key, size = objects[digest]
            row = {
                "kind": kind,
                "content_hash": digest,
                "storage_key": key,
                "size_bytes": size,
                "entrypoint": "index.html" if kind == "frontend" else None,
            }
            rows.append(row)
        # 补录时间作为保护期起点，后续周期再独立加锁复查引用。
        stmt = insert(artifact).values(rows)
        stmt = stmt.on_conflict_do_nothing(constraint="uq_application_artifacts_content")
        return len(list(await self.db.scalars(stmt.returning(artifact.id))))

    async def get_template(
        self, template_release_id: UUID
    ) -> ApplicationTemplateReleaseRecord | None:
        return await self.db.scalar(
            select(ApplicationTemplateReleaseRecord).where(
                ApplicationTemplateReleaseRecord.id == template_release_id
            )
        )

    async def find_template(
        self, name: str, number: str
    ) -> ApplicationTemplateReleaseRecord | None:
        return await self.db.scalar(
            select(ApplicationTemplateReleaseRecord).where(
                ApplicationTemplateReleaseRecord.template_name == name,
                ApplicationTemplateReleaseRecord.version_number == number,
            )
        )

    async def register_template(self, values: dict[str, Any]) -> ApplicationTemplateReleaseRecord:
        stmt = (
            insert(ApplicationTemplateReleaseRecord)
            .values(**values)
            .on_conflict_do_nothing(constraint="uq_application_template_release")
        )
        created = await self.db.scalar(stmt.returning(ApplicationTemplateReleaseRecord))
        if created is None:
            created = await self.find_template(values["template_name"], values["version_number"])
        if created is None:
            raise RuntimeError("模板发布版已停用")
        return created

    async def expire_builds(
        self, retention: timedelta, preview_grace: timedelta, limit: int
    ) -> int:
        """终态构建锁定后再查一次引用，防止发布或签发预览票据时误删。"""
        version = ApplicationVersionRecord
        runtime = ApplicationRuntimeRecord
        build = ApplicationBuildRecord
        pinned = select(version.id).where(
            version.id == build.application_version_id, version.build_id == build.id
        )
        visible = select(runtime.application_version_id).where(
            runtime.is_deleted.is_(False),
            runtime.application_version_id == build.application_version_id,
            or_(
                runtime.latest_build_id == build.id,
                runtime.active_build_id == build.id,
                runtime.candidate_build_id == build.id,
            ),
        )
        expired = and_(
            build.is_deleted.is_(False),
            build.status.in_(("succeeded", "failed")),
            build.finished_at < func.now() - retention,
            build.updated_at < func.now() - preview_grace,
            ~pinned.exists(),
            ~visible.exists(),
        )
        scan = (
            select(build.id)
            .where(expired)
            .order_by(build.finished_at, build.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(include_deleted=True)
        )
        ids = list(await self.db.scalars(scan))
        if not ids:
            return 0
        stmt = (
            update(build)
            .where(build.id.in_(ids), expired)
            .values(is_deleted=True, deleted_at=func.now())
            .execution_options(synchronize_session=False)
        )
        result = await self.db.execute(stmt)
        return cast(CursorResult[Any], result).rowcount

    def _unused_artifacts(self, grace: timedelta) -> Select[tuple[UUID]]:
        artifact = ApplicationArtifactRecord
        version = ApplicationVersionRecord
        template = ApplicationTemplateReleaseRecord
        build = ApplicationBuildRecord
        # 正式版本与模板长期保留。已淘汰的开发构建不再占用源码和静态制品。
        return (
            select(artifact.id)
            .where(
                artifact.is_deleted.is_(False),
                artifact.updated_at < func.now() - grace,
                ~select(template.id).where(template.source_artifact_id == artifact.id).exists(),
                ~select(version.id)
                .where(
                    version.source_artifact_id == artifact.id,
                    or_(version.is_deleted.is_(False), version.version_type == "release"),
                )
                .exists(),
                ~select(build.id)
                .where(
                    build.is_deleted.is_(False),
                    or_(
                        build.source_artifact_id == artifact.id,
                        build.output_artifact_id == artifact.id,
                    ),
                )
                .exists(),
            )
            .execution_options(include_deleted=True)
        )

    async def unused_artifact_ids(self, grace: timedelta, limit: int) -> list[UUID]:
        artifact = ApplicationArtifactRecord
        stmt = self._unused_artifacts(grace).order_by(artifact.updated_at, artifact.id).limit(limit)
        return list(await self.db.scalars(stmt))

    async def lock_unused_artifact(
        self, artifact_id: UUID, grace: timedelta
    ) -> ApplicationArtifactRecord | None:
        artifact = ApplicationArtifactRecord
        stmt = select(artifact).where(artifact.id == artifact_id).with_for_update(skip_locked=True)
        locked = await self.db.scalar(stmt.execution_options(populate_existing=True))
        if locked is None:
            return None
        # 加锁前刚完成的编辑可能已经提交，必须使用新的语句快照核对所有引用。
        check = self._unused_artifacts(grace).where(artifact.id == artifact_id)
        if await self.db.scalar(check) is None:
            return None
        return locked

    async def enqueue_build(self, build: ApplicationBuildRecord) -> ApplicationBuildRecord:
        """先锁住本版本的预览指针，其他草稿的任务可继续执行。"""
        runtime = await self.get_runtime(build.application_version_id, lock=True)
        if runtime is not None:
            latest = await self.get_build(build.application_id, runtime.latest_build_id)
            if (
                latest
                and latest.edit_sequence == build.edit_sequence
                and latest.input_hash == build.input_hash
                and latest.status != "failed"
            ):
                return latest
        now = datetime.now(UTC)
        await self.db.execute(
            update(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_version_id == build.application_version_id,
                ApplicationBuildRecord.status.in_(("queued", "running")),
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .values(
                status="failed",
                phase=None,
                error_code="build_superseded",
                error_message="草稿已更新，已跳过此构建",
                started_at=func.coalesce(ApplicationBuildRecord.started_at, now),
                finished_at=now,
                lease_owner=None,
                lease_token=None,
                lease_expires_at=None,
            )
        )
        self.db.add(build)
        await self.db.flush()
        if runtime is None:
            runtime = ApplicationRuntimeRecord(application_version_id=build.application_version_id)
            self.db.add(runtime)
        runtime.latest_build_id = build.id
        runtime.candidate_build_id = None
        runtime.status = "queued"
        runtime.phase = None
        runtime.error_code = None
        runtime.error_message = None
        await self.db.flush()
        return build

    async def build_retry_delay(self, build_id: UUID) -> float | None:
        """仅最新且尚未完成的构建需要等待当前租约或短时锁释放。"""
        stmt = (
            select(ApplicationBuildRecord)
            .join(
                ApplicationRuntimeRecord,
                ApplicationRuntimeRecord.latest_build_id == ApplicationBuildRecord.id,
            )
            .join(ApplicationRecord, ApplicationRecord.id == ApplicationBuildRecord.application_id)
            .where(
                ApplicationBuildRecord.id == build_id,
                ApplicationBuildRecord.status.in_(("queued", "running")),
            )
        )
        build = await self.db.scalar(stmt)
        if build is None:
            return None
        if build.lease_expires_at is None:
            return 5.0
        return max(1.0, (build.lease_expires_at - datetime.now(UTC)).total_seconds())

    async def due_build_ids(self, min_age: timedelta, limit: int) -> list[UUID]:
        """只补发超期未启动、租约已失效的最新构建，正常派发中的请求留给原消息。"""
        stmt = (
            select(ApplicationBuildRecord.id)
            .join(
                ApplicationRuntimeRecord,
                ApplicationRuntimeRecord.latest_build_id == ApplicationBuildRecord.id,
            )
            .join(ApplicationRecord, ApplicationRecord.id == ApplicationBuildRecord.application_id)
            .where(
                or_(
                    and_(
                        ApplicationBuildRecord.status == "queued",
                        ApplicationBuildRecord.created_at <= func.now() - min_age,
                    ),
                    and_(
                        ApplicationBuildRecord.status == "running",
                        ApplicationBuildRecord.lease_expires_at <= func.now(),
                    ),
                )
            )
            .order_by(ApplicationBuildRecord.created_at, ApplicationBuildRecord.id)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def claim_build(
        self, owner: str, lease_seconds: int, build_id: UUID, *, runtime_template_ref: str
    ) -> BuildClaim | None:
        # 先锁运行状态，再锁指定构建，保持与入队和收尾相同的锁顺序。
        stmt = (
            select(ApplicationRuntimeRecord, ApplicationRecord.workspace_id)
            .join(
                ApplicationVersionRecord,
                ApplicationVersionRecord.id == ApplicationRuntimeRecord.application_version_id,
            )
            .join(
                ApplicationRecord, ApplicationRecord.id == ApplicationVersionRecord.application_id
            )
            .where(ApplicationVersionRecord.version_type == "draft")
            .where(ApplicationRuntimeRecord.latest_build_id == build_id)
            .with_for_update(of=ApplicationRuntimeRecord, skip_locked=True)
            .execution_options(populate_existing=True)
        )
        row = (await self.db.execute(stmt)).first()
        if row is None:
            return None
        runtime, workspace_id = row
        locked_build = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_version_id == runtime.application_version_id,
                ApplicationBuildRecord.id == build_id,
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if locked_build is None or locked_build.status not in ("queued", "running"):
            return None
        claim_time = datetime.now(UTC)
        if (
            locked_build.status == "running"
            and locked_build.lease_expires_at is not None
            and locked_build.lease_expires_at > claim_time
        ):
            return None
        active_build = await self.db.scalar(
            select(ApplicationBuildRecord.id)
            .where(
                ApplicationBuildRecord.application_version_id
                == locked_build.application_version_id,
                ApplicationBuildRecord.id != build_id,
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_expires_at > claim_time,
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .limit(1)
            .with_for_update()
        )
        if active_build is not None:
            return None
        token = uuid4()
        locked_build.status = "running"
        locked_build.phase = "creating_sandbox"
        locked_build.runtime_template_ref = runtime_template_ref
        locked_build.lease_owner = owner
        locked_build.lease_token = token
        locked_build.lease_expires_at = claim_time + timedelta(seconds=lease_seconds)
        locked_build.started_at = locked_build.started_at or claim_time
        locked_build.finished_at = None
        locked_build.error_code = None
        locked_build.error_message = None
        locked_build.diagnostics = []
        runtime.status = "building"
        runtime.phase = "creating_sandbox"
        runtime.error_code = None
        runtime.error_message = None
        await self.db.flush()
        return BuildClaim(
            application_id=locked_build.application_id,
            workspace_id=workspace_id,
            build_id=locked_build.id,
            application_version_id=locked_build.application_version_id,
            source_artifact_id=locked_build.source_artifact_id,
            template_release_id=locked_build.template_release_id,
            edit_sequence=locked_build.edit_sequence,
            token=token,
            toolchain=dict(locked_build.toolchain),
        )

    async def update_build_phase(self, claim: BuildClaim, phase: str, lease_seconds: int) -> bool:
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_version_id == claim.application_version_id)
            .with_for_update()
        )
        build = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id == claim.build_id,
                ApplicationBuildRecord.application_id == claim.application_id,
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_token == claim.token,
                ApplicationBuildRecord.lease_expires_at > now,
            )
            .with_for_update()
        )
        if (
            build is None
            or runtime is None
            or runtime.latest_build_id != claim.build_id
            or build.edit_sequence != claim.edit_sequence
        ):
            return False
        build.phase = phase
        build.lease_expires_at = now + timedelta(seconds=lease_seconds)
        runtime.phase = phase
        await self.db.flush()
        return True

    async def renew_build_lease(self, claim: BuildClaim, lease_seconds: int) -> bool:
        now = datetime.now(UTC)
        result = await self.db.execute(
            update(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id == claim.build_id,
                ApplicationBuildRecord.application_id == claim.application_id,
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_token == claim.token,
                ApplicationBuildRecord.lease_expires_at > now,
            )
            .values(lease_expires_at=now + timedelta(seconds=lease_seconds))
        )
        return cast(CursorResult[Any], result).rowcount == 1

    async def complete_build(self, claim: BuildClaim, output_artifact_id: UUID) -> bool:
        output = await self.get_artifact(output_artifact_id, kind="frontend", lock=True)
        if output is None:
            return False
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_version_id == claim.application_version_id)
            .with_for_update()
        )
        build = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id == claim.build_id,
                ApplicationBuildRecord.application_id == claim.application_id,
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_token == claim.token,
                ApplicationBuildRecord.lease_expires_at > now,
            )
            .with_for_update()
        )
        if (
            build is None
            or runtime is None
            or runtime.latest_build_id != claim.build_id
            or build.edit_sequence != claim.edit_sequence
        ):
            return False
        build.output_artifact_id = output_artifact_id
        build.status = "succeeded"
        build.phase = None
        build.error_code = None
        build.error_message = None
        build.lease_owner = None
        build.lease_token = None
        build.lease_expires_at = None
        build.finished_at = now
        runtime.candidate_build_id = claim.build_id
        runtime.status = "candidate_ready"
        runtime.phase = None
        runtime.error_code = None
        runtime.error_message = None
        await self.db.flush()
        return True

    async def fail_build(
        self,
        claim: BuildClaim,
        code: str,
        message: str,
        diagnostics: list[dict[str, Any]] | None = None,
    ) -> bool:
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_version_id == claim.application_version_id)
            .with_for_update()
        )
        build = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id == claim.build_id,
                ApplicationBuildRecord.application_id == claim.application_id,
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_token == claim.token,
                ApplicationBuildRecord.lease_expires_at > now,
            )
            .with_for_update()
        )
        if (
            build is None
            or runtime is None
            or runtime.latest_build_id != claim.build_id
            or build.edit_sequence != claim.edit_sequence
        ):
            return False
        build.status = "failed"
        build.phase = None
        build.error_code = code
        build.error_message = message
        build.diagnostics = diagnostics or []
        build.lease_owner = None
        build.lease_token = None
        build.lease_expires_at = None
        build.finished_at = now
        runtime.status = "failed"
        runtime.phase = None
        runtime.error_code = code
        runtime.error_message = message
        await self.db.flush()
        return True

    async def release_worker_claims(self, owner: str) -> int:
        claimed = list(
            await self.db.execute(
                select(
                    ApplicationBuildRecord.id, ApplicationBuildRecord.application_version_id
                ).where(
                    ApplicationBuildRecord.lease_owner == owner,
                    ApplicationBuildRecord.status == "running",
                )
            )
        )
        if not claimed:
            return 0
        claimed_ids = [build_id for build_id, _ in claimed]
        application_version_ids = sorted(
            {application_version_id for _, application_version_id in claimed}
        )
        locked_runtime_rows = await self.db.scalars(
            select(ApplicationRuntimeRecord.application_version_id)
            .where(ApplicationRuntimeRecord.application_version_id.in_(application_version_ids))
            .order_by(ApplicationRuntimeRecord.application_version_id)
            .with_for_update()
        )
        locked_runtime_rows.all()
        result = await self.db.execute(
            update(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id.in_(claimed_ids),
                ApplicationBuildRecord.lease_owner == owner,
                ApplicationBuildRecord.status == "running",
            )
            .values(
                status="queued",
                phase=None,
                started_at=None,
                lease_owner=None,
                lease_token=None,
                lease_expires_at=None,
            )
            .returning(ApplicationBuildRecord.id)
        )
        released_build_ids = list(result.scalars())
        if not released_build_ids:
            return 0
        await self.db.execute(
            update(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.status == "building")
            .where(ApplicationRuntimeRecord.latest_build_id.in_(released_build_ids))
            .values(status="queued", phase=None)
        )
        return len(released_build_ids)

    async def get_development_target(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, lock: bool = False
    ) -> ApplicationRecord | None:
        stmt = select(ApplicationRecord).where(
            ApplicationRecord.workspace_id == workspace_id,
            ApplicationRecord.id == application_id,
            ApplicationRecord.developer_user_id == user_id,
        )
        if lock:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    def _visible(self, workspace_id: UUID, user_id: UUID) -> Select[tuple[ApplicationRecord]]:
        return select(ApplicationRecord).where(
            ApplicationRecord.workspace_id == workspace_id,
            or_(
                ApplicationRecord.developer_user_id == user_id,
                and_(
                    ApplicationRecord.visibility == "workspace",
                    ApplicationRecord.current_version_id.is_not(None),
                ),
            ),
        )

    async def get_visible(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, lock: bool = False
    ) -> ApplicationRecord | None:
        stmt = self._visible(workspace_id, user_id).where(ApplicationRecord.id == application_id)
        if lock:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def list_visible(
        self,
        workspace_id: UUID,
        user_id: UUID,
        release_ids: list[UUID] | None,
        *,
        offset: int,
        limit: int,
        application_id: UUID | None = None,
        application_ids: Collection[UUID] | None = None,
    ) -> tuple[list[tuple[ApplicationRecord, ApplicationVersionRecord, str | None]], int]:
        # 先选每个应用的一个可见版本，筛选、分页和展示绑定均使用同一版本。
        version = ApplicationVersionRecord
        binding = ApplicationVersionOntologyBindingRecord
        selected = select(version.id).where(
            version.application_id == ApplicationRecord.id,
            version.is_deleted.is_(False),
            or_(
                ApplicationRecord.developer_user_id == user_id,
                version.id == ApplicationRecord.current_version_id,
            ),
        )
        if release_ids is not None:
            selected = selected.join(binding, binding.application_version_id == version.id).where(
                binding.ontology_release_id.in_(release_ids), binding.is_deleted.is_(False)
            )
        selected = selected.order_by(
            (version.version_type == "draft").desc(),
            (version.id == ApplicationRecord.current_version_id).desc().nulls_last(),
            version.updated_at.desc(),
            version.id.desc(),
        )
        selected_id = selected.limit(1).correlate(ApplicationRecord).scalar_subquery()
        stmt = (
            self._visible(workspace_id, user_id)
            .add_columns(version)
            .join(version, version.id == selected_id)
        )
        if application_id is not None:
            stmt = stmt.where(ApplicationRecord.id == application_id)
        if application_ids is not None:
            stmt = stmt.where(ApplicationRecord.id.in_(application_ids))
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery()))
        # 展示版本可能是草稿或筛选命中的历史版，当前发布版始终按应用指针读取。
        current_release = aliased(ApplicationVersionRecord)
        rows = await self.db.execute(
            stmt.add_columns(current_release.version_number)
            .outerjoin(
                current_release,
                and_(
                    current_release.id == ApplicationRecord.current_version_id,
                    current_release.application_id == ApplicationRecord.id,
                    current_release.version_type == "release",
                ),
            )
            .order_by(ApplicationRecord.updated_at.desc(), ApplicationRecord.id.desc())
            .offset(offset)
            .limit(limit)
        )
        return [(app, record, number) for app, record, number in rows], total or 0

    async def get_version(
        self, application_id: UUID | None, version_id: UUID, *, lock: bool = False
    ) -> ApplicationVersionRecord | None:
        stmt = select(ApplicationVersionRecord).where(ApplicationVersionRecord.id == version_id)
        if application_id is not None:
            stmt = stmt.where(ApplicationVersionRecord.application_id == application_id)
        if lock:
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def session_version_types(
        self, application_id: UUID, *, published_only: bool
    ) -> dict[UUID, str]:
        """历史会话仍可关联此前发布的版本。"""
        version = ApplicationVersionRecord
        stmt = select(version.id, version.version_type).where(
            version.application_id == application_id
        )
        if published_only:
            stmt = stmt.where(version.version_type == "release")
        rows = await self.db.execute(stmt)
        return {version_id: version_type for version_id, version_type in rows}

    async def list_visible_session_versions(
        self, workspace_id: UUID, user_id: UUID, *, version_id: UUID | None = None
    ) -> list[ApplicationSessionVersion]:
        """查询应用会话可关联的版本，历史发布版仍可用于回看。"""
        version = ApplicationVersionRecord
        can_develop = ApplicationRecord.developer_user_id == user_id
        stmt = (
            self._visible(workspace_id, user_id)
            .join(version, version.application_id == ApplicationRecord.id)
            .where(
                ApplicationRecord.is_deleted.is_(False),
                version.is_deleted.is_(False),
                or_(can_develop, version.version_type == "release"),
            )
            .with_only_columns(ApplicationRecord.id, version.id, version.version_type, can_develop)
        )
        if version_id is not None:
            stmt = stmt.where(version.id == version_id)
        return [ApplicationSessionVersion(*row) for row in await self.db.execute(stmt)]

    async def visible_version_numbers(
        self, workspace_id: UUID, user_id: UUID, version_ids: set[UUID]
    ) -> dict[UUID, str]:
        """历史运行会话仍指向原发布版，草稿仅对开发者可见。"""
        version = ApplicationVersionRecord
        stmt = (
            self._visible(workspace_id, user_id)
            .join(version, version.application_id == ApplicationRecord.id)
            .where(
                version.id.in_(version_ids),
                version.version_number.is_not(None),
                or_(
                    version.version_type == "release",
                    ApplicationRecord.developer_user_id == user_id,
                ),
            )
            .with_only_columns(version.id, version.version_number, maintain_column_froms=True)
        )
        return {key: number for key, number in await self.db.execute(stmt)}

    async def number_in_use(self, application_id: UUID, number: str) -> bool:
        stmt = (
            select(ApplicationVersionRecord.id)
            .where(
                ApplicationVersionRecord.application_id == application_id,
                ApplicationVersionRecord.version_type == "release",
                ApplicationVersionRecord.version_number == number,
            )
            .execution_options(include_deleted=True)
        )
        return (await self.db.scalar(stmt)) is not None

    async def list_versions(
        self,
        application_id: UUID,
        *,
        version_type: str | None,
        visible_id: UUID | None,
        offset: int,
        limit: int,
    ) -> tuple[list[ApplicationVersionRecord], int]:
        stmt = select(ApplicationVersionRecord).where(
            ApplicationVersionRecord.application_id == application_id
        )
        if visible_id is not None:
            stmt = stmt.where(ApplicationVersionRecord.id == visible_id)
        if version_type:
            stmt = stmt.where(ApplicationVersionRecord.version_type == version_type)
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery()))
        stmt = stmt.order_by(
            ApplicationVersionRecord.updated_at.desc(), ApplicationVersionRecord.id.desc()
        )
        return list(await self.db.scalars(stmt.offset(offset).limit(limit))), total or 0

    async def bindings(self, version_ids: list[UUID]) -> dict[UUID, list[UUID]]:
        binding = ApplicationVersionOntologyBindingRecord
        stmt = (
            select(binding)
            .where(binding.application_version_id.in_(version_ids))
            .order_by(binding.ontology_release_id)
        )
        results: dict[UUID, list[UUID]] = {key: [] for key in version_ids}
        for row in await self.db.scalars(stmt):
            results[row.application_version_id].append(row.ontology_release_id)
        return results

    async def binding_ids(self, version_id: UUID) -> list[UUID]:
        bindings = await self.bindings([version_id])
        return bindings[version_id]

    async def latest_builds(self, version_ids: list[UUID]) -> dict[UUID, UUID]:
        stmt = select(ApplicationRuntimeRecord).where(
            ApplicationRuntimeRecord.application_version_id.in_(version_ids)
        )
        return {
            row.application_version_id: row.latest_build_id for row in await self.db.scalars(stmt)
        }

    async def save_version(
        self, version: ApplicationVersionRecord, release_ids: list[UUID]
    ) -> None:
        self.db.add(version)
        await self.db.flush()
        binding = ApplicationVersionOntologyBindingRecord
        stmt = (
            select(binding)
            .where(binding.application_version_id == version.id)
            .execution_options(include_deleted=True)
        )
        existing = {row.ontology_release_id: row for row in await self.db.scalars(stmt)}
        selected = set(release_ids)
        for release_id, row in existing.items():
            should_delete = release_id not in selected
            if row.is_deleted != should_delete:
                row.is_deleted = should_delete
                row.deleted_at = datetime.now(UTC) if should_delete else None
        for release_id in selected - existing.keys():
            self.db.add(binding(application_version_id=version.id, ontology_release_id=release_id))
        await self.db.flush()
        await self.db.refresh(version, attribute_names=["updated_at"])

    async def event_by_request(
        self, application_id: UUID, request_id: UUID
    ) -> ApplicationReleaseEventRecord | None:
        event = ApplicationReleaseEventRecord
        return await self.db.scalar(
            select(event).where(
                event.application_id == application_id, event.client_request_id == request_id
            )
        )

    async def list_events(
        self, application_id: UUID, *, offset: int, limit: int
    ) -> tuple[list[ApplicationReleaseEventRecord], int]:
        event = ApplicationReleaseEventRecord
        stmt = select(event).where(event.application_id == application_id)
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery()))
        rows = await self.db.scalars(
            stmt.order_by(event.created_at.desc(), event.id.desc()).offset(offset).limit(limit)
        )
        return list(rows), total or 0

    async def switch_release(
        self, application: ApplicationRecord, event: ApplicationReleaseEventRecord
    ) -> None:
        application.current_version_id = event.to_version_id
        application.visibility = event.to_visibility
        self.db.add(event)
        await self.db.flush()
        await self.db.refresh(application, attribute_names=["updated_at"])
