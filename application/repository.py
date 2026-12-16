"""应用域的持久化操作。"""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased
from sqlalchemy.sql import Select

from application.build_types import BuildClaim
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationDraftRevisionRecord,
    ApplicationRecord,
    ApplicationRuntimeRecord,
    ApplicationVersionRecord,
)


class ApplicationRepository:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db

    async def add_application(self, application: ApplicationRecord) -> None:
        self.db.add(application)
        await self.db.flush()

    async def get_runtime(self, application_id: UUID) -> ApplicationRuntimeRecord | None:
        return await self.db.scalar(
            select(ApplicationRuntimeRecord).where(
                ApplicationRuntimeRecord.application_id == application_id
            )
        )

    async def get_build(
        self, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildRecord | None:
        return await self.db.scalar(
            select(ApplicationBuildRecord).where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.id == build_id,
            )
        )

    async def get_artifact(
        self, application_id: UUID, artifact_id: UUID, *, kind: str | None = None
    ) -> ApplicationArtifactRecord | None:
        stmt = select(ApplicationArtifactRecord).where(
            ApplicationArtifactRecord.application_id == application_id,
            ApplicationArtifactRecord.id == artifact_id,
        )
        if kind is not None:
            stmt = stmt.where(ApplicationArtifactRecord.kind == kind)
        return await self.db.scalar(stmt)

    async def get_template_build(self, application_id: UUID) -> ApplicationBuildRecord | None:
        return await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.revision_id.is_(None),
            )
            .order_by(ApplicationBuildRecord.id)
            .limit(1)
        )

    async def get_template_source(self, application_id: UUID) -> ApplicationArtifactRecord | None:
        return await self.db.scalar(
            select(ApplicationArtifactRecord)
            .join(
                ApplicationBuildRecord,
                and_(
                    ApplicationBuildRecord.application_id == ApplicationArtifactRecord.application_id,
                    ApplicationBuildRecord.source_artifact_id == ApplicationArtifactRecord.id,
                ),
            )
            .where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.revision_id.is_(None),
                ApplicationBuildRecord.source_artifact_id.is_not(None),
            )
            .order_by(ApplicationBuildRecord.id)
            .limit(1)
        )

    async def enqueue_build(
        self,
        application_id: UUID,
        revision_id: UUID | None,
        input_hash: str,
        toolchain: dict[str, Any],
    ) -> ApplicationBuildRecord:
        """在调用方事务中登记构建任务与运行状态，不提交事务。"""
        application = await self.db.scalar(
            select(ApplicationRecord).where(ApplicationRecord.id == application_id)
        )
        if application is None:
            raise RuntimeError("排队构建时应用记录不存在")
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_id == application_id)
            .with_for_update()
        )
        now = datetime.now(UTC)
        await self.db.execute(
            update(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.status.in_(("queued", "running")),
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .values(
                status="failed",
                phase=None,
                error_code="build_superseded",
                error_message="已有更新的应用修订，已跳过此构建",
                started_at=func.coalesce(ApplicationBuildRecord.started_at, now),
                finished_at=now,
                lease_owner=None,
                lease_token=None,
                lease_expires_at=None,
            )
        )
        build = ApplicationBuildRecord(
            application_id=application_id,
            revision_id=revision_id,
            input_hash=input_hash,
            toolchain=toolchain,
        )
        self.db.add(build)
        await self.db.flush()
        if runtime is None:
            runtime = ApplicationRuntimeRecord(
                application_id=application_id,
                latest_build_id=build.id,
                target_revision_id=revision_id,
                status="queued",
                phase=None,
                error_code=None,
                error_message=None,
            )
            self.db.add(runtime)
        else:
            runtime.latest_build_id = build.id
            runtime.target_revision_id = revision_id
            runtime.status = "queued"
            runtime.phase = None
            runtime.error_code = None
            runtime.error_message = None
        await self.db.flush()
        return build

    async def retry_failed_build(
        self, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildRecord | None:
        """复制当前失败构建的固定输入并排队重试，不提交调用方事务。"""
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_id == application_id)
            .with_for_update()
        )
        if runtime is None or runtime.latest_build_id != build_id:
            return None
        original = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.application_id == application_id,
                ApplicationBuildRecord.id == build_id,
                ApplicationBuildRecord.status == "failed",
                ApplicationBuildRecord.is_deleted.is_(False),
            )
            .with_for_update()
        )
        if original is None:
            return None
        application = await self.db.scalar(
            select(ApplicationRecord).where(ApplicationRecord.id == application_id)
        )
        if application is None:
            raise RuntimeError("重试构建时应用记录不存在")
        retried = ApplicationBuildRecord(
            application_id=application_id,
            revision_id=original.revision_id,
            input_hash=original.input_hash,
            toolchain=dict(original.toolchain),
            source_artifact_id=original.source_artifact_id,
        )
        self.db.add(retried)
        await self.db.flush()
        runtime.latest_build_id = retried.id
        runtime.target_revision_id = retried.revision_id
        runtime.status = "queued"
        runtime.phase = None
        runtime.error_code = None
        runtime.error_message = None
        await self.db.flush()
        return retried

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
        self, owner: str, lease_seconds: int, build_id: UUID
    ) -> BuildClaim | None:
        # 先锁运行状态，再锁指定构建，保持与入队和收尾相同的锁顺序。
        stmt = (
            select(ApplicationRuntimeRecord, ApplicationRecord.workspace_id)
            .join(ApplicationRecord, ApplicationRecord.id == ApplicationRuntimeRecord.application_id)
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
                ApplicationBuildRecord.application_id == runtime.application_id,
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
                ApplicationBuildRecord.application_id == locked_build.application_id,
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
        locked_build.lease_owner = owner
        locked_build.lease_token = token
        locked_build.lease_expires_at = claim_time + timedelta(seconds=lease_seconds)
        locked_build.started_at = locked_build.started_at or claim_time
        locked_build.finished_at = None
        locked_build.error_code = None
        locked_build.error_message = None
        runtime.status = "building"
        runtime.phase = "creating_sandbox"
        runtime.error_code = None
        runtime.error_message = None
        await self.db.flush()
        return BuildClaim(
            application_id=locked_build.application_id,
            workspace_id=workspace_id,
            build_id=locked_build.id,
            revision_id=locked_build.revision_id,
            token=token,
            toolchain=dict(locked_build.toolchain),
        )

    async def update_build_phase(
        self, claim: BuildClaim, phase: str, lease_seconds: int
    ) -> bool:
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_id == claim.application_id)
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
        if build is None:
            return False
        build.phase = phase
        build.lease_expires_at = now + timedelta(seconds=lease_seconds)
        if runtime is not None and runtime.latest_build_id == claim.build_id:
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
        return result.rowcount == 1

    async def set_template_source(
        self, claim: BuildClaim, digest: str, key: str, size: int
    ) -> bool:
        await self.db.scalar(
            select(ApplicationRuntimeRecord.application_id)
            .where(ApplicationRuntimeRecord.application_id == claim.application_id)
            .with_for_update()
        )
        build = await self.db.scalar(
            select(ApplicationBuildRecord)
            .where(
                ApplicationBuildRecord.id == claim.build_id,
                ApplicationBuildRecord.application_id == claim.application_id,
                ApplicationBuildRecord.revision_id.is_(None),
                ApplicationBuildRecord.status == "running",
                ApplicationBuildRecord.lease_token == claim.token,
                ApplicationBuildRecord.lease_expires_at > datetime.now(UTC),
            )
            .with_for_update()
        )
        if build is None:
            return False
        source = await self.add_source(claim.application_id, digest, key, size)
        build.source_artifact_id = source.id
        await self.db.flush()
        return True

    async def complete_build(
        self, claim: BuildClaim, digest: str, key: str, size_bytes: int
    ) -> bool:
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_id == claim.application_id)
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
        if build is None:
            return False
        artifact = await self._add_frontend_artifact(claim.application_id, digest, key, size_bytes)
        build.output_artifact_id = artifact.id
        build.status = "succeeded"
        build.phase = None
        build.error_code = None
        build.error_message = None
        build.lease_owner = None
        build.lease_token = None
        build.lease_expires_at = None
        build.finished_at = now
        if runtime is not None and runtime.latest_build_id == claim.build_id:
            runtime.candidate_artifact_id = artifact.id
            runtime.candidate_build_id = claim.build_id
            runtime.status = "candidate_ready"
            runtime.phase = None
            runtime.error_code = None
            runtime.error_message = None
        await self.db.flush()
        return True

    async def fail_build(self, claim: BuildClaim, code: str, message: str) -> bool:
        now = datetime.now(UTC)
        runtime = await self.db.scalar(
            select(ApplicationRuntimeRecord)
            .where(ApplicationRuntimeRecord.application_id == claim.application_id)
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
        if build is None:
            return False
        build.status = "failed"
        build.phase = None
        build.error_code = code
        build.error_message = message
        build.lease_owner = None
        build.lease_token = None
        build.lease_expires_at = None
        build.finished_at = now
        if runtime is not None and runtime.latest_build_id == claim.build_id:
            runtime.status = "failed"
            runtime.phase = None
            runtime.error_code = code
            runtime.error_message = message
        await self.db.flush()
        return True

    async def release_worker_claims(self, owner: str) -> int:
        claimed = list(
            await self.db.execute(
                select(ApplicationBuildRecord.id, ApplicationBuildRecord.application_id)
                .where(
                    ApplicationBuildRecord.lease_owner == owner,
                    ApplicationBuildRecord.status == "running",
                )
            )
        )
        if not claimed:
            return 0
        claimed_ids = [build_id for build_id, _ in claimed]
        application_ids = sorted({application_id for _, application_id in claimed})
        locked_runtime_rows = await self.db.scalars(
            select(ApplicationRuntimeRecord.application_id)
            .where(ApplicationRuntimeRecord.application_id.in_(application_ids))
            .order_by(ApplicationRuntimeRecord.application_id)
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

    async def _add_frontend_artifact(
        self, application_id: UUID, digest: str, key: str, size_bytes: int
    ) -> ApplicationArtifactRecord:
        stmt = (
            insert(ApplicationArtifactRecord)
            .values(
                application_id=application_id,
                kind="frontend",
                content_hash=digest,
                storage_key=key,
                size_bytes=size_bytes,
                entrypoint="index.html",
            )
            .on_conflict_do_nothing(constraint="uq_application_artifacts_content")
            .returning(ApplicationArtifactRecord)
        )
        artifact = await self.db.scalar(stmt)
        if artifact is not None:
            return artifact
        existing = await self.db.scalar(
            select(ApplicationArtifactRecord).where(
                ApplicationArtifactRecord.application_id == application_id,
                ApplicationArtifactRecord.kind == "frontend",
                ApplicationArtifactRecord.content_hash == digest,
            )
        )
        if existing is None:
            raise RuntimeError("未找到已登记的应用预览制品")
        return existing

    async def add_revision(
        self, application: ApplicationRecord, revision: ApplicationDraftRevisionRecord
    ) -> None:
        self.db.add(revision)
        await self.db.flush()
        application.draft_revision_id = revision.id
        await self.db.flush()
        await self.db.refresh(application, ["updated_at"])

    def _visible_applications(self, workspace_id: UUID, user_id: UUID) -> Select:
        draft = aliased(ApplicationDraftRevisionRecord)
        published = aliased(ApplicationDraftRevisionRecord)
        release_id = func.coalesce(
            published.ontology_release_id,
            draft.ontology_release_id,
            ApplicationRecord.initial_ontology_release_id,
        )
        return (
            select(ApplicationRecord, release_id.label("release_id"))
            .outerjoin(draft, draft.id == ApplicationRecord.draft_revision_id)
            .outerjoin(
                ApplicationVersionRecord,
                ApplicationVersionRecord.id == ApplicationRecord.current_version_id,
            )
            .outerjoin(published, published.id == ApplicationVersionRecord.revision_id)
            .where(
                ApplicationRecord.is_deleted.is_(False),
                ApplicationRecord.workspace_id == workspace_id,
                or_(
                    ApplicationRecord.developer_user_id == user_id,
                    and_(ApplicationRecord.visibility == "workspace", published.id.is_not(None)),
                ),
            )
        )

    async def list_visible(
        self,
        workspace_id: UUID,
        user_id: UUID,
        release_ids: list[UUID] | None,
        *,
        offset: int,
        limit: int,
    ) -> tuple[list[tuple[ApplicationRecord, UUID]], int]:
        stmt = self._visible_applications(workspace_id, user_id)
        if release_ids is not None:
            stmt = stmt.where(stmt.selected_columns.release_id.in_(release_ids))
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery()))
        stmt = stmt.order_by(ApplicationRecord.updated_at.desc(), ApplicationRecord.id.desc())
        rows = await self.db.execute(stmt.offset(offset).limit(limit))
        return [(application, release_id) for application, release_id in rows], total or 0

    async def get_visible(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> tuple[ApplicationRecord, UUID] | None:
        stmt = self._visible_applications(workspace_id, user_id)
        row = (
            await self.db.execute(stmt.where(ApplicationRecord.id == application_id))
        ).one_or_none()
        return (row[0], row[1]) if row is not None else None

    async def get_development_target(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, lock: bool = False
    ) -> ApplicationRecord | None:
        stmt = select(ApplicationRecord).where(
            ApplicationRecord.workspace_id == workspace_id,
            ApplicationRecord.id == application_id,
            ApplicationRecord.developer_user_id == user_id,
        )
        if lock:
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def get_revision(
        self, application_id: UUID, revision_id: UUID | None
    ) -> ApplicationDraftRevisionRecord | None:
        stmt = select(ApplicationDraftRevisionRecord).where(
            ApplicationDraftRevisionRecord.application_id == application_id,
            ApplicationDraftRevisionRecord.id == revision_id,
        )
        return await self.db.scalar(stmt)

    async def list_revisions(
        self, application_id: UUID, *, offset: int, limit: int
    ) -> tuple[list[ApplicationDraftRevisionRecord], int]:
        stmt = select(ApplicationDraftRevisionRecord).where(
            ApplicationDraftRevisionRecord.application_id == application_id,
            ApplicationDraftRevisionRecord.is_deleted.is_(False),
        )
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery()))
        stmt = stmt.order_by(ApplicationDraftRevisionRecord.revision_number.desc())
        records = await self.db.scalars(stmt.offset(offset).limit(limit))
        return list(records), total or 0

    async def get_source(
        self, application_id: UUID, artifact_id: UUID
    ) -> ApplicationArtifactRecord | None:
        stmt = select(ApplicationArtifactRecord).where(
            ApplicationArtifactRecord.application_id == application_id,
            ApplicationArtifactRecord.id == artifact_id,
            ApplicationArtifactRecord.kind == "source",
        )
        return await self.db.scalar(stmt)

    async def find_source(
        self, application_id: UUID, digest: str
    ) -> ApplicationArtifactRecord | None:
        stmt = select(ApplicationArtifactRecord).where(
            ApplicationArtifactRecord.application_id == application_id,
            ApplicationArtifactRecord.content_hash == digest,
            ApplicationArtifactRecord.kind == "source",
        )
        return await self.db.scalar(stmt)

    async def add_source(
        self, application_id: UUID, digest: str, key: str, size: int
    ) -> ApplicationArtifactRecord:
        stmt = (
            insert(ApplicationArtifactRecord)
            .values(
                application_id=application_id,
                kind="source",
                content_hash=digest,
                storage_key=key,
                size_bytes=size,
            )
            .on_conflict_do_nothing(constraint="uq_application_artifacts_content")
            .returning(ApplicationArtifactRecord)
        )
        created = await self.db.scalar(stmt)
        if created is not None:
            return created
        # 并行上传相同源码时，唯一约束保留先提交的制品。
        existing = await self.find_source(application_id, digest)
        if existing is None:
            raise RuntimeError("未找到已登记的应用源码制品")
        return existing
