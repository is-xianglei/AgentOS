"""应用创建、读取与草稿修订事务。"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from application import actions
from application.build_types import BUILD_TOPIC, BuildClaim
from application.models import ApplicationDraftRevisionRecord, ApplicationRecord
from application.repository import ApplicationRepository
from application.schemas import (
    ApplicationBuildResponse,
    ApplicationCreateRequest,
    ApplicationDraftResponse,
    ApplicationDraftSaveRequest,
    ApplicationResponse,
    ApplicationRuntimeResponse,
    Page,
    SourceResponse,
)
from application.worker import application_toolchain, build_input_hash, initial_build_input_hash
from core.errors import AgentException
from database.tasks import defer_task
from ontology.service import OntologyService, ReleaseRef


@dataclass(frozen=True)
class ApplicationDevelopmentContext:
    """主 Agent 可编辑应用的最小上下文。"""

    application_id: UUID
    name: str
    draft_revision_id: UUID | None
    protected_files: tuple[str, ...]


class ApplicationService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = ApplicationRepository(db)
        self.ontology = OntologyService(db)

    async def _enqueue_build(
        self,
        application_id: UUID,
        revision_id: UUID | None,
        input_hash: str,
        toolchain: dict[str, Any],
    ) -> None:
        build = await self.repo.enqueue_build(application_id, revision_id, input_hash, toolchain)
        self._dispatch_build(build.id)

    def _dispatch_build(self, build_id: UUID, *, recovery_period: int | None = None) -> None:
        """构建与修订一同提交。投递失败时，恢复任务仍能从构建记录接手。"""
        payload = {"build_id": str(build_id)}
        msg_id = f"{BUILD_TOPIC}:{build_id}"
        if recovery_period is not None:
            msg_id += f":recover:{recovery_period}"
        defer_task(self.db, BUILD_TOPIC, payload, msg_id, recoverable=True)

    async def recover_builds(self, interval: int) -> None:
        """按恢复周期生成补发键，同一周期内多进程补发同一个构建时去重。"""
        period = int(datetime.now(UTC).timestamp()) // interval
        due_ids = await self.repo.due_build_ids(timedelta(seconds=interval), limit=20)
        for build_id in due_ids:
            self._dispatch_build(build_id, recovery_period=period)

    async def claim_build(
        self, owner: str, lease_seconds: int, build_id: UUID
    ) -> tuple[BuildClaim | None, float | None]:
        """消息只允许认领指定构建 ID。"""
        claim = await self.repo.claim_build(owner, lease_seconds, build_id)
        if claim is not None:
            return claim, None
        # 跳过锁定行或租约仍有效时需要延后重投。过期修订、终态和删除记录可以直接确认。
        return None, await self.repo.build_retry_delay(build_id)

    async def _require_release(self, workspace_id: UUID, release_id: UUID) -> ReleaseRef:
        details = await self.ontology.release_details(workspace_id, release_ids=[release_id])
        if release_id not in details:
            raise AgentException.message(
                "本体发布版不存在或不可用", status_code=404, error_code="ontology_release_not_found"
            )
        return details[release_id]

    async def _require_developer(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, lock: bool = False
    ) -> ApplicationRecord:
        application = await self.repo.get_development_target(
            workspace_id, user_id, application_id, lock=lock
        )
        if application is not None:
            return application
        if await self.repo.get_visible(workspace_id, user_id, application_id):
            raise AgentException.message(
                "只有应用开发者可以编辑应用",
                status_code=403,
                error_code="application_developer_required",
            )
        raise AgentException.message(
            "应用不存在", status_code=404, error_code="application_not_found"
        )

    async def _require_revision(
        self, application_id: UUID, revision_id: UUID | None
    ) -> ApplicationDraftRevisionRecord:
        revision = await self.repo.get_revision(application_id, revision_id)
        if revision is None:
            raise AgentException.message(
                "应用草稿修订不存在", status_code=404, error_code="application_revision_not_found"
            )
        return revision

    def _check_base_revision(
        self, application: ApplicationRecord, base_revision_id: UUID | None
    ) -> None:
        if application.draft_revision_id != base_revision_id:
            raise AgentException.message(
                "应用草稿已更新，请先读取最新修订",
                {
                    "current_revision_id": str(application.draft_revision_id)
                    if application.draft_revision_id
                    else None
                },
                status_code=409,
                error_code="application_revision_conflict",
            )

    def _view(
        self, application: ApplicationRecord, release: ReleaseRef, user_id: UUID
    ) -> ApplicationResponse:
        values = {
            "id": application.id,
            "workspace_id": application.workspace_id,
            "developer_user_id": application.developer_user_id,
            "name": application.name,
            "description": application.description,
            "visibility": application.visibility,
            "ontology_id": release.ontology_id,
            "ontology_release_id": release.release_id,
            "ontology_release_version": release.version_number,
            "current_version_id": application.current_version_id,
            "updated_at": application.updated_at,
        }
        if application.developer_user_id == user_id:
            values["draft_revision_id"] = application.draft_revision_id
        return ApplicationResponse.model_validate(values)

    async def create(
        self, workspace_id: UUID, user_id: UUID, payload: ApplicationCreateRequest
    ) -> ApplicationResponse:
        release = await self._require_release(workspace_id, payload.ontology_release_id)
        application = ApplicationRecord(
            workspace_id=workspace_id,
            developer_user_id=user_id,
            initial_ontology_release_id=payload.ontology_release_id,
            name=payload.name,
            description=payload.description,
        )
        await self.repo.add_application(application)
        await self._enqueue_build(
            application.id,
            None,
            initial_build_input_hash(),
            application_toolchain(),
        )
        return self._view(application, release, user_id)

    async def list_applications(
        self, workspace_id: UUID, user_id: UUID, *, ontology_id: UUID | None, page: int, page_size: int
    ) -> Page[ApplicationResponse]:
        release_ids = None
        if ontology_id is not None:
            release_ids = list(
                await self.ontology.release_owners(
                    workspace_id, ontology_id=ontology_id, include_deleted=True
                )
            )
        rows, total = await self.repo.list_visible(
            workspace_id,
            user_id,
            release_ids,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        details = await self.ontology.release_details(
            workspace_id,
            release_ids=[release_id for _, release_id in rows],
            include_deleted=True,
        )
        items = [
            self._view(application, details[release_id], user_id)
            for application, release_id in rows
        ]
        return Page[ApplicationResponse](items=items, total=total, page=page, page_size=page_size)

    async def get_application(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> ApplicationResponse:
        row = await self.repo.get_visible(workspace_id, user_id, application_id)
        if row is None:
            raise AgentException.message(
                "应用不存在", status_code=404, error_code="application_not_found"
            )
        application, release_id = row
        details = await self.ontology.release_details(
            workspace_id, release_ids=[release_id], include_deleted=True
        )
        return self._view(application, details[release_id], user_id)

    async def upload_source(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, source_data: bytes
    ) -> SourceResponse:
        await self._require_developer(workspace_id, user_id, application_id)
        template = await self.repo.get_template_build(application_id)
        if template is None:
            raise AgentException.message(
                "应用模板仍在初始化，请稍后上传源码",
                status_code=409,
                error_code="application_template_not_ready",
            )
        source = await actions.validate_source(workspace_id, source_data)
        actions.validate_protected_source(source_data, template.toolchain["protected_files"])
        record = await self.repo.find_source(application_id, source.digest)
        if record is None:
            await actions.store_source(source, source_data)
            record = await self.repo.add_source(
                application_id, source.digest, source.key, source.size
            )
        return SourceResponse.model_validate(record)

    async def get_development_context(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> ApplicationDevelopmentContext:
        application = await self._require_developer(workspace_id, user_id, application_id)
        template = await self.repo.get_template_build(application_id)
        if template is None:
            raise AgentException.message(
                "应用模板仍在初始化，请构建完成后再开始开发",
                status_code=409,
                error_code="application_template_not_ready",
            )
        protected_files = tuple(template.toolchain.get("protected_files", ()))
        if not protected_files:
            raise AgentException.message(
                "应用模板保护清单缺失，无法安全开启开发上下文",
                status_code=409,
                error_code="application_template_invalid",
            )
        return ApplicationDevelopmentContext(
            application_id=application.id,
            name=application.name,
            draft_revision_id=application.draft_revision_id,
            protected_files=protected_files,
        )

    async def get_development_source(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        revision_id: UUID | None,
    ) -> bytes:
        application = await self._require_developer(workspace_id, user_id, application_id)
        self._check_base_revision(application, revision_id)
        if revision_id is not None:
            revision = await self._require_revision(application_id, revision_id)
            artifact = await self.repo.get_source(application_id, revision.source_artifact_id)
        else:
            artifact = await self.repo.get_template_source(application_id)
        if artifact is None:
            raise AgentException.message(
                "应用模板源码尚未就绪",
                status_code=409,
                error_code="application_template_not_ready",
            )
        return await actions.read_source(workspace_id, artifact)

    async def save_development_source(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        base_revision_id: UUID | None,
        source_data: bytes,
        summary: str,
    ) -> ApplicationDraftResponse:
        application = await self._require_developer(
            workspace_id, user_id, application_id, lock=True
        )
        self._check_base_revision(application, base_revision_id)
        template = await self.repo.get_template_build(application_id)
        if template is None:
            raise AgentException.message(
                "应用模板仍在初始化，请稍后再保存修改",
                status_code=409,
                error_code="application_template_not_ready",
            )
        source = await actions.validate_source(workspace_id, source_data)
        actions.validate_protected_source(source_data, template.toolchain["protected_files"])
        record = await self.repo.find_source(application_id, source.digest)
        if record is None:
            await actions.store_source(source, source_data)
            record = await self.repo.add_source(
                application_id, source.digest, source.key, source.size
            )
        base = None
        if base_revision_id is not None:
            base = await self._require_revision(application_id, base_revision_id)
        revision = ApplicationDraftRevisionRecord(
            application_id=application_id,
            ontology_release_id=(
                application.initial_ontology_release_id if base is None else base.ontology_release_id
            ),
            revision_number=1 if base is None else base.revision_number + 1,
            parent_revision_id=None if base is None else base.id,
            source_artifact_id=record.id,
            definition={} if base is None else dict(base.definition),
            summary=summary,
            created_by_user_id=user_id,
        )
        await self.repo.add_revision(application, revision)
        toolchain = dict(template.toolchain)
        await self._enqueue_build(
            application_id,
            revision.id,
            build_input_hash(record.content_hash, toolchain),
            toolchain,
        )
        return ApplicationDraftResponse.model_validate(revision)

    async def get_draft(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> ApplicationDraftResponse:
        application = await self._require_developer(workspace_id, user_id, application_id)
        revision = await self._require_revision(application_id, application.draft_revision_id)
        return ApplicationDraftResponse.model_validate(revision)

    async def get_draft_revision(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, revision_id: UUID
    ) -> ApplicationDraftResponse:
        await self._require_developer(workspace_id, user_id, application_id)
        revision = await self._require_revision(application_id, revision_id)
        return ApplicationDraftResponse.model_validate(revision)

    async def list_draft_revisions(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, page: int, page_size: int
    ) -> Page[ApplicationDraftResponse]:
        await self._require_developer(workspace_id, user_id, application_id)
        rows, total = await self.repo.list_revisions(
            application_id,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        items = [ApplicationDraftResponse.model_validate(row) for row in rows]
        return Page[ApplicationDraftResponse](
            items=items, total=total, page=page, page_size=page_size
        )

    async def save_draft(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        payload: ApplicationDraftSaveRequest,
    ) -> ApplicationDraftResponse:
        application = await self._require_developer(
            workspace_id, user_id, application_id, lock=True
        )
        self._check_base_revision(application, payload.base_revision_id)
        base = None
        if payload.base_revision_id is not None:
            base = await self._require_revision(application_id, payload.base_revision_id)
        artifact = await self.repo.get_source(application_id, payload.source_artifact_id)
        if artifact is None:
            raise AgentException.message(
                "应用源码制品不存在", status_code=404, error_code="application_source_not_found"
            )
        template = await self.repo.get_template_build(application_id)
        if template is None:
            raise AgentException.message(
                "应用模板仍在初始化，请稍后保存草稿",
                status_code=409,
                error_code="application_template_not_ready",
            )
        source_data = await actions.read_source(workspace_id, artifact)
        actions.validate_protected_source(source_data, template.toolchain["protected_files"])
        release_id = (
            application.initial_ontology_release_id if base is None else base.ontology_release_id
        )
        if payload.ontology_release_id is not None and payload.ontology_release_id != release_id:
            target_release = await self._require_release(
                workspace_id, payload.ontology_release_id
            )
            owners = await self.ontology.release_owners(
                workspace_id, release_ids=[release_id], include_deleted=True
            )
            if target_release.ontology_id != owners[release_id]:
                raise AgentException.message(
                    "应用草稿只能切换到同一本体的发布版",
                    status_code=409,
                    error_code="application_ontology_mismatch",
                )
            release_id = payload.ontology_release_id
        revision = ApplicationDraftRevisionRecord(
            application_id=application_id,
            ontology_release_id=release_id,
            revision_number=1 if base is None else base.revision_number + 1,
            parent_revision_id=None if base is None else base.id,
            source_artifact_id=artifact.id,
            definition=payload.definition.model_dump(mode="json"),
            summary=payload.summary,
            created_by_user_id=user_id,
        )
        await self.repo.add_revision(application, revision)
        toolchain = dict(template.toolchain)
        await self._enqueue_build(
            application_id,
            revision.id,
            build_input_hash(artifact.content_hash, toolchain),
            toolchain,
        )
        return ApplicationDraftResponse.model_validate(revision)

    async def restore_draft(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        revision_id: UUID,
        base_revision_id: UUID,
    ) -> ApplicationDraftResponse:
        application = await self._require_developer(
            workspace_id, user_id, application_id, lock=True
        )
        self._check_base_revision(application, base_revision_id)
        base = await self._require_revision(application_id, base_revision_id)
        target = await self._require_revision(application_id, revision_id)
        artifact = await self.repo.get_source(application_id, target.source_artifact_id)
        if artifact is None:
            raise AgentException.message(
                "应用源码制品不存在", status_code=404, error_code="application_source_not_found"
            )
        template = await self.repo.get_template_build(application_id)
        if template is None:
            raise AgentException.message(
                "应用模板仍在初始化，请稍后恢复草稿",
                status_code=409,
                error_code="application_template_not_ready",
            )
        revision = ApplicationDraftRevisionRecord(
            application_id=application_id,
            ontology_release_id=target.ontology_release_id,
            revision_number=base.revision_number + 1,
            parent_revision_id=base.id,
            source_artifact_id=target.source_artifact_id,
            definition=dict(target.definition),
            summary=f"恢复草稿修订 {target.revision_number}",
            created_by_user_id=user_id,
        )
        await self.repo.add_revision(application, revision)
        toolchain = dict(template.toolchain)
        await self._enqueue_build(
            application_id,
            revision.id,
            build_input_hash(artifact.content_hash, toolchain),
            toolchain,
        )
        return ApplicationDraftResponse.model_validate(revision)

    async def get_runtime(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> ApplicationRuntimeResponse:
        await self._require_developer(workspace_id, user_id, application_id)
        runtime = await self.repo.get_runtime(application_id)
        if runtime is None:
            raise AgentException.message(
                "应用运行状态尚未初始化", status_code=404, error_code="application_runtime_not_found"
            )
        build = None
        if runtime.latest_build_id is not None:
            record = await self.repo.get_build(application_id, runtime.latest_build_id)
            if record is not None:
                build = ApplicationBuildResponse.model_validate(record)
        source_ready = await self.repo.get_template_source(application_id) is not None
        return ApplicationRuntimeResponse(
            application_id=application_id,
            latest_build_id=runtime.latest_build_id,
            target_revision_id=runtime.target_revision_id,
            status=runtime.status,
            phase=runtime.phase,
            active_build_id=runtime.active_build_id,
            candidate_build_id=runtime.candidate_build_id,
            error_code=runtime.error_code,
            error_message=runtime.error_message,
            source_ready=source_ready,
            latest_build=build,
        )

    async def get_build(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildResponse:
        await self._require_developer(workspace_id, user_id, application_id)
        build = await self.repo.get_build(application_id, build_id)
        if build is None:
            raise AgentException.message(
                "应用构建不存在", status_code=404, error_code="application_build_not_found"
            )
        return ApplicationBuildResponse.model_validate(build)

    async def retry_build(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildResponse:
        await self._require_developer(workspace_id, user_id, application_id, lock=True)
        build = await self.repo.get_build(application_id, build_id)
        if build is None:
            raise AgentException.message(
                "应用构建不存在", status_code=404, error_code="application_build_not_found"
            )
        if build.status != "failed":
            raise AgentException.message(
                "只有失败的应用构建可以重试",
                status_code=409,
                error_code="application_build_not_failed",
            )
        retried = await self.repo.retry_failed_build(application_id, build_id)
        if retried is None:
            raise AgentException.message(
                "该失败构建已过期，只有最近一次构建可以重试",
                status_code=409,
                error_code="application_build_not_retryable",
            )
        self._dispatch_build(retried.id)
        return ApplicationBuildResponse.model_validate(retried)
