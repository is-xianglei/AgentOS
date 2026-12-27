"""应用创建、读取与独立草稿、构建与发布事务。"""

import asyncio
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from application import actions
from application.build_types import BUILD_TOPIC, BuildClaim, VerificationSnapshot
from application.definition import ApplicationDefinition, validate_definition
from application.models import (
    ApplicationArtifactRecord,
    ApplicationBuildRecord,
    ApplicationRecord,
    ApplicationReleaseEventRecord,
    ApplicationTemplateReleaseRecord,
    ApplicationVersionRecord,
)
from application.repository import ApplicationRepository
from application.runtime_versions import SUPPORTED_RUNTIME_SDK_VERSIONS
from application.schemas import (
    ApplicationBuildResponse,
    ApplicationCreateRequest,
    ApplicationDevelopRequest,
    ApplicationDraftSaveRequest,
    ApplicationOntologyBinding,
    ApplicationPublishRequest,
    ApplicationReleaseEventResponse,
    ApplicationResponse,
    ApplicationRollbackRequest,
    ApplicationRuntimeResponse,
    ApplicationSessionGroupResponse,
    ApplicationVersionResponse,
    Page,
    SourceResponse,
    VersionType,
)
from application.workspace_service import WorkspaceService
from authorization.catalog import Permission
from authorization.service import AuthorizationService
from core.errors import AgentException
from database.tasks import defer_task
from ontology.service import OntologyService
from session.models import APPLICATION_RUNTIME_KIND
from session.schemas import SessionResponse
from user.schemas import UserBrief
from user.service import UserService


@dataclass(frozen=True)
class ApplicationDevelopmentContext:
    """主 Agent 可编辑应用的最小上下文。"""

    application_id: UUID
    name: str
    description: str
    application_version_id: UUID
    template_version: str
    runtime_sdk_version: str
    edit_sequence: int
    latest_build_id: UUID | None
    ontology_release_ids: tuple[UUID, ...]
    definition: ApplicationDefinition
    protected_files: tuple[str, ...]


class ApplicationService:
    def __init__(self, db: AsyncSession) -> None:
        self.db = db
        self.repo = ApplicationRepository(db)
        self.ontology = OntologyService(db)

    def _dispatch_build(self, build_id: UUID, *, recovery_period: int | None = None) -> None:
        """构建与草稿一同提交。投递失败时，恢复任务仍能从构建记录接手。"""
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
        self, owner: str, lease_seconds: int, build_id: UUID, *, runtime_template_ref: str
    ) -> tuple[BuildClaim | None, float | None]:
        """消息只允许认领指定构建 ID。"""
        claim = await self.repo.claim_build(
            owner, lease_seconds, build_id, runtime_template_ref=runtime_template_ref
        )
        if claim is not None:
            return claim, None
        # 跳过锁定行或租约仍有效时需要延后重投。过期草稿、终态和删除记录可以直接确认。
        return None, await self.repo.build_retry_delay(build_id)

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

    async def _require_version(
        self, application_id: UUID | None, version_id: UUID, *, lock: bool = False
    ) -> ApplicationVersionRecord:
        version = await self.repo.get_version(application_id, version_id, lock=lock)
        if version is None:
            raise AgentException.message(
                "应用版本不存在", status_code=404, error_code="application_version_not_found"
            )
        return version

    async def _draft(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        *,
        expected: int | None = None,
        lock: bool = False,
    ) -> ApplicationVersionRecord:
        await self._require_developer(workspace_id, user_id, application_id, lock=lock)
        version = await self._require_version(application_id, version_id, lock=lock)
        _check_draft(version, expected)
        return version

    async def _template(self, template_id: UUID) -> ApplicationTemplateReleaseRecord:
        template = await self.repo.get_template(template_id)
        if template is None or not template.protected_files:
            raise AgentException.message("应用模板不可用", status_code=409)
        return template

    async def _source(self, artifact_id: UUID) -> ApplicationArtifactRecord:
        source = await self.repo.get_artifact(artifact_id, kind="source", lock=True)
        if source is None:
            raise AgentException.message(
                "源码制品不存在", status_code=404, error_code="application_source_not_found"
            )
        return source

    async def _store_source(self, data: bytes) -> ApplicationArtifactRecord:
        archive = await actions.validate_source(data)
        # 登记行的写锁覆盖对象上传，避免清理任务同时回收相同哈希的旧制品。
        artifact = await self.repo.register_artifact(
            "source", archive.digest, archive.key, archive.size
        )
        await actions.store_source(archive, data)
        return artifact

    async def register_deployment_template(self) -> tuple[UUID, UUID]:
        """多个节点复用同一发布记录，返回模板发布版 ID 与对应的源码制品 ID。"""
        manifest = await asyncio.to_thread(actions.template_manifest)
        template = await self.repo.find_template(
            manifest["template_name"], manifest["version_number"]
        )
        if template is None:
            data = await asyncio.to_thread(actions.template_source)
            if hashlib.sha256(data).hexdigest() != manifest["toolchain"]["source_sha256"]:
                raise AgentException.message("模板源码与发布清单不一致", status_code=409)
            source = await self._store_source(data)
            values = {
                **manifest,
                "source_artifact_id": source.id,
                "published_at": datetime.now(UTC),
            }
            template = await self.repo.register_template(values)
        if (
            template.toolchain != manifest["toolchain"]
            or template.runtime_sdk_version != manifest["runtime_sdk_version"]
            or template.protected_files != manifest["protected_files"]
        ):
            raise AgentException.message(
                "模板版本已登记，修改部署内容需要升级模板版本号", status_code=409
            )
        return template.id, template.source_artifact_id

    async def _queue(
        self, version: ApplicationVersionRecord, ids: list[UUID]
    ) -> ApplicationBuildRecord:
        template = await self._template(version.template_release_id)
        source = await self._source(version.source_artifact_id)
        inputs = _build_inputs(version, template, source, ids)
        build = ApplicationBuildRecord(
            application_id=version.application_id,
            application_version_id=version.id,
            edit_sequence=version.edit_sequence,
            template_release_id=template.id,
            source_artifact_id=source.id,
            definition_snapshot=dict(version.definition),
            ontology_release_ids=inputs["ontology_release_ids"],
            toolchain=inputs["toolchain"],
            input_hash=_fingerprint(inputs),
        )
        queued = await self.repo.enqueue_build(build)
        if queued.status == "queued":
            self._dispatch_build(queued.id)
        return queued

    async def ontology_bindings(
        self, workspace_id: UUID, release_ids: list[UUID]
    ) -> list[ApplicationOntologyBinding]:
        """按已授权的版本绑定顺序补齐名称和版本号，保留历史绑定，不读取本体结构。"""
        if not release_ids:
            return []
        details = await self.ontology.release_details(
            workspace_id, release_ids=release_ids, include_deleted=True
        )
        result = []
        for release_id in release_ids:
            detail = details.get(release_id)
            if detail is None:
                raise AgentException.message("应用绑定的本体发布版缺失", status_code=409)
            result.append(
                ApplicationOntologyBinding(
                    ontology_id=detail.ontology_id,
                    ontology_name=detail.ontology_name,
                    ontology_release_id=detail.release_id,
                    version_number=detail.version_number,
                )
            )
        return result

    async def _versions(
        self, workspace_id: UUID, records: list[ApplicationVersionRecord]
    ) -> list[ApplicationVersionResponse]:
        if not records:
            return []
        bindings = await self.repo.bindings([record.id for record in records])
        release_ids = {key for items in bindings.values() for key in items}
        details = await self.ontology_bindings(workspace_id, list(release_ids))
        by_release = {item.ontology_release_id: item for item in details}
        drafts = [record.id for record in records if record.version_type == "draft"]
        latest = await self.repo.latest_builds(drafts) if drafts else {}
        result = []
        for record in records:
            view = ApplicationVersionResponse.model_validate(record)
            view.build_id = record.build_id or latest.get(record.id)
            view.ontology_bindings = [by_release[key] for key in bindings[record.id]]
            result.append(view)
        return result

    async def create(
        self, workspace_id: UUID, user_id: UUID, payload: ApplicationCreateRequest
    ) -> ApplicationResponse:
        ids = payload.ontology_release_ids
        definition = await validate_definition(self.db, workspace_id, ids, ApplicationDefinition())
        template_id, source_id = await self.register_deployment_template()
        application = ApplicationRecord(
            workspace_id=workspace_id,
            developer_user_id=user_id,
            name=payload.name,
            description=payload.description,
        )
        await self.repo.add_application(application)
        version = ApplicationVersionRecord(
            application_id=application.id,
            template_release_id=template_id,
            source_artifact_id=source_id,
            definition=definition.model_dump(mode="json"),
        )
        await self.repo.save_version(version, ids)
        await self._queue(version, ids)
        developer_users = await UserService(self.db).list_user_briefs_by_ids([user_id])
        return _application_view(
            application,
            (await self._versions(workspace_id, [version]))[0],
            user_id,
            developer_users[0] if developer_users else None,
            current_version_number=None,
        )

    async def list_applications(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        ontology_id: UUID | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> Page[ApplicationResponse]:
        ids = None
        if ontology_id is not None:
            ids = list(await self.ontology.release_details(workspace_id, ontology_id=ontology_id))
        rows, total = await self.repo.list_visible(
            workspace_id, user_id, ids, offset=(page - 1) * page_size, limit=page_size
        )
        items = await self._application_views(workspace_id, user_id, rows)
        return Page[ApplicationResponse](items=items, total=total, page=page, page_size=page_size)

    async def _application_views(
        self,
        workspace_id: UUID,
        user_id: UUID,
        rows: list[tuple[ApplicationRecord, ApplicationVersionRecord, str | None]],
    ) -> list[ApplicationResponse]:
        versions = await self._versions(workspace_id, [record for _, record, _ in rows])
        developer_user_ids = list(dict.fromkeys(app.developer_user_id for app, _, _ in rows))
        developer_users = await UserService(self.db).list_user_briefs_by_ids(developer_user_ids)
        developer_users_by_id = {developer.id: developer for developer in developer_users}
        return [
            _application_view(
                application,
                version,
                user_id,
                developer_users_by_id.get(application.developer_user_id),
                current_version_number=number,
            )
            for (application, _, number), version in zip(rows, versions, strict=True)
        ]

    async def get_application(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> ApplicationResponse:
        rows, _ = await self.repo.list_visible(
            workspace_id, user_id, None, offset=0, limit=1, application_id=application_id
        )
        if not rows:
            raise AgentException.message("应用不存在", status_code=404)
        application, record, current_version_number = rows[0]
        developer_users = await UserService(self.db).list_user_briefs_by_ids(
            [application.developer_user_id]
        )
        return _application_view(
            application,
            (await self._versions(workspace_id, [record]))[0],
            user_id,
            developer_users[0] if developer_users else None,
            current_version_number=current_version_number,
        )

    async def delete_application(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> None:
        """软删除应用，并在同一事务中取消构建和停用预览运行态。"""
        application = await self._require_developer(
            workspace_id, user_id, application_id, lock=True
        )
        deleted_at = datetime.now(UTC)
        await self.repo.cancel_active_builds(application.id, deleted_at)
        application.is_deleted = True
        application.deleted_at = deleted_at

    async def session_version_numbers(
        self, workspace_id: UUID, user_id: UUID, version_ids: set[UUID]
    ) -> dict[UUID, str]:
        """批量解析会话关联的版本号，省略尚未设置版本号的草稿。"""
        return await self.repo.visible_version_numbers(workspace_id, user_id, version_ids)

    async def application_id_for_session_version(
        self, workspace_id: UUID, user_id: UUID, version_id: UUID, *, development: bool
    ) -> UUID | None:
        """按会话可见性解析应用，开发绑定只认开发者的草稿，运行绑定只认发布版。"""
        versions = await self.repo.list_visible_session_versions(
            workspace_id, user_id, version_id=version_id
        )
        expected_type = "draft" if development else "release"
        if not versions or versions[0].version_type != expected_type:
            return None
        return versions[0].application_id

    async def list_sessions(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID
    ) -> list[SessionResponse]:
        """按应用读取会话历史，开发对话只对应用开发者可见。"""
        from session.service import SessionService

        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.SESSION_READ)
        application = await self.repo.get_visible(workspace_id, user_id, application_id)
        if application is None:
            raise AgentException.message("应用不存在", status_code=404)
        is_developer = application.developer_user_id == user_id
        version_types = await self.repo.session_version_types(
            application_id, published_only=not is_developer
        )
        responses = await SessionService(self.db).list_application_sessions(
            user_id,
            workspace_id,
            target_ids=version_types.keys(),
            context_kind=None if is_developer else APPLICATION_RUNTIME_KIND,
        )
        version_types_by_key = {str(key): value for key, value in version_types.items()}
        for response in responses:
            response.metadata["application_id"] = str(application_id)
            version_id = response.metadata["application_version_id"]
            response.metadata["application_version_type"] = version_types_by_key[version_id]
        return responses

    async def list_session_groups(
        self, workspace_id: UUID, user_id: UUID
    ) -> list[ApplicationSessionGroupResponse]:
        """按应用组织当前用户的全部可见会话，只返回含会话的分组。"""
        from session.service import SessionService

        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.SESSION_READ)
        versions = await self.repo.list_visible_session_versions(workspace_id, user_id)
        if not versions:
            return []

        versions_by_id = {str(version.version_id): version for version in versions}
        target_ids = {version.version_id for version in versions}
        development_target_ids = {version.version_id for version in versions if version.can_develop}
        sessions = await SessionService(self.db).list_application_sessions(
            user_id,
            workspace_id,
            target_ids=target_ids,
            development_target_ids=development_target_ids,
        )
        sessions_by_application: dict[UUID, list[SessionResponse]] = {}
        for session in sessions:
            version = versions_by_id[session.metadata["application_version_id"]]
            session.metadata["application_id"] = str(version.application_id)
            session.metadata["application_version_type"] = version.version_type
            session.metadata.setdefault("application_version_number", None)
            sessions_by_application.setdefault(version.application_id, []).append(session)
        if not sessions_by_application:
            return []

        application_ids = sessions_by_application.keys()
        rows, _ = await self.repo.list_visible(
            workspace_id,
            user_id,
            None,
            offset=0,
            limit=len(application_ids),
            application_ids=application_ids,
        )
        applications = await self._application_views(workspace_id, user_id, rows)
        groups: list[ApplicationSessionGroupResponse] = []
        for application in applications:
            application_sessions = sessions_by_application[application.id]
            groups.append(
                ApplicationSessionGroupResponse(
                    application=application,
                    session_count=len(application_sessions),
                    sessions=application_sessions,
                )
            )
        return groups

    async def list_versions(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        *,
        version_type: VersionType | None = None,
        page: int = 1,
        page_size: int = 20,
    ) -> Page[ApplicationVersionResponse]:
        application = await self.repo.get_visible(workspace_id, user_id, application_id)
        if application is None:
            raise AgentException.message("应用不存在", status_code=404)
        visible_id = (
            None if application.developer_user_id == user_id else application.current_version_id
        )
        records, total = await self.repo.list_versions(
            application_id,
            version_type=version_type,
            visible_id=visible_id,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        items = await self._versions(workspace_id, records)
        return Page[ApplicationVersionResponse](
            items=items, total=total, page=page, page_size=page_size
        )

    async def get_version(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        *,
        draft: bool = False,
    ) -> ApplicationVersionResponse:
        application = await self.repo.get_visible(workspace_id, user_id, application_id)
        if (
            application is None
            or application.developer_user_id != user_id
            and (draft or version_id != application.current_version_id)
        ):
            raise AgentException.message("应用版本不存在", status_code=404)
        version = await self._require_version(application_id, version_id)
        if draft:
            _check_draft(version)
        return (await self._versions(workspace_id, [version]))[0]

    async def develop(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        payload: ApplicationDevelopRequest,
    ) -> ApplicationVersionResponse:
        await self._require_developer(workspace_id, user_id, application_id, lock=True)
        base = await self._require_version(application_id, version_id, lock=True)
        if base.version_type != "release":
            raise AgentException.message("请从已发布的正式版本创建草稿", status_code=409)
        ids = await self.repo.binding_ids(version_id)
        version = ApplicationVersionRecord(
            application_id=application_id,
            base_version_id=base.id,
            version_number=payload.version_number,
            source_artifact_id=base.source_artifact_id,
            template_release_id=base.template_release_id,
            definition=dict(base.definition),
        )
        await self.repo.save_version(version, ids)
        await self._queue(version, ids)
        return (await self._versions(workspace_id, [version]))[0]

    async def get_development_context(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID | None,
        version_id: UUID,
        *,
        lock: bool = False,
    ) -> ApplicationDevelopmentContext:
        if lock:
            # 与发布串行，避免发布清理后仍能绑定已冻结版本。
            if application_id is None:
                application_id = (await self._require_version(None, version_id)).application_id
            application = await self._require_developer(
                workspace_id, user_id, application_id, lock=True
            )
            version = await self._require_version(application.id, version_id, lock=True)
        else:
            version = await self._require_version(application_id, version_id)
            application = await self._require_developer(
                workspace_id, user_id, version.application_id
            )
        _check_draft(version)
        template = await self._template(version.template_release_id)
        latest_builds = await self.repo.latest_builds([version.id])
        return ApplicationDevelopmentContext(
            application_id=application.id,
            name=application.name,
            description=application.description,
            application_version_id=version.id,
            template_version=template.version_number,
            runtime_sdk_version=template.runtime_sdk_version,
            edit_sequence=version.edit_sequence,
            latest_build_id=latest_builds.get(version.id),
            protected_files=tuple(template.protected_files),
            ontology_release_ids=tuple(await self.repo.binding_ids(version.id)),
            definition=ApplicationDefinition.model_validate(version.definition),
        )

    async def workspace_dirty(self, version_id: UUID) -> bool:
        """调用方锁住版本后再核对，避免在团队验收与回执提交之间启动写入。"""
        workspace = await self.repo.get_workspace(version_id)
        return workspace is not None and workspace.owner_session_id is not None

    async def _retire_workspace(self, version_id: UUID) -> None:
        """发布或外部覆盖前保护卷内未保存内容，回收任务只会看见已提交的退役记录。"""
        workspace = await self.repo.get_workspace(version_id, lock=True)
        if workspace is None:
            return
        if workspace.owner_session_id is not None:
            raise AgentException.message(
                "应用工程有未保存的改动，请先在开发会话保存草稿",
                status_code=409,
                error_code="application_workspace_dirty",
            )
        if (
            workspace.operation_deadline
            and workspace.operation_deadline > await self.repo.workspace_clock()
        ):
            raise AgentException.message(
                "应用开发工具正在执行，请稍后重试",
                status_code=409,
                error_code="application_workspace_busy",
            )
        workspace.is_deleted = True
        workspace.deleted_at = datetime.now(UTC)

    async def get_development_source(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        expected_edit_sequence: int,
    ) -> bytes:
        version = await self._draft(
            workspace_id, user_id, application_id, version_id, expected=expected_edit_sequence
        )
        return await actions.read_source(await self._source(version.source_artifact_id))

    async def verification_snapshot(
        self,
        workspace_id: UUID,
        user_id: UUID,
        target: ApplicationDevelopmentContext,
    ) -> VerificationSnapshot:
        """固定同一草稿的源码、SDK 与保护清单，不访问开发卷内的临时文件。"""
        version = await self._draft(
            workspace_id,
            user_id,
            target.application_id,
            target.application_version_id,
            expected=target.edit_sequence,
        )
        template = await WorkspaceService(self.db).template(version.template_release_id)
        source = await actions.read_source(await self._source(version.source_artifact_id))
        return VerificationSnapshot(
            application_id=version.application_id,
            version_id=version.id,
            source=source,
            sdk_version=template.sdk_version,
            sdk_hash=template.sdk_hash,
            protected_files=template.protected_files,
        )

    async def _normalize(self, data: bytes, template_id: UUID, *, upgrade: bool = False) -> bytes:
        template = await self._template(template_id)
        baseline = await actions.read_source(await self._source(template.source_artifact_id))
        return await asyncio.to_thread(
            actions.normalize_source,
            data,
            baseline,
            list(template.protected_files),
            upgrade=upgrade,
        )

    async def upload_source(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        source_data: bytes,
    ) -> SourceResponse:
        version = await self._draft(workspace_id, user_id, application_id, version_id)
        data = await self._normalize(source_data, version.template_release_id)
        record = await self._store_source(data)
        await actions.source_grant(version.id, user_id, record.id, issue=True)
        return SourceResponse.model_validate(record)

    async def save_development_source(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        expected_edit_sequence: int,
        source_data: bytes,
        *,
        definition: ApplicationDefinition | None = None,
        ontology_release_ids: list[UUID] | None = None,
    ) -> ApplicationVersionResponse:
        version = await self._draft(
            workspace_id,
            user_id,
            application_id,
            version_id,
            expected=expected_edit_sequence,
            lock=True,
        )
        ids = (
            ontology_release_ids
            if ontology_release_ids is not None
            else await self.repo.binding_ids(version.id)
        )
        data = await self._normalize(source_data, version.template_release_id)
        source = await self._store_source(data)
        return await self._save(
            workspace_id,
            version,
            source.id,
            version.template_release_id,
            ids,
            definition or version.definition,
        )

    async def save_draft(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        payload: ApplicationDraftSaveRequest,
    ) -> ApplicationVersionResponse:
        version = await self._draft(
            workspace_id,
            user_id,
            application_id,
            version_id,
            expected=payload.expected_edit_sequence,
            lock=True,
        )
        await self._retire_workspace(version.id)
        source_id = payload.source_artifact_id
        if source_id != version.source_artifact_id and not await actions.source_grant(
            version_id, user_id, source_id
        ):
            raise AgentException.message("请先为该草稿上传完整源码", status_code=403)
        source = await self._source(source_id)
        data = await actions.read_source(source)
        normalized = await self._normalize(
            data,
            payload.template_release_id,
            upgrade=version.template_release_id != payload.template_release_id,
        )
        if data != normalized:
            source = await self._store_source(normalized)
        return await self._save(
            workspace_id,
            version,
            source.id,
            payload.template_release_id,
            payload.ontology_release_ids,
            payload.definition,
        )

    async def _save(
        self,
        workspace_id: UUID,
        version: ApplicationVersionRecord,
        source_id: UUID,
        template_id: UUID,
        ids: list[UUID],
        definition: ApplicationDefinition | dict[str, Any],
    ) -> ApplicationVersionResponse:
        valid = await validate_definition(self.db, workspace_id, ids, definition)
        version.definition = valid.model_dump(mode="json")
        version.template_release_id = template_id
        version.source_artifact_id = source_id
        version.edit_sequence += 1
        await self.repo.save_version(version, ids)
        await self._queue(version, ids)
        return (await self._versions(workspace_id, [version]))[0]

    async def get_runtime(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, version_id: UUID
    ) -> ApplicationRuntimeResponse:
        await self._draft(workspace_id, user_id, application_id, version_id)
        runtime = await self.repo.get_runtime(version_id)
        if runtime is None:
            raise AgentException.message("应用运行状态尚未初始化", status_code=404)
        build = await self.repo.get_build(application_id, runtime.latest_build_id)
        return ApplicationRuntimeResponse(
            application_id=application_id,
            application_version_id=version_id,
            latest_build_id=runtime.latest_build_id,
            status=runtime.status,
            phase=runtime.phase,
            active_build_id=runtime.active_build_id,
            candidate_build_id=runtime.candidate_build_id,
            error_code=runtime.error_code,
            error_message=runtime.error_message,
            source_ready=True,
            latest_build=ApplicationBuildResponse.model_validate(build),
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

    async def get_draft_build(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        build_id: UUID,
    ) -> ApplicationBuildResponse | None:
        """只返回与草稿当前编辑状态一致的构建，避免应用旧诊断。"""
        await self._require_developer(workspace_id, user_id, application_id)
        result = await self.repo.get_build_with_version(application_id, version_id, build_id)
        if result is None:
            return None
        build, version, latest_build_id = result
        _check_draft(version)
        if latest_build_id != build.id or version.edit_sequence != build.edit_sequence:
            details = {"current_edit_sequence": version.edit_sequence}
            raise AgentException.message(
                "构建已过时，请调用 application_describe_draft 刷新草稿后继续",
                details,
                status_code=409,
                error_code="build_superseded",
            )
        return ApplicationBuildResponse.model_validate(build)

    async def retry_build(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, build_id: UUID
    ) -> ApplicationBuildResponse:
        build = await self.get_build(workspace_id, user_id, application_id, build_id)
        await self._require_developer(workspace_id, user_id, application_id, lock=True)
        version = await self._require_version(
            application_id, build.application_version_id, lock=True
        )
        _check_draft(version, build.edit_sequence)
        runtime = await self.repo.get_runtime(version.id, lock=True)
        if not runtime or runtime.status != "failed" or runtime.latest_build_id != build_id:
            raise AgentException.message("只有当前草稿最近的失败构建可以重试", status_code=409)
        if build.status == "succeeded":
            # 静态制品已成功生成，仅重试浏览器握手。
            runtime.candidate_build_id = build.id
            runtime.status = "candidate_ready"
            runtime.error_code = None
            runtime.error_message = None
            await self.db.flush()
            return build
        queued = await self._queue(version, await self.repo.binding_ids(version.id))
        return ApplicationBuildResponse.model_validate(queued)

    async def confirm_build(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, build_id: UUID, success: bool
    ) -> ApplicationRuntimeResponse:
        build = await self.get_build(workspace_id, user_id, application_id, build_id)
        await self._require_developer(workspace_id, user_id, application_id, lock=True)
        version = await self._require_version(
            application_id, build.application_version_id, lock=True
        )
        _check_draft(version, build.edit_sequence)
        runtime = await self.repo.get_runtime(version.id, lock=True)
        if not runtime or runtime.latest_build_id != build_id or build.status != "succeeded":
            raise AgentException.message("候选预览已失效", status_code=409)
        if runtime.candidate_build_id == build_id:
            runtime.candidate_build_id = None
            if success:
                runtime.active_build_id = build_id
                runtime.status = "ready"
            else:
                runtime.status = "failed"
                runtime.error_code = "preview_validation_failed"
                runtime.error_message = "页面加载或 SDK 握手失败，请检查运行日志"
            await self.db.flush()
        return await self.get_runtime(workspace_id, user_id, application_id, version.id)

    async def release(
        self,
        workspace_id: UUID,
        user_id: UUID,
        application_id: UUID,
        version_id: UUID,
        payload: ApplicationPublishRequest | ApplicationRollbackRequest,
    ) -> ApplicationReleaseEventResponse:
        """先锁线上指针，再锁目标版本、预览与本体投影。重放请求在并发检查之前返回。"""
        application = await self._require_developer(
            workspace_id, user_id, application_id, lock=True
        )
        version = await self._require_version(application_id, version_id, lock=True)
        if isinstance(payload, ApplicationPublishRequest):
            event_type = "publish"
            reason = payload.release_notes
        else:
            event_type = "rollback"
            reason = payload.reason
        existing = await self.repo.event_by_request(application.id, payload.client_request_id)
        if existing:
            if (
                existing.to_version_id != version.id
                or existing.event_type != event_type
                or existing.from_version_id != payload.expected_current_version_id
                or existing.reason != reason
                or existing.operator_user_id != user_id
                or isinstance(payload, ApplicationPublishRequest)
                and (
                    version.version_number != payload.version_number
                    or version.build_id != payload.build_id
                    or version.edit_sequence != payload.expected_edit_sequence
                    or existing.to_visibility != payload.visibility
                )
            ):
                raise AgentException.message("该请求 ID 已用于另一项发布操作", status_code=409)
            return ApplicationReleaseEventResponse.model_validate(existing)
        if application.current_version_id != payload.expected_current_version_id:
            raise AgentException.message(
                "线上版本已变化，请刷新后确认",
                status_code=409,
                error_code="application_version_conflict",
            )
        runtime = None
        if isinstance(payload, ApplicationPublishRequest):
            _check_draft(version, payload.expected_edit_sequence)
            runtime = await self.repo.get_runtime(version.id, lock=True)
            if (
                not runtime
                or runtime.status != "ready"
                or runtime.latest_build_id != payload.build_id
                or runtime.active_build_id != payload.build_id
            ):
                raise AgentException.message("请等待当前草稿预览验证通过", status_code=409)
            if await self.repo.number_in_use(application_id, payload.version_number):
                raise AgentException.message("该应用版本号已发布", status_code=409)
            build_id = payload.build_id
        else:
            if (
                version.version_type != "release"
                or not version.build_id
                or version.id == application.current_version_id
            ):
                raise AgentException.message("请选择其他正式版本回滚", status_code=409)
            build_id = version.build_id
        await self._verify_release(workspace_id, user_id, version, build_id)
        event = ApplicationReleaseEventRecord(
            application_id=application.id,
            event_type=event_type,
            from_version_id=application.current_version_id,
            to_version_id=version.id,
            from_visibility=application.visibility,
            to_visibility=payload.visibility
            if isinstance(payload, ApplicationPublishRequest)
            else application.visibility,
            operator_user_id=user_id,
            reason=reason,
            client_request_id=payload.client_request_id,
        )
        if isinstance(payload, ApplicationPublishRequest) and runtime is not None:
            from session.service import SessionService

            await self._retire_workspace(version.id)
            version.version_type = "release"
            version.version_number = payload.version_number
            version.build_id = build_id
            version.published_at = datetime.now(UTC)
            version.published_by_user_id = user_id
            version.release_notes = payload.release_notes
            runtime.is_deleted = True
            runtime.deleted_at = version.published_at
            await SessionService(self.db).delete_application_development_sessions(
                workspace_id, version.id
            )
        await self.repo.switch_release(application, event)
        return ApplicationReleaseEventResponse.model_validate(event)

    async def _verify_release(
        self, workspace_id: UUID, user_id: UUID, version: ApplicationVersionRecord, build_id: UUID
    ) -> None:
        from application.preview import authorize_preview_access, read_preview_member

        build = await self.repo.get_build(version.application_id, build_id)
        ids = await self.repo.binding_ids(version.id)
        template = await self._template(version.template_release_id)
        if template.runtime_sdk_version not in SUPPORTED_RUNTIME_SDK_VERSIONS:
            raise AgentException.message("当前平台无法加载此 SDK 版本", status_code=409)
        source = await self._source(version.source_artifact_id)
        inputs = _build_inputs(version, template, source, ids)
        # 旧构建的指纹涵盖当时的镜像。按构建快照复核，不受当前部署和镜像下线影响。
        if build and "template_ref" in build.toolchain:
            inputs["toolchain"]["template_ref"] = build.toolchain["template_ref"]
            inputs["toolchain"]["image_digest"] = build.toolchain.get("image_digest")
        if (
            not build
            or build.application_version_id != version.id
            or build.edit_sequence != version.edit_sequence
            or build.toolchain != inputs["toolchain"]
            or build.input_hash != _fingerprint(inputs)
            or build.definition_snapshot != version.definition
            or build.ontology_release_ids != inputs["ontology_release_ids"]
            or build.source_artifact_id != source.id
            or build.template_release_id != template.id
            or build.status != "succeeded"
        ):
            raise AgentException.message("当前构建与应用版本不匹配", status_code=409)
        artifact = await authorize_preview_access(
            self.db, workspace_id, user_id, version.application_id, build_id
        )
        await actions.read_source(source)
        await read_preview_member(artifact, artifact.entrypoint)
        await validate_definition(
            self.db, workspace_id, ids, version.definition, require_compatible=True
        )

    async def release_events(
        self, workspace_id: UUID, user_id: UUID, application_id: UUID, *, page: int, page_size: int
    ) -> Page[ApplicationReleaseEventResponse]:
        await self._require_developer(workspace_id, user_id, application_id)
        rows, total = await self.repo.list_events(
            application_id, offset=(page - 1) * page_size, limit=page_size
        )
        items = [ApplicationReleaseEventResponse.model_validate(row) for row in rows]
        return Page[ApplicationReleaseEventResponse](
            items=items, total=total, page=page, page_size=page_size
        )


def _application_view(
    application: ApplicationRecord,
    version: ApplicationVersionResponse,
    user_id: UUID,
    developer_user: UserBrief | None,
    current_version_number: str | None,
) -> ApplicationResponse:
    application_data = {
        "id": application.id,
        "name": application.name,
        "description": application.description,
        "workspace_id": application.workspace_id,
        "developer_user_id": application.developer_user_id,
        "developer_user": developer_user,
        "visibility": application.visibility,
        "current_version_id": application.current_version_id,
        "current_version_number": current_version_number,
        "created_at": application.created_at,
        "updated_at": max(application.updated_at, version.updated_at),
        "can_develop": application.developer_user_id == user_id,
        "application_version_id": version.id,
        "version_number": version.version_number,
        "version_type": version.version_type,
        "edit_sequence": version.edit_sequence,
        "build_id": version.build_id,
        "ontology_bindings": version.ontology_bindings,
    }
    return ApplicationResponse.model_validate(application_data)


def _check_draft(version: ApplicationVersionRecord, expected: int | None = None) -> None:
    if version.version_type != "draft":
        raise AgentException.message(
            "正式版本已冻结，请基于该版本创建草稿",
            status_code=409,
            error_code="application_version_frozen",
        )
    if expected is not None and version.edit_sequence != expected:
        details = {"current_edit_sequence": version.edit_sequence}
        raise AgentException.message(
            "草稿已被其他会话修改，请重新读取",
            details,
            status_code=409,
            error_code="application_edit_conflict",
        )


def _build_inputs(
    version: ApplicationVersionRecord,
    template: ApplicationTemplateReleaseRecord,
    source: ApplicationArtifactRecord,
    ids: list[UUID],
) -> dict[str, Any]:
    toolchain = {
        **template.toolchain,
        "runtime_sdk_version": template.runtime_sdk_version,
        "protected_files": list(template.protected_files),
    }
    return {
        "source_hash": source.content_hash,
        "template_release_id": str(template.id),
        "definition": version.definition,
        "ontology_release_ids": sorted(str(key) for key in ids),
        "toolchain": toolchain,
    }


def _fingerprint(inputs: dict[str, Any]) -> str:
    encoded = json.dumps(inputs, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()
