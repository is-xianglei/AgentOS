"""版本工作区的数据层：读工作区（叠加运行态）、保存草稿结构与映射、画布布局、语义层、业务模型。"""

import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.service import DatasetService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.gates import mapping_views
from ontology.models import OntologyRecord, OntologyVersionRecord
from ontology.schemas import (
    BusinessModelSnapshot,
    CanvasLayoutSaveRequest,
    CanvasLayoutSaveResult,
    MappingSaveRequest,
    MappingWorkspace,
    OntologyWorkspace,
    SemanticIssue,
    SemanticLayer,
    SemanticOverview,
    VersionSemantic,
    WorkspaceSaveRequest,
)
from ontology.semantic import semantic_issues, semantic_overview
from ontology.service import OntologyService, iso, revision_of, utc_now, workspace_mode
from ontology_runtime.service import OntologyRuntimeService

TRIAL_SAMPLE_PER_TYPE = 50
_LAYOUT_KEY = re.compile(r"^l[12]:")


class WorkspaceService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.ontologies = OntologyService(db)
        self.runtime = OntologyRuntimeService(db)

    async def _base_snapshot(
        self, ontology: OntologyRecord, version: OntologyVersionRecord
    ) -> dict[str, Any] | None:
        if version.base_release_id is None or version.base_release_id == version.id:
            return None
        base = await self.ontologies.repo.get_version(ontology.id, version.base_release_id)
        return dict(base.snapshot) if base is not None else None

    async def workspace(
        self, ontology: OntologyRecord, version: OntologyVersionRecord
    ) -> OntologyWorkspace:
        data = snap.normalize_snapshot(version.snapshot)
        # 早期转换草稿遗漏动作规则；只补响应，避免改变已存快照的哈希和修订。
        for action in data["actions"]:
            if action.get("rules") is None:
                action["rules"] = []
        mode = workspace_mode(version)
        trials = await self.ontologies.repo.latest_trials([version.id])
        trial = trials.get(version.id)
        names = await self.ontologies.user_names([trial.created_by_user_id] if trial else [])
        instances: list[dict[str, Any]] = []
        link_instances: list[dict[str, Any]] = []
        if mode == "trial" and trial is not None and trial.status == "passed":
            stamp = iso(trial.completed_at or trial.created_at)
            object_samples = await self.ontologies.repo.trial_objects_sample(
                trial.id, TRIAL_SAMPLE_PER_TYPE
            )
            for item in object_samples:
                instances.append(
                    {
                        "id": item.instance_key,
                        "object_type_id": str(item.object_type_id),
                        "properties": dict(item.properties or {}),
                        "computed": dict(item.computed or {}),
                        "source": "trial",
                        "external_id": item.external_id,
                        "created_at": stamp,
                        "updated_at": stamp,
                    }
                )
            link_samples = await self.ontologies.repo.trial_links_sample(
                trial.id, TRIAL_SAMPLE_PER_TYPE
            )
            for link_sample in link_samples:
                link_instances.append(
                    {
                        "id": link_sample.link_key,
                        "link_type_id": str(link_sample.link_type_id),
                        "source_object_id": link_sample.source_instance_key,
                        "target_object_id": link_sample.target_instance_key,
                        "properties": dict(link_sample.properties or {}),
                        "created_at": stamp,
                    }
                )
        mappings, link_mappings = await self.runtime.backfill_mappings(
            version, data["mappings"], data["link_mappings"]
        )
        return OntologyWorkspace(
            id=ontology.id,
            name=ontology.name,
            description=ontology.description,
            version=version.version_number,
            version_id=version.id,
            revision=revision_of(version),
            workspace_mode=mode,  # type: ignore[arg-type]
            editable=mode == "draft",
            is_current_release=ontology.current_release_id == version.id,
            node_kind=version.node_kind,
            lifecycle_status=version.lifecycle_status,
            published_at=version.published_at,
            object_types=data["object_types"],
            link_types=data["link_types"],
            actions=await self.runtime.action_views(version, data["actions"]),
            functions=data["functions"],
            sentinels=await self.runtime.sentinel_views(ontology, version, data["sentinels"]),
            mappings=mapping_views(mappings, data["object_types"]),
            link_mappings=link_mappings,
            canvas_layout=dict(version.canvas_layout or {}),
            instances=instances,
            link_instances=link_instances,
            execution_logs=[],
            trial_run=self.ontologies.trial_item(trial, names) if trial is not None else None,
        )

    def _require_editable(self, version: OntologyVersionRecord, base_revision: str | None) -> None:
        """只有编辑中的草稿可写；base_revision 为 None 时是强制覆盖，跳过版本比对，但仍要求是草稿。"""
        if workspace_mode(version) != "draft":
            raise ontology_error(
                "version_not_editable", "只有编辑中的草稿可以修改，发布版与试跑版本为只读快照"
            )
        current = revision_of(version)
        if base_revision is not None and base_revision != current:
            raise ontology_error(
                "conflict", "草稿结构已更新，请刷新后再保存", {"current_revision": current}
            )

    async def _validate_mapping_datasets(self, workspace_id: UUID, snapshot: Mapping[str, Any]) -> None:
        from ontology.gates import mapping_dataset_ids

        ids = mapping_dataset_ids(snapshot)
        if not ids:
            return
        found = await DatasetService(self.db).by_ids(workspace_id, sorted(ids))
        missing = sorted(ids - found.keys())
        if missing:
            raise ontology_error(
                "validation_failed",
                f"映射引用的数据集不存在：{'、'.join(str(item) for item in missing)}",
                {"dataset_ids": missing},
            )

    async def _commit_snapshot(
        self, version: OntologyVersionRecord, candidate: Mapping[str, Any]
    ) -> None:
        errors = snap.validate_snapshot(candidate)
        if errors:
            raise ontology_error(
                "validation_failed",
                f"结构校验未通过（{len(errors)} 个问题）",
                {"errors": errors[:100]},
            )
        refreshed = snap.refresh_timestamps(version.snapshot, candidate, iso(utc_now()) or "")
        digest = snap.snapshot_hash(refreshed)
        version.snapshot = refreshed
        version.stats = snap.snapshot_stats(refreshed)
        if digest != version.snapshot_hash:
            version.snapshot_hash = digest
        version.revision += 1
        await self.db.flush()

    def _store_semantic(
        self,
        version: OntologyVersionRecord,
        document_title: str,
        document_md: str,
        canvas: dict[str, Any] | None,
        session_id: UUID | None,
    ) -> int:
        previous = dict(version.semantic or {})
        next_canvas = canvas if canvas is not None else previous.get("canvas")
        revision = int(previous.get("semantic_revision") or 0) + 1
        version.semantic = {
            **previous,
            "document_title": document_title,
            "document_md": document_md,
            "document_fingerprint": snap.sha256_text(document_md),
            "canvas": next_canvas,
            "canvas_fingerprint": snap.sha256_text(snap.canonical_json(next_canvas or {})),
            "semantic_revision": revision,
            "source_session_id": str(session_id) if session_id is not None else None,
            "structure_hash": version.snapshot_hash,
            "updated_at": iso(utc_now()),
        }
        return revision

    async def commit_exploration_snapshot(
        self,
        version: OntologyVersionRecord,
        candidate: Mapping[str, Any],
        *,
        document_title: str,
        document_md: str,
        canvas: dict[str, Any],
        session_id: UUID,
    ) -> None:
        """应用到调用方已加锁的草稿，语义层锚定本次写入后的结构指纹。"""
        await self._commit_snapshot(version, candidate)
        self._store_semantic(version, document_title, document_md, canvas, session_id)
        await self.ontologies.repo.touch(version.ontology_id)
        await self.db.flush()

    async def save(
        self, workspace_id: UUID, ontology_id: UUID, version_id: UUID, payload: WorkspaceSaveRequest
    ) -> OntologyWorkspace:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        version = await self.ontologies.get_version(ontology, version_id, for_update=True)
        self._require_editable(version, payload.base_revision)
        current = snap.normalize_snapshot(version.snapshot)
        candidate = {
            "object_types": payload.object_types,
            "link_types": payload.link_types,
            "actions": payload.actions,
            "functions": payload.functions,
            "sentinels": payload.sentinels
            if payload.sentinels is not None
            else current["sentinels"],
            "mappings": payload.mappings if payload.mappings is not None else current["mappings"],
            "link_mappings": payload.link_mappings
            if payload.link_mappings is not None
            else current["link_mappings"],
        }
        if payload.mappings is not None or payload.link_mappings is not None:
            await self._validate_mapping_datasets(workspace_id, candidate)
        await self._commit_snapshot(version, candidate)
        await self.ontologies.repo.touch(ontology.id)
        return await self.workspace(ontology, version)

    async def save_mappings(
        self, workspace_id: UUID, ontology_id: UUID, version_id: UUID, payload: MappingSaveRequest
    ) -> MappingWorkspace:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id, for_update=True)
        version = await self.ontologies.get_version(ontology, version_id, for_update=True)
        self._require_editable(version, payload.base_revision)
        candidate = {
            **snap.normalize_snapshot(version.snapshot),
            "mappings": payload.mappings,
            "link_mappings": payload.link_mappings,
        }
        await self._validate_mapping_datasets(workspace_id, candidate)
        await self._commit_snapshot(version, candidate)
        await self.ontologies.repo.touch(ontology.id)
        data = snap.normalize_snapshot(version.snapshot)
        return MappingWorkspace(
            mappings=mapping_views(data["mappings"], data["object_types"]),
            link_mappings=data["link_mappings"],
            sentinels=await self.runtime.sentinel_views(ontology, version, data["sentinels"]),
            revision=revision_of(version),
            version_id=version.id,
            version_number=version.version_number,
            workspace_mode=workspace_mode(version),  # type: ignore[arg-type]
            editable=True,
            is_current_release=False,
        )

    async def save_layout(
        self, workspace_id: UUID, ontology_id: UUID, payload: CanvasLayoutSaveRequest
    ) -> CanvasLayoutSaveResult:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        if payload.version_id is not None:
            version = await self.ontologies.get_version(ontology, payload.version_id, for_update=True)
        else:
            release = await self.ontologies.require_release(ontology)
            version = await self.ontologies.get_version(ontology, release.id, for_update=True)
        invalid = [key for key in payload.positions if not _LAYOUT_KEY.match(key)]
        if invalid:
            raise ontology_error(
                "validation_failed", f"布局键不合法：{'、'.join(invalid[:10])}", {"keys": invalid}
            )
        layout = dict(version.canvas_layout or {})
        for key, position in payload.positions.items():
            layout[key] = {"x": round(position.x), "y": round(position.y)}
        version.canvas_layout = layout
        await self.db.flush()
        return CanvasLayoutSaveResult(version_id=version.id, positions=layout)

    async def semantic(self, workspace_id: UUID, ontology_id: UUID, version_id: UUID) -> VersionSemantic:
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        version = await self.ontologies.get_version(ontology, version_id)
        semantic = dict(version.semantic) if version.semantic else None
        issues = semantic_issues(
            semantic,
            version.snapshot,
            version.snapshot_hash,
            await self._base_snapshot(ontology, version),
        )
        overview = semantic_overview(semantic, version.snapshot, version.snapshot_hash, issues)
        layer = None
        if semantic:
            layer = SemanticLayer(
                document_title=str(semantic.get("document_title") or ""),
                document_md=str(semantic.get("document_md") or ""),
                semantic_revision=int(semantic.get("semantic_revision") or 0),
                updated_at=semantic.get("updated_at"),
            )
        return VersionSemantic(
            semantic=layer,
            overview=SemanticOverview(**overview),
            issues=[SemanticIssue(**item) for item in issues],
        )

    async def business_model(self, workspace_id: UUID, ontology_id: UUID) -> BusinessModelSnapshot | None:
        """从本体各版本的语义层中取最后一次写入的业务画布。

        分草稿时语义层会原样带过去，同一时刻的多份取较新的版本。
        """
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)

        def written_at(semantic: Mapping[str, Any]) -> datetime:
            try:
                value = datetime.fromisoformat(str(semantic.get("updated_at")))
            except ValueError:
                return datetime.min.replace(tzinfo=UTC)
            return value if value.tzinfo is not None else value.replace(tzinfo=UTC)

        latest: dict[str, Any] | None = None
        semantics = await self.ontologies.repo.version_semantics(ontology.id)
        for _, semantic in semantics:
            if not isinstance(semantic.get("canvas"), Mapping):
                continue
            if latest is None or written_at(semantic) > written_at(latest):
                latest = semantic
        if latest is None:
            return None
        return BusinessModelSnapshot(
            session_id=latest.get("source_session_id"),
            ontology_id=ontology.id,
            version=int(latest.get("semantic_revision") or 0),
            updated_at=latest.get("updated_at"),
            canvas=dict(latest["canvas"]),
        )

    async def sentinel_export(
        self, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
    ) -> dict[str, Any]:
        """哨兵 Skill 导出的素材：定义叠加运行态、引用元素的名称、业务文档。zip 在动作层打包。"""
        ontology = await self.ontologies.get_ontology(workspace_id, ontology_id)
        release = await self.ontologies.require_release(ontology)
        data = snap.normalize_snapshot(release.snapshot)
        views = await self.runtime.sentinel_views(ontology, release, data["sentinels"])
        sentinel = next((item for item in views if item.get("id") == sentinel_id), None)
        if sentinel is None:
            dynamic_views = await self.runtime.dynamic_sentinel_views(ontology, None)
            sentinel = next(
                (item for item in dynamic_views if item.get("id") == sentinel_id),
                None,
            )
        if sentinel is None:
            raise ontology_error("sentinel_not_found", details={"sentinel_id": sentinel_id})
        semantic = dict(release.semantic or {})
        return {
            "ontology": {
                "id": ontology.id,
                "name": ontology.name,
                "version": release.version_number,
            },
            "sentinel": sentinel,
            "object_types": {
                str(item.get("id")): snap.display_name(item) for item in data["object_types"]
            },
            "link_types": {
                str(item.get("id")): snap.display_name(item) for item in data["link_types"]
            },
            "actions": {str(item.get("id")): snap.display_name(item) for item in data["actions"]},
            "document_title": semantic.get("document_title"),
            "document_md": semantic.get("document_md"),
        }


# ====================================================================== 脚本


async def read_current_workspace(db: AsyncSession, workspace_id: UUID, ontology_id: UUID) -> OntologyWorkspace:
    service = WorkspaceService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    release = await service.ontologies.require_release(ontology)
    return await service.workspace(ontology, release)


async def read_version_workspace(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID
) -> OntologyWorkspace:
    service = WorkspaceService(db)
    ontology = await service.ontologies.get_ontology(workspace_id, ontology_id)
    version = await service.ontologies.get_version(ontology, version_id)
    return await service.workspace(ontology, version)


async def save_version_workspace(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID, payload: WorkspaceSaveRequest
) -> OntologyWorkspace:
    return await WorkspaceService(db).save(workspace_id, ontology_id, version_id, payload)


async def save_mappings(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID, payload: MappingSaveRequest
) -> MappingWorkspace:
    return await WorkspaceService(db).save_mappings(workspace_id, ontology_id, version_id, payload)


async def save_layout(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, payload: CanvasLayoutSaveRequest
) -> CanvasLayoutSaveResult:
    return await WorkspaceService(db).save_layout(workspace_id, ontology_id, payload)


async def read_version_semantic(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, version_id: UUID
) -> VersionSemantic:
    return await WorkspaceService(db).semantic(workspace_id, ontology_id, version_id)


async def read_business_model(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID
) -> BusinessModelSnapshot | None:
    return await WorkspaceService(db).business_model(workspace_id, ontology_id)


async def read_sentinel_export(
    db: AsyncSession, workspace_id: UUID, ontology_id: UUID, sentinel_id: str
) -> dict[str, Any]:
    return await WorkspaceService(db).sentinel_export(workspace_id, ontology_id, sentinel_id)


async def write_semantic(
    db: AsyncSession,
    workspace_id: UUID,
    ontology_id: UUID,
    version_id: UUID | None,
    document_title: str,
    document_md: str,
    canvas: dict[str, Any] | None,
    session_id: UUID | None,
) -> dict[str, Any]:
    """业务探索会话把业务文档和七类业务模型写进草稿的语义层（P6）；只有编辑中的草稿可写，不推进 revision。"""
    workspace = WorkspaceService(db)
    service = workspace.ontologies
    ontology = await service.get_ontology(workspace_id, ontology_id, for_update=True)
    if version_id is None:
        version = await service.repo.latest_draft(ontology.id)
        if version is None:
            raise ontology_error("version_not_found", "本体没有草稿，请先分出草稿")
        version = await service.get_version(ontology, version.id, for_update=True)
    else:
        version = await service.get_version(ontology, version_id, for_update=True)
    if workspace_mode(version) != "draft":
        raise ontology_error("version_not_editable", "只有编辑中的草稿可以写入业务语义层")
    revision = workspace._store_semantic(version, document_title, document_md, canvas, session_id)
    await db.flush()
    return {
        "ontology_id": ontology.id,
        "version_id": version.id,
        "version_number": version.version_number,
        "semantic_revision": revision,
    }
