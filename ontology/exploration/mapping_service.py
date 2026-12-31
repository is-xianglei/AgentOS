"""将映射预览限定在当前探索会话，确认时锁定原版本并复核数据集契约。"""

from typing import Any, Literal
from uuid import UUID, uuid7

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from dataset.catalog_service import DatasetCatalogService
from dataset.schemas import MappingDataset, MappingSourcePage
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.exploration import EXPLORATION_KIND, TARGET_KIND, service
from ontology.exploration.mapping_plan import MappingResult, compile_mappings, plan_dataset_ids
from ontology.exploration.mapping_schemas import MappingPlan, PendingMapping
from ontology.gates import mapping_views, resolve_link_target
from ontology.models import OntologyVersionRecord
from ontology.schemas import MappingSaveRequest
from ontology.service import revision_of
from ontology.workspace import WorkspaceService
from session.contexts import SessionContextView
from session.service import SessionService


class ExplorationMappingService:
    def __init__(
        self, db: AsyncSession, workspace_id: UUID, user_id: UUID, session_id: UUID, turn_id: UUID,
    ) -> None:
        self.db = db
        self.workspace_id = workspace_id
        self.user_id = user_id
        self.session_id = session_id
        self.turn_id = turn_id
        self.sessions = SessionService(db)
        self.catalog = DatasetCatalogService(db)

    async def _target(
        self, *, write: bool = False, lock_context: bool = False,
    ) -> tuple[SessionContextView, OntologyVersionRecord]:
        context = await self.sessions.require_turn_context(
            self.session_id, self.turn_id, self.user_id, self.workspace_id,
            EXPLORATION_KIND, lock=write or lock_context,
        )
        if context.target_kind != TARGET_KIND or context.target_id != service._state(context).version_id:
            raise ontology_error("exploration_context_not_found", "当前会话的本体版本绑定不一致")
        auth = AuthorizationService(self.db)
        await auth.require(self.workspace_id, self.user_id, Permission.ONTOLOGY_READ)
        if write:
            await auth.require(self.workspace_id, self.user_id, Permission.ONTOLOGY_WRITE)
        version = await service._resolve_target(
            self.db, context, self.user_id, self.workspace_id, for_update=write,
        )
        return context, version

    async def search(
        self, kind: Literal["pipeline", "dataset"], search: str, offset: int, limit: int,
    ) -> MappingSourcePage:
        await self._target()
        return await self.catalog.mapping_sources(
            self.workspace_id, self.user_id, kind=kind, search=search, offset=offset, limit=limit,
        )

    async def _datasets(
        self, ids: set[UUID], *, lock: bool = False,
    ) -> dict[UUID, MappingDataset]:
        datasets = await self.catalog.mapping_datasets(
            self.workspace_id, self.user_id, sorted(ids), for_share=lock,
        )
        missing = ids.difference(datasets)
        if missing:
            raise ontology_error(
                "dataset_not_found", "映射引用的数据集不可用，请重新查询当前工作区",
                {"dataset_ids": sorted(map(str, missing))},
            )
        return datasets

    async def read(
        self, dataset_ids: list[UUID], target_ids: list[UUID], offset: int, limit: int,
        *, include_preview: bool,
    ) -> dict[str, Any]:
        context, version = await self._target()
        datasets = await self._datasets(set(dataset_ids))
        data = snap.normalize_snapshot(version.snapshot)
        wanted = set(map(str, target_ids))
        targets = []
        keys = (
            "id", "name", "display_name", "description", "primary_key",
            "source_object_type_id", "target_object_type_id", "cardinality",
        )
        for group in ("object_types", "link_types"):
            for target in data[group]:
                if wanted and target["id"] not in wanted:
                    continue
                item = {key: target[key] for key in keys if key in target}
                item["kind"] = group
                item["properties"] = [
                    {key: prop[key] for key in ("name", "display_name", "required", "type", "source")
                     if key in prop} for prop in target.get("properties") or []
                ]
                targets.append(item)
        page = targets[offset:offset + limit]
        visible = {item["id"] for item in page}
        links = {item["id"]: item for item in data["link_types"]}
        mappings = mapping_views(data["mappings"], data["object_types"])
        payload = {
            "target_version_id": version.id,
            "revision": revision_of(version),
            "datasets": [ds.model_dump(mode="json", exclude_none=True) for ds in datasets.values()],
            "targets": page,
            "total": len(targets),
            "next_offset": offset + limit if offset + limit < len(targets) else None,
            "mappings": [
                row for row in mappings if row.get("target_object_type_id") in visible
                or (row.get("resolved_object_type") or {}).get("id") in visible
            ],
            "link_mappings": [
                row for row in data["link_mappings"]
                if (resolve_link_target(row, links) or {}).get("id") in visible
            ],
        }
        pending = service._state(context).pending_mapping
        if pending:
            payload["preview_id"] = pending.preview_id
            if include_preview:
                payload["preview"] = pending.plan.model_dump(mode="json", exclude_none=True)
        return payload

    async def _compile(
        self, version: OntologyVersionRecord, plan: MappingPlan, *, applying: PendingMapping | None,
    ) -> tuple[MappingResult, str]:
        if revision_of(version) != plan.base_revision:
            raise ontology_error(
                "conflict", "草稿已更新，请重新读取并预览映射", {"current_revision": revision_of(version)},
            )
        ids = plan_dataset_ids(version.snapshot, plan)
        datasets = await self._datasets(ids, lock=applying is not None)
        contracts = [datasets[key].model_dump(mode="json") for key in sorted(ids)]
        fingerprint = snap.sha256_text(snap.canonical_json(contracts))
        if applying and fingerprint != applying.dataset_fingerprint:
            raise ontology_error("conflict", "数据集版本或字段已变化，请重新核对并预览连线")
        return compile_mappings(version.snapshot, plan, datasets), fingerprint

    async def _store(self, context: SessionContextView, pending: PendingMapping | None) -> None:
        state = service._state(context)
        state.pending_mapping = pending
        await self.sessions.update_turn_context_state(
            self.session_id, self.turn_id, self.user_id, self.workspace_id, context.id,
            EXPLORATION_KIND, state.model_dump(mode="json"),
        )

    async def preview(self, plan: MappingPlan) -> dict[str, Any]:
        context, version = await self._target(lock_context=True)
        result, fingerprint = await self._compile(version, plan, applying=None)
        pending = None
        if result.changes:
            pending = PendingMapping(
                preview_id=uuid7(), version_id=version.id, dataset_fingerprint=fingerprint, plan=plan,
            )
        await self._store(context, pending)
        return {
            "preview_id": pending.preview_id if pending else None,
            "target_version_id": version.id,
            "base_revision": plan.base_revision,
            "saved": False,
            "unchanged": not result.changes,
            "changes": result.changes,
            "warnings": result.warnings,
        }

    async def apply(self, preview_id: UUID) -> dict[str, Any]:
        context, version = await self._target(write=True)
        pending = service._state(context).pending_mapping
        if not pending or pending.preview_id != preview_id or pending.version_id != version.id:
            raise ontology_error("conflict", "方案已失效或不属于当前会话，请重新预览")
        plan = pending.plan
        result, _ = await self._compile(version, plan, applying=pending)
        revision = plan.base_revision
        if result.changes:
            request = MappingSaveRequest(
                base_revision=revision, mappings=result.mappings, link_mappings=result.link_mappings,
            )
            saved = await WorkspaceService(self.db).save_mappings(
                self.workspace_id, version.ontology_id, version.id, request,
            )
            revision = saved.revision
        await self._store(context, None)
        return {
            "saved": bool(result.changes),
            "base_revision": plan.base_revision,
            "revision": revision,
            "target_version_id": version.id,
            "object_changes": sum(row["kind"] == "object" for row in result.changes),
            "link_changes": sum(row["kind"] == "link" for row in result.changes),
            "warnings": result.warnings,
            "trial_run": False,
        }
