"""本体建模域的持久化：领域、本体、版本节点、试跑及试跑投影。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any, cast
from uuid import UUID

from sqlalchemy import Integer, Table, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, load_only

from ontology.models import (
    OntologyDomainRecord,
    OntologyRecord,
    OntologyTrialLinkRecord,
    OntologyTrialObjectRecord,
    OntologyTrialRunRecord,
    OntologyVersionRecord,
)

# 列表、版本树只读轻量列；快照、语义层、布局是大列（docs/ontology-design.html ontology_versions 注）。
_LIGHT_VERSION_COLUMNS = (
    OntologyVersionRecord.id,
    OntologyVersionRecord.ontology_id,
    OntologyVersionRecord.version_number,
    OntologyVersionRecord.version_label,
    OntologyVersionRecord.description,
    OntologyVersionRecord.node_kind,
    OntologyVersionRecord.lifecycle_status,
    OntologyVersionRecord.parent_version_id,
    OntologyVersionRecord.base_release_id,
    OntologyVersionRecord.promoted_from_id,
    OntologyVersionRecord.revision,
    OntologyVersionRecord.snapshot_hash,
    OntologyVersionRecord.stats,
    OntologyVersionRecord.published_at,
    OntologyVersionRecord.created_by_user_id,
    OntologyVersionRecord.created_at,
    OntologyVersionRecord.updated_at,
)


class OntologyRepository:
    """只操作 ontology 域的六张表。"""

    def __init__(self, db: AsyncSession):
        self.db = db

    # -------------------------------------------------------------- 领域

    async def find_domain(
        self, workspace_id: UUID, name: str, *, for_share: bool = False
    ) -> OntologyDomainRecord | None:
        """按名称找领域。for_share 加共享锁：引用它的本体提交前，删除领域要等着（见 delete_domain）。"""
        stmt = select(OntologyDomainRecord).where(
            OntologyDomainRecord.workspace_id == workspace_id,
            OntologyDomainRecord.name == name,
        )
        if for_share:
            stmt = stmt.with_for_update(read=True)
        return (await self.db.scalars(stmt)).first()

    async def get_domain(
        self,
        workspace_id: UUID,
        domain_id: UUID,
        *,
        for_update: bool = False,
        for_share: bool = False,
    ) -> OntologyDomainRecord | None:
        stmt = select(OntologyDomainRecord).where(
            OntologyDomainRecord.workspace_id == workspace_id,
            OntologyDomainRecord.id == domain_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        elif for_share:
            stmt = stmt.with_for_update(read=True)
        return (await self.db.scalars(stmt)).first()

    async def create_domain(
        self,
        workspace_id: UUID,
        name: str,
        actor_user_id: UUID | None,
        description: str = "",
        code: str | None = None,
    ) -> OntologyDomainRecord:
        record = OntologyDomainRecord(
            workspace_id=workspace_id,
            name=name,
            code=code,
            description=description,
            created_by_user_id=actor_user_id,
        )
        self.db.add(record)
        await self.db.flush()
        return record

    async def list_domains(self, workspace_id: UUID, search: str | None) -> list[OntologyDomainRecord]:
        stmt = select(OntologyDomainRecord).where(OntologyDomainRecord.workspace_id == workspace_id)
        if search:
            pattern = f"%{search}%"
            stmt = stmt.where(
                OntologyDomainRecord.name.ilike(pattern)
                | OntologyDomainRecord.description.ilike(pattern)
                | OntologyDomainRecord.code.ilike(pattern)
            )
        return list(await self.db.scalars(stmt.order_by(OntologyDomainRecord.name)))

    async def domain_names(self, domain_ids: Sequence[UUID]) -> dict[UUID, str]:
        if not domain_ids:
            return {}
        stmt = (
            select(OntologyDomainRecord.id, OntologyDomainRecord.name)
            .where(OntologyDomainRecord.id.in_(set(domain_ids)))
            .execution_options(include_deleted=True)
        )
        return {row.id: row.name for row in await self.db.execute(stmt)}

    # -------------------------------------------------------------- 本体

    async def get(
        self, workspace_id: UUID, ontology_id: UUID, *, for_update: bool = False
    ) -> OntologyRecord | None:
        stmt = select(OntologyRecord).where(
            OntologyRecord.id == ontology_id, OntologyRecord.workspace_id == workspace_id
        )
        if for_update:
            # 只改普通列：对行取 FOR NO KEY UPDATE，不挡子表的外键检查。
            stmt = stmt.with_for_update(key_share=True).execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def get_by_id(self, ontology_id: UUID, *, for_update: bool = False) -> OntologyRecord | None:
        stmt = select(OntologyRecord).where(OntologyRecord.id == ontology_id)
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def name_taken(self, workspace_id: UUID, name: str, except_id: UUID | None = None) -> bool:
        stmt = select(OntologyRecord.id).where(
            OntologyRecord.workspace_id == workspace_id, OntologyRecord.name == name
        )
        if except_id is not None:
            stmt = stmt.where(OntologyRecord.id != except_id)
        return (await self.db.scalars(stmt)).first() is not None

    async def list_page(
        self,
        workspace_id: UUID,
        *,
        name: str | None,
        description: str | None,
        keyword: str | None,
        domain_id: UUID | None,
        offset: int,
        limit: int,
    ) -> tuple[list[OntologyRecord], int]:
        stmt = select(OntologyRecord).where(OntologyRecord.workspace_id == workspace_id)
        if name:
            stmt = stmt.where(OntologyRecord.name.ilike(f"%{name}%"))
        if description:
            stmt = stmt.where(OntologyRecord.description.icontains(description, autoescape=True))
        if keyword:
            stmt = stmt.where(
                OntologyRecord.name.icontains(keyword, autoescape=True)
                | OntologyRecord.description.icontains(keyword, autoescape=True)
            )
        if domain_id is not None:
            stmt = stmt.where(OntologyRecord.domain_id == domain_id)
        total = await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0
        rows = await self.db.scalars(
            # 同 OpenOntology 本体列表：按创建时间倒序，编辑不改变卡片位置
            stmt.order_by(OntologyRecord.created_at.desc(), OntologyRecord.id.desc())
            .offset(offset)
            .limit(limit)
        )
        return list(rows), int(total)

    async def list_all(self, workspace_id: UUID) -> list[OntologyRecord]:
        stmt = select(OntologyRecord).where(OntologyRecord.workspace_id == workspace_id)
        return list(await self.db.scalars(stmt.order_by(OntologyRecord.id)))

    async def list_by_ids(self, ontology_ids: Sequence[UUID] | set[UUID]) -> list[OntologyRecord]:
        if not ontology_ids:
            return []
        stmt = select(OntologyRecord).where(OntologyRecord.id.in_(set(ontology_ids)))
        return list(await self.db.scalars(stmt))

    async def count_by_domains(self, domain_ids: Sequence[UUID]) -> dict[UUID, int]:
        """各领域下未删除的本体数。"""
        if not domain_ids:
            return {}
        stmt = (
            select(OntologyRecord.domain_id, func.count())
            .where(OntologyRecord.domain_id.in_(set(domain_ids)))
            .group_by(OntologyRecord.domain_id)
        )
        return {row[0]: int(row[1]) for row in await self.db.execute(stmt)}

    async def touch(self, ontology_id: UUID) -> None:
        await self.db.execute(
            update(OntologyRecord)
            .where(OntologyRecord.id == ontology_id)
            .values(updated_at=func.now())
        )

    # -------------------------------------------------------------- 版本

    async def get_version(
        self, ontology_id: UUID, version_id: UUID, *, for_update: bool = False
    ) -> OntologyVersionRecord | None:
        stmt = select(OntologyVersionRecord).where(
            OntologyVersionRecord.id == version_id,
            OntologyVersionRecord.ontology_id == ontology_id,
        )
        if for_update:
            stmt = stmt.with_for_update(key_share=True)
        return (await self.db.scalars(stmt)).first()

    async def release_owners(
        self,
        workspace_id: UUID,
        *,
        release_ids: Sequence[UUID] | None,
        ontology_id: UUID | None,
        include_deleted: bool,
    ) -> dict[UUID, UUID]:
        """按工作区查询发布版 ID 和所属本体 ID，避免读取完整快照。"""
        stmt = (
            select(OntologyVersionRecord.id, OntologyVersionRecord.ontology_id)
            .join(OntologyRecord, OntologyRecord.id == OntologyVersionRecord.ontology_id)
            .where(
                OntologyRecord.workspace_id == workspace_id,
                OntologyVersionRecord.node_kind == "release",
            )
            .execution_options(include_deleted=include_deleted)
        )
        if release_ids is not None:
            stmt = stmt.where(OntologyVersionRecord.id.in_(release_ids))
        if ontology_id is not None:
            stmt = stmt.where(OntologyVersionRecord.ontology_id == ontology_id)
        return {row.id: row.ontology_id for row in await self.db.execute(stmt)}

    async def current_sentinel_definitions(self) -> list[tuple[UUID, UUID, list[dict[str, Any]]]]:
        """后台扫描只读各本体当前发布的哨兵定义，归档后保留的发布指针不参与扫描。"""
        version = OntologyVersionRecord
        owner = OntologyRecord
        stmt = (
            select(owner.id, version.id, version.snapshot["sentinels"])
            .join(version, version.id == owner.current_release_id)
            .where(
                owner.status == "published",
                version.ontology_id == owner.id,
                version.node_kind == "release",
                version.lifecycle_status == "released",
            )
            .order_by(owner.id)
        )
        return [(oid, rid, items or []) for oid, rid, items in await self.db.execute(stmt)]

    async def release_details(
        self,
        workspace_id: UUID,
        *,
        release_ids: Sequence[UUID] | None,
        ontology_id: UUID | None,
        include_deleted: bool,
    ) -> dict[UUID, tuple[UUID, str, str, datetime | None]]:
        """批量读取发布清单，避免为应用列表加载完整快照。"""
        stmt = (
            select(
                OntologyVersionRecord.id,
                OntologyVersionRecord.ontology_id,
                OntologyVersionRecord.version_number,
                OntologyRecord.name,
                OntologyVersionRecord.published_at,
            )
            .join(OntologyRecord, OntologyRecord.id == OntologyVersionRecord.ontology_id)
            .where(
                OntologyRecord.workspace_id == workspace_id,
                OntologyVersionRecord.node_kind == "release",
            )
            .execution_options(include_deleted=include_deleted)
        )
        if release_ids is not None:
            stmt = stmt.where(OntologyVersionRecord.id.in_(release_ids))
        if ontology_id is not None:
            stmt = stmt.where(OntologyVersionRecord.ontology_id == ontology_id)
        return {
            row.id: (row.ontology_id, row.version_number, row.name, row.published_at)
            for row in await self.db.execute(stmt)
        }

    async def release_contracts(
        self, workspace_id: UUID, release_ids: Sequence[UUID], *, lock: bool
    ) -> list[tuple[OntologyVersionRecord, OntologyVersionRecord | None]]:
        """一次读取固定版与当前可查询的正式投影。发布应用时按本体 ID 顺序锁定指针。"""
        pinned = OntologyVersionRecord
        owner = OntologyRecord
        current = aliased(OntologyVersionRecord)
        stmt = (
            select(pinned, current)
            .options(
                load_only(pinned.id, pinned.ontology_id, pinned.version_number, pinned.snapshot),
                load_only(current.id, current.snapshot),
            )
            .join(owner, owner.id == pinned.ontology_id)
            .outerjoin(
                current,
                (current.id == owner.current_release_id)
                & (current.ontology_id == owner.id)
                & (current.node_kind == "release")
                & (owner.status == "published")
                & (owner.projection_status == "ready"),
            )
            .where(
                owner.workspace_id == workspace_id,
                pinned.node_kind == "release",
                pinned.id.in_(release_ids),
            )
            .order_by(owner.id)
        )
        if lock:
            stmt = stmt.with_for_update(read=True, of=owner)
        return [(fixed, active) for fixed, active in await self.db.execute(stmt)]

    async def list_versions_light(self, ontology_id: UUID) -> list[OntologyVersionRecord]:
        stmt = (
            select(OntologyVersionRecord)
            .options(load_only(*_LIGHT_VERSION_COLUMNS))
            .where(OntologyVersionRecord.ontology_id == ontology_id)
            .order_by(OntologyVersionRecord.created_at, OntologyVersionRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def semantic_meta(self, version_ids: Sequence[UUID]) -> dict[UUID, tuple[bool, int]]:
        """每个版本是否有语义层及其修订号，不读整列。"""
        if not version_ids:
            return {}
        revision = func.coalesce(
            OntologyVersionRecord.semantic["semantic_revision"].astext.cast(Integer), 0
        )
        stmt = select(
            OntologyVersionRecord.id,
            OntologyVersionRecord.semantic.is_not(None),
            revision,
        ).where(OntologyVersionRecord.id.in_(set(version_ids)))
        return {row[0]: (bool(row[1]), int(row[2])) for row in await self.db.execute(stmt)}

    async def effective_versions_light(
        self, ontology_ids: Sequence[UUID]
    ) -> dict[UUID, OntologyVersionRecord]:
        """每个本体的「生效版本」：有当前发布取当前发布，否则取最新的草稿。"""
        if not ontology_ids:
            return {}
        current = select(OntologyRecord.id, OntologyRecord.current_release_id).where(
            OntologyRecord.id.in_(set(ontology_ids))
        )
        pointers = {row.id: row.current_release_id for row in await self.db.execute(current)}
        release_ids = [value for value in pointers.values() if value is not None]
        result: dict[UUID, OntologyVersionRecord] = {}
        if release_ids:
            stmt = (
                select(OntologyVersionRecord)
                .options(load_only(*_LIGHT_VERSION_COLUMNS))
                .where(OntologyVersionRecord.id.in_(release_ids))
            )
            for record in await self.db.scalars(stmt):
                result[record.ontology_id] = record
        missing = [key for key in ontology_ids if key not in result]
        if missing:
            ranked = (
                select(
                    OntologyVersionRecord.id,
                    func.row_number()
                    .over(
                        partition_by=OntologyVersionRecord.ontology_id,
                        order_by=(
                            OntologyVersionRecord.created_at.desc(),
                            OntologyVersionRecord.id.desc(),
                        ),
                    )
                    .label("rank"),
                )
                .where(
                    OntologyVersionRecord.ontology_id.in_(missing),
                    OntologyVersionRecord.node_kind == "draft",
                    OntologyVersionRecord.is_deleted.is_(False),
                )
                .subquery()
            )
            stmt = (
                select(OntologyVersionRecord)
                .options(load_only(*_LIGHT_VERSION_COLUMNS))
                .join(ranked, ranked.c.id == OntologyVersionRecord.id)
                .where(ranked.c.rank == 1)
            )
            for record in await self.db.scalars(stmt):
                result[record.ontology_id] = record
        return result

    async def version_semantics(self, ontology_id: UUID) -> list[tuple[UUID, dict[str, Any]]]:
        """各版本的语义层（只取 ID 和 semantic，不加载快照），新版本在前。"""
        model = OntologyVersionRecord
        stmt = (
            select(model.id, model.semantic)
            .where(model.ontology_id == ontology_id, model.semantic.is_not(None))
            .order_by(model.id.desc())
        )
        return [(row.id, dict(row.semantic)) for row in await self.db.execute(stmt) if row.semantic]

    async def binding_snapshots(self, workspace_id: UUID) -> list[tuple[UUID, str, dict[str, Any]]]:
        """工作区内各本体可编辑草稿与当前发布的快照：(本体ID, 本体名, 快照)。"""
        version = OntologyVersionRecord
        ontology = OntologyRecord
        stmt = (
            select(ontology.id, ontology.name, version.snapshot)
            .join(version, version.ontology_id == ontology.id)
            .where(
                ontology.workspace_id == workspace_id,
                ontology.is_deleted.is_(False),
                version.is_deleted.is_(False),
                (version.lifecycle_status.in_(("editing", "trial_ready")))
                | (version.id == ontology.current_release_id),
            )
            .order_by(ontology.id, version.id)
        )
        return [
            (row.id, str(row.name), dict(row.snapshot or {})) for row in await self.db.execute(stmt)
        ]

    async def latest_draft(self, ontology_id: UUID) -> OntologyVersionRecord | None:
        stmt = (
            select(OntologyVersionRecord)
            .where(
                OntologyVersionRecord.ontology_id == ontology_id,
                OntologyVersionRecord.node_kind == "draft",
            )
            .order_by(OntologyVersionRecord.created_at.desc(), OntologyVersionRecord.id.desc())
        )
        return (await self.db.scalars(stmt)).first()

    async def used_version_numbers(self, ontology_id: UUID) -> list[str]:
        """含软删除的版本：删掉的草稿编号不复用。"""
        stmt = (
            select(OntologyVersionRecord.version_number)
            .where(OntologyVersionRecord.ontology_id == ontology_id)
            .execution_options(include_deleted=True)
        )
        return list(await self.db.scalars(stmt))

    async def has_children(self, version_id: UUID) -> bool:
        stmt = select(OntologyVersionRecord.id).where(
            OntologyVersionRecord.parent_version_id == version_id,
            OntologyVersionRecord.node_kind == "draft",
        )
        return (await self.db.scalars(stmt)).first() is not None

    async def add_version(self, **values: Any) -> OntologyVersionRecord:
        record = OntologyVersionRecord(**values)
        self.db.add(record)
        await self.db.flush()
        return record

    async def all_versions(self, ontology_id: UUID) -> list[OntologyVersionRecord]:
        stmt = select(OntologyVersionRecord).where(OntologyVersionRecord.ontology_id == ontology_id)
        return list(await self.db.scalars(stmt))

    # -------------------------------------------------------------- 试跑

    async def latest_trials(self, version_ids: Sequence[UUID]) -> dict[UUID, OntologyTrialRunRecord]:
        if not version_ids:
            return {}
        ranked = (
            select(
                OntologyTrialRunRecord.id,
                func.row_number()
                .over(
                    partition_by=OntologyTrialRunRecord.version_id,
                    order_by=(
                        OntologyTrialRunRecord.created_at.desc(),
                        OntologyTrialRunRecord.id.desc(),
                    ),
                )
                .label("rank"),
            )
            .where(
                OntologyTrialRunRecord.version_id.in_(set(version_ids)),
                OntologyTrialRunRecord.is_deleted.is_(False),
            )
            .subquery()
        )
        stmt = (
            select(OntologyTrialRunRecord)
            .join(ranked, ranked.c.id == OntologyTrialRunRecord.id)
            .where(ranked.c.rank == 1)
        )
        return {record.version_id: record for record in await self.db.scalars(stmt)}

    async def get_trial(
        self, version_id: UUID, trial_id: UUID, *, for_update: bool = False
    ) -> OntologyTrialRunRecord | None:
        stmt = select(OntologyTrialRunRecord).where(
            OntologyTrialRunRecord.id == trial_id, OntologyTrialRunRecord.version_id == version_id
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def running_trial(self, version_id: UUID) -> OntologyTrialRunRecord | None:
        stmt = (
            select(OntologyTrialRunRecord)
            .where(
                OntologyTrialRunRecord.version_id == version_id,
                OntologyTrialRunRecord.status == "running",
            )
            .with_for_update()
        )
        return (await self.db.scalars(stmt)).first()

    async def add_trial(self, **values: Any) -> OntologyTrialRunRecord:
        record = OntologyTrialRunRecord(**values)
        self.db.add(record)
        await self.db.flush()
        return record

    async def delete_trial_projection(self, version_id: UUID, *, keep_trial_id: UUID | None = None) -> None:
        """删除某草稿所有试跑的投影行（只保留 keep_trial_id 的）。"""
        trial_ids = select(OntologyTrialRunRecord.id).where(
            OntologyTrialRunRecord.version_id == version_id
        )
        if keep_trial_id is not None:
            trial_ids = trial_ids.where(OntologyTrialRunRecord.id != keep_trial_id)
        trial_ids = trial_ids.execution_options(include_deleted=True)
        await self.db.execute(
            delete(OntologyTrialObjectRecord).where(
                OntologyTrialObjectRecord.trial_run_id.in_(trial_ids)
            )
        )
        await self.db.execute(
            delete(OntologyTrialLinkRecord).where(
                OntologyTrialLinkRecord.trial_run_id.in_(trial_ids)
            )
        )

    async def add_trial_objects(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            table = cast(Table, OntologyTrialObjectRecord.__table__)
            await self.db.execute(table.insert(), list(rows))

    async def add_trial_links(self, rows: Sequence[dict[str, Any]]) -> None:
        if rows:
            table = cast(Table, OntologyTrialLinkRecord.__table__)
            await self.db.execute(table.insert(), list(rows))

    async def trial_objects(
        self, trial_id: UUID, *, limit: int | None = None
    ) -> list[OntologyTrialObjectRecord]:
        stmt = (
            select(OntologyTrialObjectRecord)
            .where(OntologyTrialObjectRecord.trial_run_id == trial_id)
            .order_by(OntologyTrialObjectRecord.id)
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(await self.db.scalars(stmt))

    async def trial_links(
        self, trial_id: UUID, *, limit: int | None = None
    ) -> list[OntologyTrialLinkRecord]:
        stmt = (
            select(OntologyTrialLinkRecord)
            .where(OntologyTrialLinkRecord.trial_run_id == trial_id)
            .order_by(OntologyTrialLinkRecord.id)
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        return list(await self.db.scalars(stmt))

    async def trial_counts(self, trial_id: UUID) -> tuple[int, int]:
        objects = await self.db.scalar(
            select(func.count()).where(OntologyTrialObjectRecord.trial_run_id == trial_id)
        )
        links = await self.db.scalar(
            select(func.count()).where(OntologyTrialLinkRecord.trial_run_id == trial_id)
        )
        return int(objects or 0), int(links or 0)

    async def trial_objects_sample(self, trial_id: UUID, per_type: int) -> list[OntologyTrialObjectRecord]:
        ranked = (
            select(
                OntologyTrialObjectRecord.id,
                func.row_number()
                .over(
                    partition_by=OntologyTrialObjectRecord.object_type_id,
                    order_by=OntologyTrialObjectRecord.id,
                )
                .label("rank"),
            )
            .where(OntologyTrialObjectRecord.trial_run_id == trial_id)
            .subquery()
        )
        stmt = (
            select(OntologyTrialObjectRecord)
            .join(ranked, ranked.c.id == OntologyTrialObjectRecord.id)
            .where(ranked.c.rank <= per_type)
            .order_by(OntologyTrialObjectRecord.id)
        )
        return list(await self.db.scalars(stmt))

    async def trial_links_sample(self, trial_id: UUID, per_type: int) -> list[OntologyTrialLinkRecord]:
        ranked = (
            select(
                OntologyTrialLinkRecord.id,
                func.row_number()
                .over(
                    partition_by=OntologyTrialLinkRecord.link_type_id,
                    order_by=OntologyTrialLinkRecord.id,
                )
                .label("rank"),
            )
            .where(OntologyTrialLinkRecord.trial_run_id == trial_id)
            .subquery()
        )
        stmt = (
            select(OntologyTrialLinkRecord)
            .join(ranked, ranked.c.id == OntologyTrialLinkRecord.id)
            .where(ranked.c.rank <= per_type)
            .order_by(OntologyTrialLinkRecord.id)
        )
        return list(await self.db.scalars(stmt))
