"""本体运行态的持久化：实例、关系、事实、映射数据源、运行开关、哨兵、动作日志、outbox、变更事件。"""

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from sqlalchemy import Select, Text, and_, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyActionRuntimeRecord,
    OntologyCdcOutboxRecord,
    OntologyDynamicSentinelRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyNotificationRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelEventRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelRuntimeRecord,
)

PURGE_ORDER = (
    OntologyNotificationRecord,
    OntologyActionLogRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelEventRecord,
    OntologyCdcOutboxRecord,
    OntologyLinkInstanceRecord,
    OntologyObjectInstanceRecord,
    OntologyFactRecord,
    OntologyMappingSourceRecord,
    OntologySentinelRuntimeRecord,
    OntologyActionRuntimeRecord,
    OntologyDynamicSentinelRecord,
)


class OntologyRuntimeRepository:
    def __init__(self, db: AsyncSession):
        self.db = db

    # -------------------------------------------------------------- 实例

    async def instances(
        self, ontology_id: int, release_id: int | None, type_ids: Sequence[str] | None = None
    ) -> list[OntologyObjectInstanceRecord]:
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.ontology_id == ontology_id,
            OntologyObjectInstanceRecord.release_id == release_id,
        )
        if type_ids is not None:
            stmt = stmt.where(OntologyObjectInstanceRecord.object_type_id.in_(list(type_ids)))
        return list(await self.db.scalars(stmt))

    async def instances_by_keys(
        self, ontology_id: int, keys: Sequence[str], *, for_update: bool = False
    ) -> dict[str, OntologyObjectInstanceRecord]:
        if not keys:
            return {}
        result: dict[str, OntologyObjectInstanceRecord] = {}
        for start in range(0, len(keys), 1000):
            stmt = select(OntologyObjectInstanceRecord).where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.instance_key.in_(list(keys[start : start + 1000])),
            )
            if for_update:
                stmt = stmt.with_for_update()
            result.update({item.instance_key: item for item in await self.db.scalars(stmt)})
        return result

    async def instances_by_ids(self, ids: Sequence[int]) -> dict[int, OntologyObjectInstanceRecord]:
        if not ids:
            return {}
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.id.in_(set(ids))
        )
        return {item.id: item for item in await self.db.scalars(stmt)}

    async def instance(
        self, ontology_id: int, key: str, *, for_update: bool = False
    ) -> OntologyObjectInstanceRecord | None:
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.ontology_id == ontology_id,
            OntologyObjectInstanceRecord.instance_key == key,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def instance_counts(self, ontology_id: int, release_id: int | None) -> dict[str, int]:
        stmt = (
            select(OntologyObjectInstanceRecord.object_type_id, func.count())
            .where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyObjectInstanceRecord.object_type_id)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def instance_source_counts(self, ontology_id: int, release_id: int) -> dict[str, int]:
        stmt = (
            select(OntologyObjectInstanceRecord.source, func.count())
            .where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyObjectInstanceRecord.source)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def link_counts(self, ontology_id: int, release_id: int | None) -> dict[str, int]:
        stmt = (
            select(OntologyLinkInstanceRecord.link_type_id, func.count())
            .where(
                OntologyLinkInstanceRecord.ontology_id == ontology_id,
                OntologyLinkInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyLinkInstanceRecord.link_type_id)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def total_instances(self, ontology_ids: Sequence[int]) -> dict[int, int]:
        if not ontology_ids:
            return {}
        stmt = (
            select(OntologyObjectInstanceRecord.ontology_id, func.count())
            .where(
                OntologyObjectInstanceRecord.ontology_id.in_(set(ontology_ids)),
                OntologyObjectInstanceRecord.release_id.is_not(None),
            )
            .group_by(OntologyObjectInstanceRecord.ontology_id)
        )
        return {int(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    def object_page_query(
        self,
        ontology_id: int,
        release_id: int,
        type_id: str,
        *,
        keyword: str | None,
        filters: dict[str, list[Any]],
        source: str | None,
        computed_names: set[str],
    ) -> Select[tuple[OntologyObjectInstanceRecord]]:
        model = OntologyObjectInstanceRecord
        stmt = select(model).where(
            model.ontology_id == ontology_id,
            model.release_id == release_id,
            model.object_type_id == type_id,
        )
        if source:
            stmt = stmt.where(model.source == source)
        if keyword:
            pattern = f"%{keyword}%"
            stmt = stmt.where(
                or_(
                    model.instance_key.ilike(pattern),
                    model.primary_key_value.ilike(pattern),
                    func.cast(model.properties, Text()).ilike(pattern),
                )
            )
        for name, values in filters.items():
            column = model.computed if name in computed_names else model.properties
            options = [column.contains({name: value}) for value in values if value is not None]
            if any(value is None for value in values):
                options.append(column[name].astext.is_(None))
            if options:
                stmt = stmt.where(or_(*options))
        return stmt

    def link_page_query(
        self,
        ontology_id: int,
        release_id: int,
        type_id: str,
        *,
        keyword: str | None,
        filters: dict[str, list[Any]],
    ) -> Select[tuple[OntologyLinkInstanceRecord]]:
        model = OntologyLinkInstanceRecord
        stmt = select(model).where(
            model.ontology_id == ontology_id,
            model.release_id == release_id,
            model.link_type_id == type_id,
        )
        if keyword:
            pattern = f"%{keyword}%"
            stmt = stmt.where(
                or_(
                    model.link_key.ilike(pattern),
                    func.cast(model.properties, Text()).ilike(pattern),
                )
            )
        for name, values in filters.items():
            options = [
                model.properties.contains({name: value}) for value in values if value is not None
            ]
            if options:
                stmt = stmt.where(or_(*options))
        return stmt

    async def page(
        self, stmt: Select[Any], order: Sequence[Any], offset: int, limit: int
    ) -> tuple[list[Any], int]:
        total = int(await self.db.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        rows = list(await self.db.scalars(stmt.order_by(*order).offset(offset).limit(limit)))
        return rows, total

    async def links(
        self, ontology_id: int, release_id: int | None, type_ids: Sequence[str] | None = None
    ) -> list[OntologyLinkInstanceRecord]:
        stmt = select(OntologyLinkInstanceRecord).where(
            OntologyLinkInstanceRecord.ontology_id == ontology_id,
            OntologyLinkInstanceRecord.release_id == release_id,
        )
        if type_ids is not None:
            stmt = stmt.where(OntologyLinkInstanceRecord.link_type_id.in_(list(type_ids)))
        return list(await self.db.scalars(stmt))

    async def links_by_keys(
        self, ontology_id: int, keys: Sequence[str]
    ) -> dict[str, OntologyLinkInstanceRecord]:
        if not keys:
            return {}
        result: dict[str, OntologyLinkInstanceRecord] = {}
        for start in range(0, len(keys), 1000):
            stmt = select(OntologyLinkInstanceRecord).where(
                OntologyLinkInstanceRecord.ontology_id == ontology_id,
                OntologyLinkInstanceRecord.link_key.in_(list(keys[start : start + 1000])),
            )
            result.update({item.link_key: item for item in await self.db.scalars(stmt)})
        return result

    async def links_from(self, instance_id: int, link_type_id: str) -> list[OntologyLinkInstanceRecord]:
        """以该实例为源端的某类关系，按 link_key 排序。"""
        model = OntologyLinkInstanceRecord
        stmt = (
            select(model)
            .where(model.source_instance_id == instance_id, model.link_type_id == link_type_id)
            .order_by(model.link_key)
        )
        return list(await self.db.scalars(stmt))

    async def instance_by_id(self, record_id: int) -> OntologyObjectInstanceRecord | None:
        return await self.db.get(OntologyObjectInstanceRecord, record_id)

    async def links_touching(self, instance_ids: Sequence[int]) -> list[OntologyLinkInstanceRecord]:
        if not instance_ids:
            return []
        ids = list(set(instance_ids))
        stmt = select(OntologyLinkInstanceRecord).where(
            or_(
                OntologyLinkInstanceRecord.source_instance_id.in_(ids),
                OntologyLinkInstanceRecord.target_instance_id.in_(ids),
            )
        )
        return list(await self.db.scalars(stmt))

    async def delete_projection(self, ontology_id: int) -> None:
        await self.db.execute(
            delete(OntologyLinkInstanceRecord).where(
                OntologyLinkInstanceRecord.ontology_id == ontology_id
            )
        )
        await self.db.execute(
            delete(OntologyObjectInstanceRecord).where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id
            )
        )

    async def legacy_counts(self, ontology_id: int) -> tuple[int, int]:
        objects = await self.db.scalar(
            select(func.count()).where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.release_id.is_(None),
            )
        )
        links = await self.db.scalar(
            select(func.count()).where(
                OntologyLinkInstanceRecord.ontology_id == ontology_id,
                OntologyLinkInstanceRecord.release_id.is_(None),
            )
        )
        return int(objects or 0), int(links or 0)

    async def adopt_legacy(self, ontology_id: int, release_id: int) -> None:
        for model in (OntologyObjectInstanceRecord, OntologyLinkInstanceRecord, OntologyFactRecord):
            await self.db.execute(
                update(model)
                .where(model.ontology_id == ontology_id, model.release_id.is_(None))
                .values(release_id=release_id)
            )

    # -------------------------------------------------------------- 事实

    async def facts_for_subject(
        self,
        ontology_id: int,
        subject_key: str,
        *,
        property_name: str | None,
        offset: int,
        limit: int,
    ) -> list[OntologyFactRecord]:
        stmt = select(OntologyFactRecord).where(
            OntologyFactRecord.ontology_id == ontology_id,
            OntologyFactRecord.subject_key == subject_key,
        )
        if property_name:
            stmt = stmt.where(OntologyFactRecord.property_name == property_name)
        stmt = stmt.order_by(OntologyFactRecord.recorded_at.desc(), OntologyFactRecord.id.desc())
        return list(await self.db.scalars(stmt.offset(offset).limit(limit)))

    async def facts_as_of(
        self, ontology_id: int, subject_key: str, cutoff: datetime
    ) -> tuple[list[OntologyFactRecord], int]:
        """时刻 cutoff 的事实投影：每条 (kind, property_name) 链在该时刻前的最新一条，以及该时刻前的事实总数。

        链内 seq 随写入单调递增，取最大的 seq 就是当时的值。
        """
        model = OntologyFactRecord
        scope = (
            model.ontology_id == ontology_id,
            model.subject_key == subject_key,
            model.recorded_at <= cutoff,
        )
        latest = (
            select(model)
            .where(*scope)
            .distinct(model.kind, model.property_name)
            .order_by(model.kind, model.property_name, model.seq.desc(), model.id.desc())
        )
        total = await self.db.scalar(select(func.count()).select_from(model).where(*scope)) or 0
        return list(await self.db.scalars(latest)), int(total)

    async def first_existence_fact(self, ontology_id: int, subject_key: str) -> OntologyFactRecord | None:
        model = OntologyFactRecord
        stmt = (
            select(model)
            .where(
                model.ontology_id == ontology_id,
                model.subject_key == subject_key,
                model.kind.in_(("object", "link")),
                model.property_name == "exists",
            )
            .order_by(model.seq, model.id)
            .limit(1)
        )
        return (await self.db.scalars(stmt)).first()

    async def recent_facts(
        self, ontology_id: int, release_id: int | None, *, kind: str | None, limit: int
    ) -> list[OntologyFactRecord]:
        stmt = select(OntologyFactRecord).where(OntologyFactRecord.ontology_id == ontology_id)
        if release_id is not None:
            stmt = stmt.where(OntologyFactRecord.release_id == release_id)
        if kind:
            stmt = stmt.where(OntologyFactRecord.kind == kind)
        stmt = stmt.order_by(OntologyFactRecord.recorded_at.desc(), OntologyFactRecord.id.desc())
        return list(await self.db.scalars(stmt.limit(limit)))

    async def fact_counts(
        self, ontology_id: int, release_id: int, since: datetime | None
    ) -> dict[str, int]:
        stmt = select(OntologyFactRecord.kind, func.count()).where(
            OntologyFactRecord.ontology_id == ontology_id,
            OntologyFactRecord.release_id == release_id,
        )
        if since is not None:
            stmt = stmt.where(OntologyFactRecord.recorded_at >= since)
        stmt = stmt.group_by(OntologyFactRecord.kind)
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    # -------------------------------------------------------------- 映射数据源与运行开关

    async def mapping_sources(self, release_id: int) -> list[OntologyMappingSourceRecord]:
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.release_id == release_id
        )
        return list(await self.db.scalars(stmt.order_by(OntologyMappingSourceRecord.id)))

    async def mapping_sources_for(
        self, release_id: int, mapping_id: str, *, for_update: bool = False
    ) -> list[OntologyMappingSourceRecord]:
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.release_id == release_id,
            OntologyMappingSourceRecord.mapping_id == mapping_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return list(await self.db.scalars(stmt))

    async def mapping_sources_by_dataset(
        self, dataset_ids: Sequence[int]
    ) -> list[OntologyMappingSourceRecord]:
        if not dataset_ids:
            return []
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.dataset_id.in_(set(dataset_ids))
        )
        return list(await self.db.scalars(stmt))

    async def sentinel_runtimes(self, release_id: int) -> dict[str, OntologySentinelRuntimeRecord]:
        stmt = select(OntologySentinelRuntimeRecord).where(
            OntologySentinelRuntimeRecord.release_id == release_id
        )
        return {str(item.sentinel_id): item for item in await self.db.scalars(stmt)}

    async def sentinel_runtime(
        self, release_id: int, sentinel_id: str, *, for_update: bool = False
    ) -> OntologySentinelRuntimeRecord | None:
        stmt = select(OntologySentinelRuntimeRecord).where(
            OntologySentinelRuntimeRecord.release_id == release_id,
            OntologySentinelRuntimeRecord.sentinel_id == sentinel_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def clear_sentinel_state(self, release_id: int, sentinel_id: str) -> None:
        """清掉一个哨兵的命中、模式状态和事件游标；动作日志对命中行的引用由外键置空。"""
        for model in (
            OntologySentinelMatchRecord,
            OntologySentinelPatternStateRecord,
            OntologySentinelPatternCursorRecord,
        ):
            await self.db.execute(
                delete(model).where(
                    model.release_id == release_id, model.sentinel_id == sentinel_id
                )
            )

    async def action_runtimes(self, release_id: int) -> dict[str, OntologyActionRuntimeRecord]:
        stmt = select(OntologyActionRuntimeRecord).where(
            OntologyActionRuntimeRecord.release_id == release_id
        )
        return {str(item.action_id): item for item in await self.db.scalars(stmt)}

    async def dynamic_sentinels(
        self, ontology_id: int, *, release_id: int | None = None
    ) -> list[OntologyDynamicSentinelRecord]:
        stmt = select(OntologyDynamicSentinelRecord).where(
            OntologyDynamicSentinelRecord.ontology_id == ontology_id,
            OntologyDynamicSentinelRecord.retired_at.is_(None),
        )
        if release_id is not None:
            stmt = stmt.where(OntologyDynamicSentinelRecord.bound_release_id == release_id)
        return list(await self.db.scalars(stmt.order_by(OntologyDynamicSentinelRecord.id)))

    async def dynamic_sentinel(
        self, ontology_id: int, sentinel_id: str, *, for_update: bool = False
    ) -> OntologyDynamicSentinelRecord | None:
        stmt = select(OntologyDynamicSentinelRecord).where(
            OntologyDynamicSentinelRecord.ontology_id == ontology_id,
            OntologyDynamicSentinelRecord.sentinel_id == sentinel_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def upsert_action_runtime(
        self,
        ontology_id: int,
        release_id: int,
        action_id: str,
        requires_approval: bool,
        actor: int | None,
    ) -> None:
        stmt = pg_insert(OntologyActionRuntimeRecord).values(
            ontology_id=ontology_id,
            release_id=release_id,
            action_id=action_id,
            requires_approval=requires_approval,
            changed_by_user_id=actor,
        )
        await self.db.execute(
            stmt.on_conflict_do_update(
                index_elements=["release_id", "action_id"],
                set_={
                    "requires_approval": requires_approval,
                    "changed_by_user_id": actor,
                    "updated_at": func.now(),
                },
            )
        )

    # -------------------------------------------------------------- 哨兵命中与触发

    async def matches(self, release_id: int, sentinel_id: str) -> dict[str, OntologySentinelMatchRecord]:
        stmt = select(OntologySentinelMatchRecord).where(
            OntologySentinelMatchRecord.release_id == release_id,
            OntologySentinelMatchRecord.sentinel_id == sentinel_id,
        )
        return {item.match_key: item for item in await self.db.scalars(stmt.with_for_update())}

    async def notifications(
        self, ontology_id: int, release_id: int | None, *, history: bool, limit: int
    ) -> list[OntologyNotificationRecord]:
        model = OntologyNotificationRecord
        stmt = select(model).where(model.ontology_id == ontology_id)
        if not history:
            stmt = stmt.where(model.release_id == release_id)
        return list(
            await self.db.scalars(stmt.order_by(model.created_at.desc(), model.id.desc()).limit(limit))
        )

    async def match(self, match_id: int) -> OntologySentinelMatchRecord | None:
        return await self.db.get(OntologySentinelMatchRecord, match_id)

    async def firings(
        self, ontology_id: int, release_id: int | None, limit: int
    ) -> list[OntologySentinelFiringRecord]:
        stmt = select(OntologySentinelFiringRecord).where(
            OntologySentinelFiringRecord.ontology_id == ontology_id
        )
        if release_id is not None:
            stmt = stmt.where(OntologySentinelFiringRecord.release_id == release_id)
        stmt = stmt.order_by(
            OntologySentinelFiringRecord.created_at.desc(), OntologySentinelFiringRecord.id.desc()
        )
        return list(await self.db.scalars(stmt.limit(limit)))

    async def firing_days(
        self, ontology_id: int, release_id: int, start: datetime, end: datetime
    ) -> list[tuple[str, str, int]]:
        day = func.to_char(
            func.timezone("UTC", OntologySentinelFiringRecord.created_at), "YYYY-MM-DD"
        )
        stmt = (
            select(day, OntologySentinelFiringRecord.status, func.count())
            .where(
                OntologySentinelFiringRecord.ontology_id == ontology_id,
                OntologySentinelFiringRecord.release_id == release_id,
                OntologySentinelFiringRecord.created_at >= start,
                OntologySentinelFiringRecord.created_at < end,
            )
            .group_by(day, OntologySentinelFiringRecord.status)
        )
        return [(str(row[0]), str(row[1]), int(row[2])) for row in await self.db.execute(stmt)]

    # -------------------------------------------------------------- 动作日志

    async def action_logs(
        self,
        ontology_id: int,
        *,
        release_id: int | None = None,
        status: str | None = None,
        limit: int,
    ) -> list[OntologyActionLogRecord]:
        stmt = select(OntologyActionLogRecord).where(
            OntologyActionLogRecord.ontology_id == ontology_id
        )
        if release_id is not None:
            stmt = stmt.where(OntologyActionLogRecord.release_id == release_id)
        if status is not None:
            stmt = stmt.where(OntologyActionLogRecord.status == status)
        stmt = stmt.order_by(
            OntologyActionLogRecord.executed_at.desc(), OntologyActionLogRecord.id.desc()
        )
        return list(await self.db.scalars(stmt.limit(limit)))

    async def action_log(
        self, ontology_id: int, log_id: int, *, for_update: bool = False
    ) -> OntologyActionLogRecord | None:
        stmt = select(OntologyActionLogRecord).where(
            OntologyActionLogRecord.ontology_id == ontology_id, OntologyActionLogRecord.id == log_id
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def log_by_idempotency(self, ontology_id: int, key: str) -> OntologyActionLogRecord | None:
        stmt = select(OntologyActionLogRecord).where(
            OntologyActionLogRecord.ontology_id == ontology_id,
            OntologyActionLogRecord.idempotency_key == key,
        )
        return (await self.db.scalars(stmt)).first()

    async def action_log_days(
        self, ontology_id: int, release_id: int, start: datetime, end: datetime
    ) -> list[tuple[str, str, int]]:
        day = func.to_char(func.timezone("UTC", OntologyActionLogRecord.executed_at), "YYYY-MM-DD")
        stmt = (
            select(day, OntologyActionLogRecord.status, func.count())
            .where(
                OntologyActionLogRecord.ontology_id == ontology_id,
                OntologyActionLogRecord.release_id == release_id,
                OntologyActionLogRecord.executed_at >= start,
                OntologyActionLogRecord.executed_at < end,
                OntologyActionLogRecord.dry_run.is_(False),
            )
            .group_by(day, OntologyActionLogRecord.status)
        )
        return [(str(row[0]), str(row[1]), int(row[2])) for row in await self.db.execute(stmt)]

    async def decided_logs(
        self, ontology_id: int, release_id: int, limit: int
    ) -> list[OntologyActionLogRecord]:
        stmt = (
            select(OntologyActionLogRecord)
            .where(
                OntologyActionLogRecord.ontology_id == ontology_id,
                OntologyActionLogRecord.release_id == release_id,
                OntologyActionLogRecord.status.in_(("approved", "rejected")),
            )
            .order_by(
                OntologyActionLogRecord.decided_at.desc().nulls_last(),
                OntologyActionLogRecord.id.desc(),
            )
        )
        return list(await self.db.scalars(stmt.limit(limit)))

    async def logs_by_action(
        self, ontology_id: int, release_id: int, per_action: int
    ) -> list[OntologyActionLogRecord]:
        ranked = (
            select(
                OntologyActionLogRecord.id,
                func.row_number()
                .over(
                    partition_by=OntologyActionLogRecord.action_id,
                    order_by=(
                        OntologyActionLogRecord.executed_at.desc(),
                        OntologyActionLogRecord.id.desc(),
                    ),
                )
                .label("rank"),
            )
            .where(
                OntologyActionLogRecord.ontology_id == ontology_id,
                OntologyActionLogRecord.release_id == release_id,
                OntologyActionLogRecord.dry_run.is_(False),
            )
            .subquery()
        )
        stmt = (
            select(OntologyActionLogRecord)
            .join(ranked, ranked.c.id == OntologyActionLogRecord.id)
            .where(ranked.c.rank <= per_action)
        )
        return list(await self.db.scalars(stmt))

    # -------------------------------------------------------------- outbox 与事件

    async def claim_outbox(
        self, *, now: datetime, stale_before: datetime, limit: int
    ) -> list[OntologyCdcOutboxRecord]:
        model = OntologyCdcOutboxRecord
        stmt = (
            select(model)
            .where(
                or_(
                    and_(model.status.in_(("pending", "retry")), model.available_at <= now),
                    and_(model.status == "processing", model.claimed_at < stale_before),
                )
            )
            .order_by(model.available_at, model.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list(await self.db.scalars(stmt))

    def _outbox_scope(self, ontology_id: int, release_id: int | None, history: bool) -> Select[Any]:
        """CDC 状态的统计范围：history 时取本体全部事件，否则只取指定发布的事件。"""
        model = OntologyCdcOutboxRecord
        stmt = select(model).where(model.ontology_id == ontology_id)
        if not history:
            stmt = stmt.where(model.release_id == release_id)
        return stmt

    async def outbox_status_counts(
        self, ontology_id: int, release_id: int | None, *, history: bool = False
    ) -> dict[str, int]:
        scoped = self._outbox_scope(ontology_id, release_id, history).subquery()
        stmt = select(scoped.c.status, func.count()).group_by(scoped.c.status)
        return {str(status): int(count) for status, count in await self.db.execute(stmt)}

    async def outbox_rows(
        self,
        ontology_id: int,
        release_id: int | None,
        *,
        history: bool = False,
        errors_only: bool = False,
        limit: int,
    ) -> list[OntologyCdcOutboxRecord]:
        model = OntologyCdcOutboxRecord
        stmt = self._outbox_scope(ontology_id, release_id, history)
        if errors_only:
            stmt = stmt.where(model.last_error.is_not(None))
        return list(await self.db.scalars(stmt.order_by(model.updated_at.desc(), model.id).limit(limit)))

    async def outbox(self, event_id: int, *, for_update: bool = False) -> OntologyCdcOutboxRecord | None:
        stmt = select(OntologyCdcOutboxRecord).where(OntologyCdcOutboxRecord.id == event_id)
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def chain_status(self, chain_id: str) -> list[OntologyCdcOutboxRecord]:
        stmt = select(OntologyCdcOutboxRecord).where(OntologyCdcOutboxRecord.chain_id == chain_id)
        return list(await self.db.scalars(stmt))

    async def release_held(self, chain_id: str) -> int:
        result = await self.db.execute(
            update(OntologyCdcOutboxRecord)
            .where(
                OntologyCdcOutboxRecord.chain_id == chain_id,
                OntologyCdcOutboxRecord.status == "held",
            )
            .values(status="pending", available_at=func.now())
        )
        return int(result.rowcount or 0)

    async def events_after(
        self, ontology_id: int, release_id: int, type_ids: Sequence[str], after_id: int, limit: int
    ) -> list[OntologySentinelEventRecord]:
        stmt = (
            select(OntologySentinelEventRecord)
            .where(
                OntologySentinelEventRecord.ontology_id == ontology_id,
                OntologySentinelEventRecord.release_id == release_id,
                OntologySentinelEventRecord.object_type_id.in_(list(type_ids)),
                OntologySentinelEventRecord.id > after_id,
            )
            .order_by(OntologySentinelEventRecord.id)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def event_values(
        self,
        ontology_id: int,
        release_id: int,
        instance_key: str,
        property_key: str,
        since: datetime,
        until_id: int,
    ) -> list[Any]:
        """窗口聚合的样本：同一实例某属性在 since 之后、到 until_id 为止的业务变化新值（不含发布激活）。"""
        model = OntologySentinelEventRecord
        stmt = (
            select(model.new_value)
            .where(
                model.ontology_id == ontology_id,
                model.release_id == release_id,
                model.instance_key == instance_key,
                model.property_key == property_key,
                model.source == "organic",
                model.occurred_at >= since,
                model.id <= until_id,
            )
            .order_by(model.id)
        )
        return list(await self.db.scalars(stmt))

    async def cursor(
        self, ontology_id: int, release_id: int, sentinel_id: str
    ) -> OntologySentinelPatternCursorRecord:
        stmt = select(OntologySentinelPatternCursorRecord).where(
            OntologySentinelPatternCursorRecord.release_id == release_id,
            OntologySentinelPatternCursorRecord.sentinel_id == sentinel_id,
        )
        record = (await self.db.scalars(stmt.with_for_update())).first()
        if record is None:
            record = OntologySentinelPatternCursorRecord(
                ontology_id=ontology_id, release_id=release_id, sentinel_id=sentinel_id, event_id=0
            )
            self.db.add(record)
            await self.db.flush()
        return record

    async def pattern_states(
        self, release_id: int, sentinel_id: str
    ) -> dict[str, OntologySentinelPatternStateRecord]:
        stmt = select(OntologySentinelPatternStateRecord).where(
            OntologySentinelPatternStateRecord.release_id == release_id,
            OntologySentinelPatternStateRecord.sentinel_id == sentinel_id,
            OntologySentinelPatternStateRecord.status == "active",
        )
        return {item.correlation_key: item for item in await self.db.scalars(stmt.with_for_update())}

    async def purge(self, ontology_id: int) -> None:
        # 动作日志自引用、互相引用命中行：先断开再删，避免外键顺序问题。
        await self.db.execute(
            update(OntologyActionLogRecord)
            .where(OntologyActionLogRecord.ontology_id == ontology_id)
            .values(related_log_id=None, sentinel_match_id=None)
        )
        for model in PURGE_ORDER:
            await self.db.execute(delete(model).where(model.ontology_id == ontology_id))

    async def cleanup_outbox(self, before: datetime, keep: int) -> int:
        model = OntologyCdcOutboxRecord
        old = await self.db.execute(
            delete(model).where(
                model.status.in_(("completed", "superseded")), model.processed_at < before
            )
        )
        surplus_ids = (
            select(model.id)
            .where(model.status.in_(("completed", "superseded")))
            .order_by(model.id.desc())
            .offset(keep)
        )
        extra = await self.db.execute(delete(model).where(model.id.in_(surplus_ids)))
        return int((old.rowcount or 0) + (extra.rowcount or 0))

    async def cleanup_events(self, before: datetime, keep: int) -> int:
        model = OntologySentinelEventRecord
        old = await self.db.execute(delete(model).where(model.occurred_at < before))
        surplus_ids = select(model.id).order_by(model.id.desc()).offset(keep)
        extra = await self.db.execute(delete(model).where(model.id.in_(surplus_ids)))
        return int((old.rowcount or 0) + (extra.rowcount or 0))
