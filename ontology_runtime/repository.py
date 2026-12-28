"""本体运行态的持久化：实例、关系、事实、映射数据源、运行开关、哨兵、动作日志、变更事件。"""

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from itertools import batched
from typing import Any, cast
from uuid import UUID

from sqlalchemy import (
    ColumnElement,
    CursorResult,
    Numeric,
    Select,
    Text,
    case,
    delete,
    func,
    insert,
    literal,
    or_,
    select,
    union_all,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ontology_runtime.models import (
    OntologyActionLogRecord,
    OntologyActionRuntimeRecord,
    OntologyDynamicSentinelRecord,
    OntologyFactRecord,
    OntologyLinkInstanceRecord,
    OntologyMappingSourceRecord,
    OntologyNotificationRecord,
    OntologyObjectInstanceRecord,
    OntologySentinelCdcRecord,
    OntologySentinelEventRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelRuntimeRecord,
)
from ontology_runtime.queries import Metric, RelationScope, SortField

PURGE_ORDER = (
    OntologySentinelCdcRecord,
    OntologyNotificationRecord,
    OntologyActionLogRecord,
    OntologySentinelFiringRecord,
    OntologySentinelMatchRecord,
    OntologySentinelPatternStateRecord,
    OntologySentinelPatternCursorRecord,
    OntologySentinelEventRecord,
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

    # -------------------------------------------------------------- 哨兵变化执行链

    async def insert_cdc(self, values: dict[str, Any]) -> bool:
        model = OntologySentinelCdcRecord
        stmt = pg_insert(model).values(**values).on_conflict_do_nothing().returning(model.id)
        return await self.db.scalar(stmt) is not None

    async def due_cdc(
        self, now: datetime, limit: int
    ) -> list[OntologySentinelCdcRecord]:
        model = OntologySentinelCdcRecord
        stmt = (
            select(model)
            .where(model.status.not_in(("completed", "dead")), model.available_at <= now)
            .order_by(model.available_at, model.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
        return list(await self.db.scalars(stmt))

    async def lock_cdc(
        self,
        event_id: UUID,
        *,
        statuses: tuple[str, ...] = (),
        lease_id: UUID | None = None,
        ontology_id: UUID | None = None,
        release_id: UUID | None = None,
    ) -> OntologySentinelCdcRecord | None:
        model = OntologySentinelCdcRecord
        stmt = select(model).where(model.id == event_id)
        if statuses:
            stmt = stmt.where(model.status.in_(statuses))
        if lease_id is not None:
            stmt = stmt.where(model.lease_id == lease_id)
        if ontology_id is not None:
            stmt = stmt.where(model.ontology_id == ontology_id)
        if release_id is not None:
            stmt = stmt.where(model.release_id == release_id)
        stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return await self.db.scalar(stmt)

    async def cdc_counts(
        self, ontology_id: UUID, release_id: UUID, cutoff: datetime
    ) -> tuple[dict[str, int], int, int]:
        model = OntologySentinelCdcRecord
        stmt = (
            select(
                model.status,
                func.count(),
                func.count(model.last_error),
                func.count().filter(model.available_at < cutoff),
            )
            .where(model.ontology_id == ontology_id, model.release_id == release_id)
            .group_by(model.status)
        )
        totals: dict[str, int] = {}
        warnings = overdue = 0
        for status, count, errors, late in await self.db.execute(stmt):
            totals[status] = count
            if status == "completed":
                warnings = errors
            elif status != "dead":
                overdue += late
        return totals, warnings, overdue

    async def prune_completed_cdc(self, before: datetime) -> None:
        """只清理已完成任务。保留事件 ID 和唯一键，防止历史消息被再次当作新事件。"""
        model = OntologySentinelCdcRecord
        stmt = (
            update(model)
            .where(
                model.is_deleted.is_(False),
                model.status == "completed",
                model.updated_at < before,
            )
            .values(is_deleted=True, deleted_at=func.now(), payload={}, last_error=None)
            .execution_options(synchronize_session=False)
        )
        await self.db.execute(stmt)

    async def cdc_errors(
        self, ontology_id: UUID, release_id: UUID, *, dead_only: bool
    ) -> list[OntologySentinelCdcRecord]:
        model = OntologySentinelCdcRecord
        stmt = (
            select(model)
            .where(
                model.ontology_id == ontology_id,
                model.release_id == release_id,
                model.last_error.is_not(None),
            )
            .order_by(model.updated_at.desc(), model.id.desc())
            .limit(20)
        )
        if dead_only:
            stmt = stmt.where(model.status == "dead")
        return list(await self.db.scalars(stmt))

    # -------------------------------------------------------------- 实例

    async def instances(
        self, ontology_id: UUID, release_id: UUID | None, type_ids: Sequence[str] | None = None
    ) -> list[OntologyObjectInstanceRecord]:
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.ontology_id == ontology_id,
            OntologyObjectInstanceRecord.release_id == release_id,
        )
        if type_ids is not None:
            stmt = stmt.where(OntologyObjectInstanceRecord.object_type_id.in_(list(type_ids)))
        return list(await self.db.scalars(stmt))

    async def instances_by_keys(
        self, ontology_id: UUID, keys: Sequence[str], *, for_update: bool = False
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

    async def instances_by_ids(self, ids: Sequence[UUID]) -> dict[UUID, OntologyObjectInstanceRecord]:
        if not ids:
            return {}
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.id.in_(set(ids))
        )
        return {item.id: item for item in await self.db.scalars(stmt)}

    async def instance(
        self, ontology_id: UUID, key: str, *, for_update: bool = False
    ) -> OntologyObjectInstanceRecord | None:
        stmt = select(OntologyObjectInstanceRecord).where(
            OntologyObjectInstanceRecord.ontology_id == ontology_id,
            OntologyObjectInstanceRecord.instance_key == key,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def instance_counts(self, ontology_id: UUID, release_id: UUID | None) -> dict[str, int]:
        stmt = (
            select(OntologyObjectInstanceRecord.object_type_id, func.count())
            .where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyObjectInstanceRecord.object_type_id)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def instance_source_counts(self, ontology_id: UUID, release_id: UUID) -> dict[str, int]:
        stmt = (
            select(OntologyObjectInstanceRecord.source, func.count())
            .where(
                OntologyObjectInstanceRecord.ontology_id == ontology_id,
                OntologyObjectInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyObjectInstanceRecord.source)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def link_counts(self, ontology_id: UUID, release_id: UUID | None) -> dict[str, int]:
        stmt = (
            select(OntologyLinkInstanceRecord.link_type_id, func.count())
            .where(
                OntologyLinkInstanceRecord.ontology_id == ontology_id,
                OntologyLinkInstanceRecord.release_id == release_id,
            )
            .group_by(OntologyLinkInstanceRecord.link_type_id)
        )
        return {str(row[0]): int(row[1]) for row in await self.db.execute(stmt)}

    async def total_instances(self, ontology_ids: Sequence[UUID]) -> dict[UUID, int]:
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
        return {row[0]: int(row[1]) for row in await self.db.execute(stmt)}

    def object_page_query(
        self,
        ontology_id: UUID,
        release_id: UUID,
        type_id: str,
        *,
        keyword: str | None,
        instance_id: str | None = None,
        external_id: str | None = None,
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
        if instance_id is not None:
            stmt = stmt.where(model.instance_key == instance_id)
        if keyword:
            stmt = stmt.where(
                or_(
                    model.instance_key.icontains(keyword, autoescape=True),
                    model.primary_key_value.icontains(keyword, autoescape=True),
                    model.external_id.icontains(keyword, autoescape=True),
                    model.properties.cast(Text()).icontains(keyword, autoescape=True),
                    model.computed.cast(Text()).icontains(keyword, autoescape=True),
                )
            )
        if external_id is not None:
            stmt = stmt.where(model.external_id == external_id)
        for name, values in filters.items():
            column = model.computed if name in computed_names else model.properties
            options = [column.contains({name: value}) for value in values if value is not None]
            if any(value is None for value in values):
                options.append(column[name].astext.is_(None))
            if options:
                stmt = stmt.where(or_(*options))
        return stmt

    async def scoped_objects(
        self,
        stmt: Select[tuple[OntologyObjectInstanceRecord]],
        *,
        sort: Sequence[SortField],
        computed_names: set[str],
        offset: int,
        limit: int,
        relation: RelationScope | None = None,
    ) -> tuple[list[OntologyObjectInstanceRecord], int]:
        """关系查询按对端实例去重。JSONB 原值排序保留数值顺序，主键打破同值并列。"""
        model = OntologyObjectInstanceRecord
        if relation is not None:
            link = OntologyLinkInstanceRecord
            start, end = link.source_instance_id, link.target_instance_id
            if relation.direction == "incoming":
                start, end = end, start
            endpoints = select(end).where(
                link.ontology_id == relation.ontology_id,
                link.release_id == relation.release_id,
                link.link_type_id == relation.link_type_id,
                start == relation.origin_id,
            )
            stmt = stmt.where(model.id.in_(endpoints))
        order = []
        for rule in sort:
            column = model.computed if rule.field in computed_names else model.properties
            field = column[rule.field]
            expression = field.desc() if rule.direction == "desc" else field.asc()
            order.append(expression.nulls_last())
        order.append(model.id.asc())
        return await self.page(stmt, order, offset, limit)

    async def aggregate_objects(
        self,
        stmt: Select[tuple[OntologyObjectInstanceRecord]],
        metrics: Sequence[Metric],
        computed_names: set[str],
    ) -> list[int | float | None]:
        """在同一个筛选范围内完成所有指标，混入的非数值不参与数值聚合。"""
        rows = stmt.subquery()
        aggregates: list[ColumnElement[Any]] = []
        operations: dict[str, Callable[[ColumnElement[Any]], ColumnElement[Any]]] = {
            "sum": func.sum,
            "avg": func.avg,
            "min": func.min,
            "max": func.max,
        }
        for metric in metrics:
            if metric.field is None:
                aggregates.append(func.count())
                continue
            column = rows.c.computed if metric.field in computed_names else rows.c.properties
            value = column[metric.field]
            if metric.operation == "count":
                aggregates.append(func.count(value.astext))
                continue
            numeric = case((func.jsonb_typeof(value) == "number", value.astext.cast(Numeric)))
            aggregates.append(operations[metric.operation](numeric))
        query = select(*aggregates).select_from(rows)
        values = (await self.db.execute(query)).one()
        return [float(v) if v is not None and not isinstance(v, int) else v for v in values]

    def link_page_query(
        self,
        ontology_id: UUID,
        release_id: UUID,
        type_id: str,
        *,
        keyword: str | None,
        filters: dict[str, list[Any]],
        source_label: tuple[Sequence[str], str | None],
        target_label: tuple[Sequence[str], str | None],
    ) -> Select[tuple[OntologyLinkInstanceRecord]]:
        model = OntologyLinkInstanceRecord
        stmt = select(model).where(
            model.ontology_id == ontology_id,
            model.release_id == release_id,
            model.link_type_id == type_id,
        )
        if keyword:
            instance = OntologyObjectInstanceRecord
            endpoint_matches = []
            endpoints = (
                (model.source_instance_id, source_label),
                (model.target_instance_id, target_label),
            )
            for endpoint, (fields, primary) in endpoints:
                values: list[ColumnElement[Any]] = [
                    case(
                        (
                            func.jsonb_typeof(instance.properties[name]) == "string",
                            func.nullif(instance.properties[name].astext, ""),
                        )
                    )
                    for name in fields
                ]
                if primary:
                    values.append(func.nullif(instance.properties[primary].astext, ""))
                label = (
                    func.coalesce(*values, instance.primary_key_value).cast(Text())
                    if values
                    else instance.primary_key_value
                )
                endpoint_matches.append(
                    select(instance.id)
                    .where(
                        instance.id == endpoint,
                        instance.ontology_id == ontology_id,
                        instance.release_id == release_id,
                        instance.is_deleted.is_(False),
                        label.icontains(keyword, autoescape=True),
                    )
                    .exists()
                )
            stmt = stmt.where(
                or_(
                    model.link_key.icontains(keyword, autoescape=True),
                    model.properties.cast(Text()).icontains(keyword, autoescape=True),
                    *endpoint_matches,
                )
            )
        for name, values in filters.items():
            options = [
                model.properties.contains({name: value}) for value in values if value is not None
            ]
            if any(value is None for value in values):
                options.append(model.properties[name].astext.is_(None))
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
        self, ontology_id: UUID, release_id: UUID | None, type_ids: Sequence[str] | None = None
    ) -> list[OntologyLinkInstanceRecord]:
        stmt = select(OntologyLinkInstanceRecord).where(
            OntologyLinkInstanceRecord.ontology_id == ontology_id,
            OntologyLinkInstanceRecord.release_id == release_id,
        )
        if type_ids is not None:
            stmt = stmt.where(OntologyLinkInstanceRecord.link_type_id.in_(list(type_ids)))
        return list(await self.db.scalars(stmt))

    async def links_by_keys(
        self, ontology_id: UUID, keys: Sequence[str]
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

    async def links_from(self, instance_id: UUID, link_type_id: str) -> list[OntologyLinkInstanceRecord]:
        """以该实例为源端的某类关系，按 link_key 排序。"""
        model = OntologyLinkInstanceRecord
        stmt = (
            select(model)
            .where(model.source_instance_id == instance_id, model.link_type_id == link_type_id)
            .order_by(model.link_key)
        )
        return list(await self.db.scalars(stmt))

    async def links_for_instance(
        self, ontology_id: UUID, release_id: UUID, instance_id: UUID, limit: int
    ) -> list[OntologyLinkInstanceRecord]:
        model = OntologyLinkInstanceRecord
        stmt = (
            select(model)
            .where(
                model.ontology_id == ontology_id,
                model.release_id == release_id,
                or_(model.source_instance_id == instance_id, model.target_instance_id == instance_id),
            )
            .order_by(model.link_key)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def instance_by_id(self, record_id: UUID) -> OntologyObjectInstanceRecord | None:
        return await self.db.get(OntologyObjectInstanceRecord, record_id)

    async def links_touching(self, instance_ids: Sequence[UUID]) -> list[OntologyLinkInstanceRecord]:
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

    async def insert_projection(
        self,
        ontology_id: UUID,
        release_id: UUID,
        objects: Sequence[Mapping[str, Any]],
        links: Sequence[Mapping[str, Any]],
    ) -> int:
        """批量插入新投影，用新分配的对象库内 ID 关联两端，返回实际插入的关系数。"""
        rows = [
            {
                "ontology_id": ontology_id,
                "release_id": release_id,
                "object_type_id": item["object_type_id"],
                "instance_key": item["instance_key"],
                "primary_key_value": item["primary_key_value"],
                "properties": dict(item.get("properties") or {}),
                "computed": dict(item.get("computed") or {}),
                "source": item.get("source") or "pipeline",
                "external_id": item.get("external_id"),
                "source_dataset_version_id": item.get("source_dataset_version_id"),
            }
            for item in objects
        ]
        ids: dict[str, UUID] = {}
        for start in range(0, len(rows), 1000):
            result = await self.db.execute(
                insert(OntologyObjectInstanceRecord).returning(
                    OntologyObjectInstanceRecord.id, OntologyObjectInstanceRecord.instance_key
                ),
                rows[start : start + 1000],
            )
            ids.update({key: identifier for identifier, key in result.all()})
        link_rows = [
            {
                "ontology_id": ontology_id,
                "release_id": release_id,
                "link_type_id": item["link_type_id"],
                "link_key": item["link_key"],
                "source_instance_id": ids[item["source_instance_key"]],
                "target_instance_id": ids[item["target_instance_key"]],
                "properties": dict(item.get("properties") or {}),
                "source": item.get("source") or "pipeline",
                "source_dataset_version_id": item.get("source_dataset_version_id"),
            }
            for item in links
            if item["source_instance_key"] in ids and item["target_instance_key"] in ids
        ]
        for start in range(0, len(link_rows), 1000):
            batch = link_rows[start : start + 1000]
            await self.db.execute(insert(OntologyLinkInstanceRecord), batch)
        return len(link_rows)

    async def delete_projection(self, ontology_id: UUID) -> None:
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

    async def legacy_counts(self, ontology_id: UUID) -> tuple[int, int]:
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

    async def adopt_legacy(self, ontology_id: UUID, release_id: UUID) -> None:
        for model in (OntologyObjectInstanceRecord, OntologyLinkInstanceRecord, OntologyFactRecord):
            await self.db.execute(
                update(model)
                .where(model.ontology_id == ontology_id, model.release_id.is_(None))
                .values(release_id=release_id)
            )

    # -------------------------------------------------------------- 事实

    async def facts_for_subject(
        self,
        ontology_id: UUID,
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
        self, ontology_id: UUID, subject_key: str, cutoff: datetime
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

    async def first_existence_fact(self, ontology_id: UUID, subject_key: str) -> OntologyFactRecord | None:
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
        self, ontology_id: UUID, release_id: UUID | None, *, kind: str | None, limit: int
    ) -> list[OntologyFactRecord]:
        stmt = select(OntologyFactRecord).where(OntologyFactRecord.ontology_id == ontology_id)
        if release_id is not None:
            stmt = stmt.where(OntologyFactRecord.release_id == release_id)
        if kind:
            stmt = stmt.where(OntologyFactRecord.kind == kind)
        stmt = stmt.order_by(OntologyFactRecord.recorded_at.desc(), OntologyFactRecord.id.desc())
        return list(await self.db.scalars(stmt.limit(limit)))

    async def fact_counts(
        self, ontology_id: UUID, release_id: UUID, since: datetime | None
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

    async def mapping_sources(self, release_id: UUID) -> list[OntologyMappingSourceRecord]:
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.release_id == release_id
        )
        return list(await self.db.scalars(stmt.order_by(OntologyMappingSourceRecord.id)))

    async def mapping_sources_for(
        self, release_id: UUID, mapping_id: str, *, for_update: bool = False
    ) -> list[OntologyMappingSourceRecord]:
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.release_id == release_id,
            OntologyMappingSourceRecord.mapping_id == mapping_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return list(await self.db.scalars(stmt))

    async def mapping_sources_by_dataset(
        self, dataset_ids: Sequence[UUID]
    ) -> list[OntologyMappingSourceRecord]:
        if not dataset_ids:
            return []
        stmt = select(OntologyMappingSourceRecord).where(
            OntologyMappingSourceRecord.dataset_id.in_(set(dataset_ids))
        )
        return list(await self.db.scalars(stmt))

    async def sentinel_runtimes(self, release_id: UUID) -> dict[str, OntologySentinelRuntimeRecord]:
        stmt = select(OntologySentinelRuntimeRecord).where(
            OntologySentinelRuntimeRecord.release_id == release_id
        )
        return {str(item.sentinel_id): item for item in await self.db.scalars(stmt)}

    async def sentinel_runtime(
        self, release_id: UUID, sentinel_id: str, *, for_update: bool = False
    ) -> OntologySentinelRuntimeRecord | None:
        stmt = select(OntologySentinelRuntimeRecord).where(
            OntologySentinelRuntimeRecord.release_id == release_id,
            OntologySentinelRuntimeRecord.sentinel_id == sentinel_id,
        )
        if for_update:
            stmt = stmt.with_for_update()
        return (await self.db.scalars(stmt)).first()

    async def clear_sentinel_state(self, release_id: UUID, sentinel_id: str) -> None:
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

    async def action_runtimes(self, release_id: UUID) -> dict[str, OntologyActionRuntimeRecord]:
        stmt = select(OntologyActionRuntimeRecord).where(
            OntologyActionRuntimeRecord.release_id == release_id
        )
        return {str(item.action_id): item for item in await self.db.scalars(stmt)}

    async def dynamic_sentinels(
        self, ontology_id: UUID, *, release_id: UUID | None = None
    ) -> list[OntologyDynamicSentinelRecord]:
        stmt = select(OntologyDynamicSentinelRecord).where(
            OntologyDynamicSentinelRecord.ontology_id == ontology_id,
            OntologyDynamicSentinelRecord.retired_at.is_(None),
        )
        if release_id is not None:
            stmt = stmt.where(OntologyDynamicSentinelRecord.bound_release_id == release_id)
        return list(await self.db.scalars(stmt.order_by(OntologyDynamicSentinelRecord.id)))

    async def scheduled_dynamic_sentinels(
        self, release_ids: Sequence[UUID]
    ) -> list[OntologyDynamicSentinelRecord]:
        """按当前发布批量读取待检查的动态哨兵，避免每个本体单独查询。"""
        model = OntologyDynamicSentinelRecord
        stmt = select(model).where(
            model.enabled.is_(True),
            model.retired_at.is_(None),
            or_(
                model.definition["on_schedule"].as_string() == "true",
                model.definition["trigger_mode"].as_string() == "on_pattern",
            ),
        )
        records: list[OntologyDynamicSentinelRecord] = []
        for batch in batched(release_ids, 1000):
            query = stmt.where(model.bound_release_id.in_(batch)).order_by(model.id)
            records.extend(await self.db.scalars(query))
        return records

    async def dynamic_sentinel(
        self, ontology_id: UUID, sentinel_id: str, *, for_update: bool = False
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
        ontology_id: UUID,
        release_id: UUID,
        action_id: str,
        requires_approval: bool,
        actor: UUID | None,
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

    async def matches(self, release_id: UUID, sentinel_id: str) -> dict[str, OntologySentinelMatchRecord]:
        stmt = select(OntologySentinelMatchRecord).where(
            OntologySentinelMatchRecord.release_id == release_id,
            OntologySentinelMatchRecord.sentinel_id == sentinel_id,
        )
        return {item.match_key: item for item in await self.db.scalars(stmt.with_for_update())}

    async def notifications(
        self, ontology_id: UUID, release_id: UUID | None, *, history: bool, limit: int
    ) -> list[OntologyNotificationRecord]:
        model = OntologyNotificationRecord
        stmt = select(model).where(model.ontology_id == ontology_id, model.is_deleted.is_(False))
        if not history:
            stmt = stmt.where(model.release_id == release_id)
        return list(
            await self.db.scalars(stmt.order_by(model.created_at.desc(), model.id.desc()).limit(limit))
        )

    async def match(self, match_id: UUID) -> OntologySentinelMatchRecord | None:
        return await self.db.get(OntologySentinelMatchRecord, match_id)

    async def firings(
        self, ontology_id: UUID, release_id: UUID | None, limit: int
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
        self, ontology_id: UUID, release_id: UUID, start: datetime, end: datetime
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

    def _action_log_query(
        self,
        ontology_id: UUID,
        *,
        release_id: UUID | None,
        action_id: str | None,
        status: str | None,
    ) -> Select[tuple[OntologyActionLogRecord]]:
        model = OntologyActionLogRecord
        stmt = select(model).where(model.ontology_id == ontology_id)
        if release_id is not None:
            stmt = stmt.where(model.release_id == release_id)
        if action_id is not None:
            stmt = stmt.where(model.action_id == action_id)
        if status is not None:
            stmt = stmt.where(model.status == status)
        return stmt

    async def action_logs(
        self,
        ontology_id: UUID,
        *,
        release_id: UUID | None = None,
        status: str | None = None,
        limit: int,
    ) -> list[OntologyActionLogRecord]:
        stmt = self._action_log_query(
            ontology_id, release_id=release_id, action_id=None, status=status
        )
        stmt = stmt.order_by(
            OntologyActionLogRecord.executed_at.desc(), OntologyActionLogRecord.id.desc()
        )
        return list(await self.db.scalars(stmt.limit(limit)))

    async def action_logs_page(
        self,
        ontology_id: UUID,
        *,
        release_id: UUID | None,
        action_id: str | None,
        status: str | None,
        offset: int,
        limit: int,
    ) -> tuple[list[OntologyActionLogRecord], int]:
        stmt = self._action_log_query(
            ontology_id, release_id=release_id, action_id=action_id, status=status
        )
        order = (OntologyActionLogRecord.executed_at.desc(), OntologyActionLogRecord.id.desc())
        return await self.page(stmt, order, offset, limit)

    async def action_log(
        self, ontology_id: UUID, log_id: UUID, *, for_update: bool = False
    ) -> OntologyActionLogRecord | None:
        stmt = select(OntologyActionLogRecord).where(
            OntologyActionLogRecord.ontology_id == ontology_id, OntologyActionLogRecord.id == log_id
        )
        if for_update:
            stmt = stmt.with_for_update().execution_options(populate_existing=True)
        return (await self.db.scalars(stmt)).first()

    async def log_by_idempotency(self, ontology_id: UUID, key: str) -> OntologyActionLogRecord | None:
        stmt = select(OntologyActionLogRecord).where(
            OntologyActionLogRecord.ontology_id == ontology_id,
            OntologyActionLogRecord.idempotency_key == key,
        )
        return (await self.db.scalars(stmt)).first()

    async def action_log_days(
        self, ontology_id: UUID, release_id: UUID, start: datetime, end: datetime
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

    async def approval_days(
        self, ontology_id: UUID, release_id: UUID, start: datetime, end: datetime
    ) -> list[tuple[str, str, int]]:
        """队列进入按发起时间，离开按裁决时间，窗口前未结案的请求计入首日。"""
        model = OntologyActionLogRecord
        scoped = (
            model.ontology_id == ontology_id,
            model.release_id == release_id,
            model.dry_run.is_(False),
            model.is_deleted.is_(False),
        )
        decided_status = model.status.in_(("approved", "rejected"))
        open_day = func.to_char(
            func.timezone("UTC", func.greatest(model.executed_at, start)), "YYYY-MM-DD"
        )
        opened = (
            select(open_day, literal("opened"), func.count())
            .where(
                *scoped,
                model.executed_at < end,
                or_(model.status == "pending", decided_status & (model.decided_at >= start)),
            )
            .group_by(open_day)
        )
        decided_day = func.to_char(func.timezone("UTC", model.decided_at), "YYYY-MM-DD")
        decided = (
            select(decided_day, model.status, func.count())
            .where(*scoped, decided_status, model.decided_at >= start, model.decided_at < end)
            .group_by(decided_day, model.status)
        )
        stmt = union_all(opened, decided)
        return [(str(row[0]), str(row[1]), int(row[2])) for row in await self.db.execute(stmt)]

    async def decided_logs(
        self, ontology_id: UUID, release_id: UUID, limit: int
    ) -> list[OntologyActionLogRecord]:
        stmt = (
            select(OntologyActionLogRecord)
            .where(
                OntologyActionLogRecord.ontology_id == ontology_id,
                OntologyActionLogRecord.release_id == release_id,
                OntologyActionLogRecord.status.in_(("approved", "rejected")),
                OntologyActionLogRecord.dry_run.is_(False),
                OntologyActionLogRecord.decided_at.is_not(None),
            )
            .order_by(
                OntologyActionLogRecord.decided_at.desc().nulls_last(),
                OntologyActionLogRecord.id.desc(),
            )
        )
        return list(await self.db.scalars(stmt.limit(limit)))

    async def decision_counts(self, ontology_id: UUID, release_id: UUID) -> dict[str, int]:
        model = OntologyActionLogRecord
        stmt = (
            select(model.status, func.count())
            .where(
                model.ontology_id == ontology_id,
                model.release_id == release_id,
                model.status.in_(("approved", "rejected")),
                model.dry_run.is_(False),
                model.decided_at.is_not(None),
            )
            .group_by(model.status)
        )
        return {status: int(count) for status, count in await self.db.execute(stmt)}

    async def logs_by_action(
        self, ontology_id: UUID, release_id: UUID, per_action: int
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

    # -------------------------------------------------------------- 模式匹配事件

    async def events_after(
        self, ontology_id: UUID, release_id: UUID, type_ids: Sequence[str], after_sequence: int, limit: int
    ) -> list[OntologySentinelEventRecord]:
        stmt = (
            select(OntologySentinelEventRecord)
            .where(
                OntologySentinelEventRecord.ontology_id == ontology_id,
                OntologySentinelEventRecord.release_id == release_id,
                OntologySentinelEventRecord.object_type_id.in_(list(type_ids)),
                OntologySentinelEventRecord.sequence > after_sequence,
            )
            .order_by(OntologySentinelEventRecord.sequence)
            .limit(limit)
        )
        return list(await self.db.scalars(stmt))

    async def event_values(
        self,
        ontology_id: UUID,
        release_id: UUID,
        instance_key: str,
        property_key: str,
        since: datetime,
        until_sequence: int,
    ) -> list[Any]:
        """窗口聚合的样本：同一实例某属性在 since 之后、到指定序号为止的业务变化新值（不含发布激活）。"""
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
                model.sequence <= until_sequence,
            )
            .order_by(model.sequence)
        )
        return list(await self.db.scalars(stmt))

    async def cursor(
        self, ontology_id: UUID, release_id: UUID, sentinel_id: str
    ) -> OntologySentinelPatternCursorRecord:
        stmt = select(OntologySentinelPatternCursorRecord).where(
            OntologySentinelPatternCursorRecord.release_id == release_id,
            OntologySentinelPatternCursorRecord.sentinel_id == sentinel_id,
        )
        record = (await self.db.scalars(stmt.with_for_update())).first()
        if record is None:
            record = OntologySentinelPatternCursorRecord(
                ontology_id=ontology_id, release_id=release_id, sentinel_id=sentinel_id, event_sequence=0
            )
            self.db.add(record)
            await self.db.flush()
        return record

    async def pattern_states(
        self, release_id: UUID, sentinel_id: str
    ) -> dict[str, OntologySentinelPatternStateRecord]:
        stmt = select(OntologySentinelPatternStateRecord).where(
            OntologySentinelPatternStateRecord.release_id == release_id,
            OntologySentinelPatternStateRecord.sentinel_id == sentinel_id,
            OntologySentinelPatternStateRecord.status == "active",
        )
        return {item.correlation_key: item for item in await self.db.scalars(stmt.with_for_update())}

    async def purge(self, ontology_id: UUID) -> None:
        # 动作日志自引用、互相引用命中行：先断开再删，避免外键顺序问题。
        await self.db.execute(
            update(OntologyActionLogRecord)
            .where(OntologyActionLogRecord.ontology_id == ontology_id)
            .values(related_log_id=None, sentinel_match_id=None)
        )
        for model in PURGE_ORDER:
            await self.db.execute(delete(model).where(model.ontology_id == ontology_id))

    async def cleanup_events(self, before: datetime, keep: int) -> int:
        model = OntologySentinelEventRecord
        old = await self.db.execute(delete(model).where(model.occurred_at < before))
        surplus_ids = select(model.id).order_by(model.sequence.desc()).offset(keep)
        extra = await self.db.execute(delete(model).where(model.id.in_(surplus_ids)))
        old_count = cast(CursorResult[Any], old).rowcount or 0
        extra_count = cast(CursorResult[Any], extra).rowcount or 0
        return int(old_count + extra_count)
