"""数据集目录与生产、消费关系查询。"""

from collections.abc import Sequence
from typing import Any, Literal
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from authorization.catalog import Permission
from authorization.service import AuthorizationService
from dataset.models import DatasetRecord, DatasetVersionRecord
from dataset.pipeline.service import PipelineService
from dataset.rows import parse_primary_key, version_primary_key
from dataset.schemas import (
    DatasetConsumer,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetVersionItem,
    MappingColumn,
    MappingDataset,
    MappingDatasetSummary,
    MappingSource,
    MappingSourcePage,
)
from dataset.service import MANUAL_SOURCES, DatasetService, dataset_error, version_item
from dataset.tasks.service import TaskService
from ontology_runtime.service import OntologyRuntimeService


def _mapping_columns(
    columns: Sequence[dict[str, Any]], primary_key: Sequence[str],
) -> list[MappingColumn]:
    keys = set(primary_key)
    result = []
    for column in columns:
        name = str(column["name"])
        result.append(
            MappingColumn(
                name=name,
                display_name=str(column.get("display_name") or name),
                type=str(column.get("type") or "string"),
                nullable=bool(column.get("nullable", True)),
                is_primary_key=name in keys,
            )
        )
    return result


class DatasetCatalogService(DatasetService):
    async def _mapping_summaries(
        self, records: Sequence[DatasetRecord],
    ) -> dict[UUID, tuple[MappingDatasetSummary, DatasetVersionRecord | None]]:
        versions = await self.repo.mapping_versions(records)
        approved = {
            version.dataset_id: version for version in versions.values()
            if version.review_status in {"approved", "not_required"}
        }
        result = {}
        for record in records:
            current = versions.get(record.latest_version_id) if record.latest_version_id else None
            if current and current.dataset_id != record.id:
                raise dataset_error("validation_failed", "当前数据集与最新版本不匹配")
            # 与试跑的 pin 规则一致，原始数据集直接使用最新版本。
            effective = approved.get(record.id) if record.kind == "curated" else current
            summary = MappingDatasetSummary(
                id=record.id,
                name=record.name,
                kind=record.kind,
                source=record.source,
                output_key=record.output_key,
                primary_key=parse_primary_key(record.primary_key),
                version_id=current.id if current else None,
                version_no=current.version_no if current else 0,
                review_status=current.review_status if current else "not_required",
                has_approved_version=effective is not None,
                approved_version_id=effective.id if effective else None,
                approved_version_no=effective.version_no if effective else None,
            )
            result[record.id] = (summary, effective)
        return result

    async def mapping_sources(
        self,
        workspace_id: UUID,
        user_id: UUID,
        *,
        kind: Literal["pipeline", "dataset"],
        search: str = "",
        offset: int = 0,
        limit: int = 20,
    ) -> MappingSourcePage:
        """从本工作区保存的流水线和数据资产中查找映射源，不读取外部源库。"""
        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.DATASET_READ)
        if offset < 0 or not 1 <= limit <= 200 or len(search) > 200:
            raise dataset_error("validation_failed", "请核对映射源的分页参数与搜索词长度")
        if kind == "pipeline":
            items, total = await PipelineService(self.db).mapping_sources(
                workspace_id, user_id, search=search.strip(), offset=offset, limit=limit,
            )
            pipelines = {item.id: item for item in items}
            outputs = await self.repo.mapping_outputs(workspace_id, list(pipelines))
            summaries = await self._mapping_summaries(outputs)
            for output in outputs:
                if output.producer_pipeline_id in pipelines:
                    pipelines[output.producer_pipeline_id].datasets.append(summaries[output.id][0])
        elif kind == "dataset":
            records, total = await self.repo.list(
                workspace_id, search=search.strip(), offset=offset, limit=limit,
            )
            summaries = await self._mapping_summaries(records)
            items = [
                MappingSource(
                    id=item.id, name=item.name, kind="dataset", status=item.review_status,
                    datasets=[item],
                )
                for item, _ in summaries.values()
            ]
        else:
            raise dataset_error("validation_failed", "请选择流水线或数据集")
        return MappingSourcePage(items=items, total=total, offset=offset, limit=limit)

    async def mapping_datasets(
        self,
        workspace_id: UUID,
        user_id: UUID,
        dataset_ids: Sequence[UUID],
        *,
        for_share: bool = False,
    ) -> dict[UUID, MappingDataset]:
        """只取字段元数据。待审或驳回时同时给出试跑将使用的历史版本契约。"""
        await AuthorizationService(self.db).require(workspace_id, user_id, Permission.DATASET_READ)
        records = await self.by_ids(workspace_id, dataset_ids, for_share=for_share)
        summaries = await self._mapping_summaries(list(records.values()))
        result = {}
        for key, record in records.items():
            summary, effective = summaries[key]
            columns = _mapping_columns(record.columns, summary.primary_key)
            approved_key = None
            approved_columns = None
            if effective and effective.id != summary.version_id:
                approved_key = list(version_primary_key(effective.columns, summary.primary_key))
                approved_columns = _mapping_columns(effective.columns, approved_key)
            result[key] = MappingDataset(
                **summary.model_dump(), columns=columns, approved_primary_key=approved_key,
                approved_columns=approved_columns,
            )
        return result

    async def overview(
        self,
        workspace_id: UUID,
        *,
        page: int,
        page_size: int,
        source: str | None,
        search: str = "",
        sort_by: str = "updated_at",
    ) -> DatasetOverviewPage:
        # 同参考：source=manual 指人工数据集（文件上传与在线建表），其余取值按来源精确过滤。
        sources = MANUAL_SOURCES if source == "manual" else ((source,) if source else None)
        records, total = await self.repo.list(
            workspace_id,
            kind="raw",
            sources=sources,
            search=search.strip(),
            sort_by=sort_by,
            offset=(page - 1) * page_size,
            limit=page_size,
        )
        ids = [item.id for item in records]
        stats = await self.repo.version_stats(ids)
        latest = await self.repo.versions_by_ids(
            [item.latest_version_id for item in records if item.latest_version_id]
        )
        consumers: dict[UUID, list[DatasetConsumer]] = {key: [] for key in ids}
        for pipeline in await self.repo.pipelines_consuming(ids):
            source_id = pipeline.source_dataset_id
            if source_id is not None and source_id in consumers:
                consumers[source_id].append(
                    DatasetConsumer(
                        id=pipeline.id,
                        name=pipeline.name,
                        status=pipeline.status,
                        domain=pipeline.domain,
                        kind="pipeline",
                    )
                )
        consumers_by_dataset = await OntologyRuntimeService(self.db).dataset_consumers(ids)
        for dataset_id, ontologies in consumers_by_dataset.items():
            consumers.setdefault(dataset_id, []).extend(
                DatasetConsumer(**item) for item in ontologies
            )
        items = []
        for record in records:
            count, latest_no = stats.get(record.id, (0, 0))
            version_id = record.latest_version_id
            version = latest.get(version_id) if version_id is not None else None
            items.append(
                DatasetOverviewItem(
                    id=record.id,
                    name=record.name,
                    raw_name=record.output_key or record.name,
                    kind="manual" if record.source == "manual" else "raw",
                    primary_key=record.primary_key,
                    source=record.source,
                    connection_name=record.connection_name,
                    version_count=count,
                    latest_version_no=latest_no,
                    rowcount=version.rowcount if version is not None else None,
                    consumers=consumers.get(record.id, []),
                    created_at=record.created_at,
                    updated_at=record.updated_at,
                )
            )
        return DatasetOverviewPage(items=items, total=total, page=page, page_size=page_size)

    async def version_items(self, workspace_id: UUID, dataset_id: UUID) -> list[DatasetVersionItem]:
        dataset = await self.get(workspace_id, dataset_id)
        versions = await self.repo.versions(dataset.id)
        if dataset.kind != "curated":
            return [version_item(item) for item in versions]
        producer_runs = await TaskService(self.db).producer_runs_by_version(
            workspace_id, [item.id for item in versions]
        )
        return [version_item(item, producer_runs.get(item.id)) for item in versions]


async def list_overview(
    db: AsyncSession,
    workspace_id: UUID,
    page: int,
    page_size: int,
    source: str | None,
    search: str = "",
    sort_by: str = "updated_at",
) -> DatasetOverviewPage:
    return await DatasetCatalogService(db).overview(
        workspace_id, page=page, page_size=page_size, source=source, search=search, sort_by=sort_by
    )


async def list_versions(
    db: AsyncSession, workspace_id: UUID, dataset_id: UUID
) -> list[DatasetVersionItem]:
    return await DatasetCatalogService(db).version_items(workspace_id, dataset_id)
