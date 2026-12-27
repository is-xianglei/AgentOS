"""数据集目录与生产、消费关系查询。"""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset.schemas import (
    DatasetConsumer,
    DatasetOverviewItem,
    DatasetOverviewPage,
    DatasetVersionItem,
)
from dataset.service import MANUAL_SOURCES, DatasetService, version_item
from dataset.tasks.service import TaskService
from ontology_runtime.service import OntologyRuntimeService


class DatasetCatalogService(DatasetService):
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
