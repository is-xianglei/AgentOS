"""数据资产接口的 Schema（snake_case，平台资源 ID 为 int）。"""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


class DatasetConsumer(BaseModel):
    id: int
    name: str
    status: str
    domain: str
    kind: Literal["pipeline", "ontology"] = "pipeline"


class DatasetOverviewItem(BaseModel):
    id: int
    name: str
    raw_name: str
    kind: str
    primary_key: str
    source: str
    connection_name: str
    version_count: int
    latest_version_no: int
    rowcount: int | None
    consumers: list[DatasetConsumer]
    created_at: datetime | None
    updated_at: datetime | None


class DatasetOverviewPage(BaseModel):
    items: list[DatasetOverviewItem]
    total: int
    page: int
    page_size: int


class CuratedDataset(BaseModel):
    id: int
    name: str
    status: Literal["approved", "pending_review", "rejected"]
    row_count: int | None
    quality_score: float | None
    primary_key: str
    producer_pipeline_id: int | None
    output_key: str | None
    has_review_evidence: bool
    created_at: datetime | None
    updated_at: datetime | None


class DatasetSchemaColumn(BaseModel):
    name: str
    display_name: str
    display_name_configured: bool
    type: str
    nullable: bool
    is_primary_key: bool
    sample_values: list[Any]


class DatasetSchema(BaseModel):
    dataset_id: int
    columns: list[DatasetSchemaColumn]


class DatasetVersionItem(BaseModel):
    id: int
    version_no: int
    rowcount: int | None
    storage_uri: str | None
    processed_at: datetime | None
    review_status: str
    checksum: str
    created_at: datetime


class DatasetPreview(BaseModel):
    dataset_id: int
    dataset_name: str
    version_no: int
    total_rows: int
    columns: list[str]
    rows: list[dict[str, Any]]


class PipelineItem(BaseModel):
    id: int
    name: str
    domain: str
    description: str
    source_dataset_id: int | None
    status: str
    engine: str
    enabled: bool
    version: int
    target_curated_ids: list[int]
    task_count: int
    created_at: datetime | None
    updated_at: datetime | None
    last_run_status: str | None
    last_run_at: datetime | None
    last_run_error: str | None


class ReviewRequest(BaseModel):
    decision: Literal["approved", "rejected"]
    note: str = Field(default="", max_length=2000)
