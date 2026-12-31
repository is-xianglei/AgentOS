"""数据资产接口的 Schema（snake_case，平台资源 ID 为 UUID）。"""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class DatasetConsumer(BaseModel):
    id: UUID
    name: str
    status: str
    domain: str
    kind: Literal["pipeline", "ontology"] = "pipeline"


class DatasetOverviewItem(BaseModel):
    id: UUID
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
    id: UUID
    name: str
    status: Literal["approved", "pending_review", "rejected"]
    row_count: int | None
    quality_score: float | None
    primary_key: str
    producer_pipeline_id: UUID | None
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
    dataset_id: UUID
    columns: list[DatasetSchemaColumn]


class MappingColumn(BaseModel):
    """仅公开连线所需的列定义，排除样本值。"""

    name: str
    display_name: str
    type: str
    nullable: bool
    is_primary_key: bool


class MappingDatasetSummary(BaseModel):
    id: UUID
    name: str
    kind: str
    source: str
    output_key: str | None = None
    primary_key: list[str]
    version_id: UUID | None
    version_no: int
    review_status: str
    has_approved_version: bool
    approved_version_id: UUID | None = None
    approved_version_no: int | None = None


class MappingDataset(MappingDatasetSummary):
    columns: list[MappingColumn] = Field(description="数据集当前字段契约")
    approved_columns: list[MappingColumn] | None = Field(
        default=None, description="试跑需回溯旧版时，该版本的列定义"
    )
    approved_primary_key: list[str] | None = None


class MappingSource(BaseModel):
    id: UUID
    name: str
    kind: Literal["pipeline", "dataset"]
    status: str
    datasets: list[MappingDatasetSummary] = Field(default_factory=list)


class MappingSourcePage(BaseModel):
    items: list[MappingSource]
    total: int
    offset: int
    limit: int


class DatasetVersionItem(BaseModel):
    id: UUID
    version_no: int
    rowcount: int | None
    storage_uri: str | None
    processed_at: datetime | None
    review_status: str
    checksum: str
    created_at: datetime
    producer_task_id: UUID | None = None
    producer_run_id: UUID | None = None


class DatasetQualityColumn(BaseModel):
    """质量报告中的逐列统计。"""

    name: str
    null_pct: float
    distinct_count: int
    inferred_type: str
    sample_values: list[str]


class DatasetQualityReport(BaseModel):
    """成品数据集质量报告，分数基于最新版本的有序抽样。"""

    dataset_id: UUID
    row_count: int = Field(description="实际参与计算的样本行数")
    column_count: int
    completeness_score: float
    uniqueness_score: float
    validity_score: float
    overall_score: float
    duplicate_count: int
    issues: list[str]
    columns: list[DatasetQualityColumn]
    sampled: bool = Field(description="数据集总行数是否超过实际样本行数")
    sample_size: int = Field(description="最多取样的行数")
    sampled_rows: int = Field(description="实际取样的行数，与 row_count 一致")
    total_rows: int = Field(description="所评估版本的总行数")
    sampling_method: Literal["first_rows_by_primary_key", "first_rows_by_all_columns"] = Field(
        description="先排序后取前 N 行，有主键按主键排序，无主键按整行排序"
    )
    version_no: int
    review_status: str


class DatasetPreview(BaseModel):
    dataset_id: UUID
    dataset_name: str
    version_no: int
    total_rows: int
    columns: list[str]
    rows: list[dict[str, Any]]
    offset: int = 0
    limit: int = 0


class CreateTableColumn(BaseModel):
    name: str = Field(description="字段标识")
    source_key: str = Field(default="", description="原始表头；空表等于字段标识")
    display_name: str = Field(default="", description="中文名")
    type: str = Field(default="string", description="string/integer/float/boolean/timestamp/json")
    nullable: bool = True


class CreateTableRequest(BaseModel):
    name: str
    columns: list[CreateTableColumn]
    primary_key: str = Field(default="", description="逗号分隔，支持复合主键")


class DatasetImportJob(BaseModel):
    job_id: UUID
    status: str
    progress: int
    phase: str
    error: str | None
    filename: str
    file_size: int
    sheet_name: str | None
    rowcount: int | None
    columns: list[dict[str, Any]]
    preview_rows: list[dict[str, Any]]
    result: dict[str, Any] | None
    created_at: datetime | None
    updated_at: datetime | None


class CreatedTable(BaseModel):
    id: UUID
    name: str
    kind: str
    columns: list[str]
    primary_key: str
    version_no: int
    rowcount: int
    source: str


class UploadVersionResult(BaseModel):
    dataset_id: UUID
    dataset_name: str
    version_no: int
    rowcount: int
    columns_added: list[str]
    columns_removed: list[str]
    consumers: list[DatasetConsumer]


class ContractRequest(BaseModel):
    primary_key: str


class ContractResult(BaseModel):
    dataset_id: UUID
    primary_key: str
    rows_validated: int


class RowEditOp(BaseModel):
    key: dict[str, Any] | None = None
    values: dict[str, Any] | None = None


class RowEditsRequest(BaseModel):
    base_version_no: int
    updates: list[RowEditOp] = Field(default_factory=list)
    inserts: list[RowEditOp] = Field(default_factory=list)
    deletes: list[RowEditOp] = Field(default_factory=list)


class RowEditResult(BaseModel):
    dataset_id: UUID
    version_no: int
    rowcount: int
    updated: int
    inserted: int
    deleted: int


class DatasetDeleteResult(BaseModel):
    status: Literal["deleted"]
    id: UUID


class CreateShareRequest(BaseModel):
    permission: str = "view"
    label: str = ""
    expires_in_days: int | None = 30


class ShareCreated(BaseModel):
    id: UUID
    token: str
    permission: str
    dataset_name: str
    expires_at: datetime | None


class ShareItem(BaseModel):
    id: UUID
    token: str | None
    permission: str
    label: str
    expires_at: datetime | None
    revoked_at: datetime | None
    created_at: datetime | None


class ShareRevoked(BaseModel):
    status: Literal["revoked"]
    id: UUID


class ShareChange(BaseModel):
    id: UUID
    dataset_id: UUID
    base_version_no: int
    status: str
    summary: dict[str, Any]
    review_comment: str
    submitted_at: datetime | None
    reviewed_at: datetime | None
    applied_version_no: int | None
    dataset_name: str | None = None
    share_label: str | None = None
    permission: str | None = None
    edits: dict[str, Any] | None = None


class ShareChangePage(BaseModel):
    items: list[ShareChange]
    total: int
    page: int
    page_size: int


class ReviewChangeRequest(BaseModel):
    decision: str
    comment: str = Field(default="", max_length=2000)


class PublicDataset(BaseModel):
    id: UUID
    name: str
    version_no: int
    total_rows: int
    columns: list[str]
    column_types: dict[str, str]
    column_meta: dict[str, dict[str, Any]]
    primary_key: str
    rows: list[dict[str, Any]]


class PublicShareInfo(BaseModel):
    permission: str
    label: str
    expires_at: datetime | None


class PublicShareView(BaseModel):
    dataset: PublicDataset
    share: PublicShareInfo
    changes: list[ShareChange]


# ---------------------------------------------------------------- 成品数据集（D2）


class CuratedPage(BaseModel):
    items: list[CuratedDataset]
    total: int
    page: int
    page_size: int


class ReviewStarted(BaseModel):
    review_id: UUID
    status: str
    dataset_version_id: UUID


class ReviewEditItem(BaseModel):
    row_pk: Any = None
    field_name: str = ""
    old_value: Any = None
    new_value: Any = None


class ReviewEditsRequest(BaseModel):
    edits: list[ReviewEditItem] = Field(default_factory=list)


class ReviewEditsResult(BaseModel):
    saved: int


class MappingDispatch(BaseModel):
    status: str
    event_id: UUID | None = None
    event_status: str | None = None
    durable: bool = True


class ReviewDecision(BaseModel):
    review_id: UUID
    status: str
    mapping_dispatch: MappingDispatch | None = None


class DiffPage(BaseModel):
    version_no: int | None
    dataset_version_id: UUID | None = None
    total: int
    rows: list[dict[str, Any]]
    offset: int
    limit: int
    has_more: bool


class DiffDelta(BaseModel):
    keyed_by: list[str] | None
    total_before: int
    total_after: int
    added_count: int
    updated_count: int
    deleted_count: int
    unchanged_count: int
    added_sample: list[dict[str, Any]]
    updated_sample: list[dict[str, Any]]
    deleted_sample: list[dict[str, Any]]
    sample_truncated: bool


class ReviewInfo(BaseModel):
    id: UUID
    dataset_version_id: UUID
    status: str
    stale: bool
    latest_dataset_version_id: UUID | None
    latest_version_no: int | None


class CuratedReviewDiff(BaseModel):
    pk: list[str]
    row_pk_encoding: str
    current_row_pks: list[str | None]
    current: DiffPage
    previous: DiffPage
    delta: DiffDelta | None
    review: ReviewInfo | None


class MigrationRequest(BaseModel):
    curated_dataset_id: UUID


class DatasetMigrationJob(BaseModel):
    job_id: UUID
    status: str
    progress: int
    phase: str
    error: str | None
    source_dataset_id: UUID | None
    source_dataset_name: str
    target_name: str
    result: dict[str, Any] | None
    created_at: datetime | None
    updated_at: datetime | None
