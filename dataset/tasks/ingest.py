"""数据任务入湖的数据层（docs/data-integration-design.html T4，照参考 lake_gate 与 lake_store）。

认领时记录成品数据集基线，事务外分批校验、转换并排序暂存。
收尾时调用方持有流水线行锁，复核基线后在同一事务内写入所有批次、版本、变更集和水位。
"""

import hashlib
import json
from collections.abc import AsyncIterator, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset import lake
from dataset.models import (
    DatasetChangesetRecord,
    DatasetRecord,
    DatasetVersionRecord,
    PipelineRecord,
)
from dataset.pipeline import contract
from dataset.pipeline.batches import SortedRows
from dataset.repository import DatasetRepository
from dataset.rows import (
    Row,
    RowChange,
    change_bytes,
    diff_rows,
    infer_type,
    parse_primary_key,
    row_pk,
    to_text,
)
from dataset.service import dataset_error

OUTPUT_KEY = "default"
SAMPLE_ROWS = 50
IMPACT_SAMPLE = 50
DELETED_FLAG = "__deleted__"
DELETED_AT = "__deleted_at__"
MARKERS = (DELETED_FLAG, DELETED_AT)
WRITE_MODES = ("overwrite", "append", "upsert", "append_dedup")
_SOFT_TRUE = frozenset({"1", "true", "yes", "y", "t", "是", "删除", "已删除"})
_SLIM_CHARS = 200


@dataclass(frozen=True)
class IngestBaseline:
    """记录取数前的目标身份、版本和入湖所需的结构，不携带 ORM 对象。"""

    dataset_id: UUID | None
    version_id: UUID | None
    name: str
    primary_key: str = ""
    columns: tuple[dict[str, Any], ...] = ()
    version_checksum: str | None = None
    row_count: int | None = None


@dataclass(frozen=True)
class IngestRequest:
    """一次入湖的输入：任务配置、发布契约与引擎原始输出。"""

    workspace_id: UUID
    write_mode: str
    skip_empty: bool
    soft_delete_column: str
    cursor_column: str
    definitions: tuple[dict[str, Any], ...]
    engine_columns: tuple[str, ...]
    rows: Sequence[dict[str, Any]] | AsyncIterator[list[dict[str, Any]]]
    actor_user_id: UUID | None = None
    recover_legacy_cursor: bool = False
    cursor_since: str | None = None


@dataclass(frozen=True)
class IngestOutcome:
    output: dict[str, Any]
    curated_dataset_id: UUID | None
    dataset_version_id: UUID | None
    rows_out: int
    lake_rows: int | None
    watermark: str | None
    skipped: bool
    warnings: tuple[str, ...] = field(default_factory=tuple)

    @property
    def impact_summary(self) -> dict[str, int] | None:
        impact = self.output.get("lake_impact")
        if not impact:
            return None
        return {
            "added": int(impact["added_count"]),
            "updated": int(impact["updated_count"]),
            "deleted": int(impact["deleted_count"]),
        }


@runtime_checkable
class SupportsClose(Protocol):
    async def aclose(self) -> None: ...


def normalize_write_mode(mode: str | None) -> str:
    value = (mode or "").strip() or "overwrite"
    if value not in WRITE_MODES:
        raise dataset_error(
            "validation_failed",
            f"不支持的入库方式「{value}」。允许值：{sorted(WRITE_MODES)}；"
            "为避免误覆盖资产，系统不会把未知方式回退为 overwrite。",
        )
    return value


def soft_deleted(value: Any) -> bool:
    return value is not None and str(value).strip().lower() in _SOFT_TRUE


def _watermark_value(value: str, field_type: str) -> str | int | Decimal | datetime:
    if field_type == "integer":
        return int(value.replace(",", ""))
    if field_type == "float":
        number = Decimal(value.replace(",", ""))
        if not number.is_finite():
            raise ValueError("水位必须是有限数值")
        return number
    if field_type == "timestamp":
        return datetime.fromisoformat(value.strip().replace("/", "-"))
    if field_type == "string":
        return value
    raise ValueError("增量游标必须是文本、数值或时间")


def max_watermark(previous: str | None, candidate: str | None, field_type: str) -> str | None:
    """按契约比较水位，保留原始文本，避免数值精度损失和时区误判。"""
    if not candidate:
        return previous or None
    try:
        current = _watermark_value(candidate, field_type)
        if previous:
            prior = _watermark_value(previous, field_type)
            if isinstance(prior, str) and isinstance(current, str):
                return max(previous, candidate)
            if isinstance(prior, datetime) and isinstance(current, datetime):
                return previous if prior >= current else candidate
            if isinstance(prior, (int, Decimal)) and isinstance(current, (int, Decimal)):
                return previous if prior >= current else candidate
            raise TypeError("增量水位类型不一致")
    except (ValueError, TypeError, InvalidOperation) as exc:
        raise dataset_error(
            "validation_failed", "增量水位无法按声明类型比较，请检查游标值、字段类型和时区。"
        ) from exc
    return candidate


def slim_row(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """样本行：去掉 content，日期转 ISO 文本，长文本截到 200 字符。"""
    result: dict[str, Any] = {}
    for key, value in (row or {}).items():
        if key == "content":
            continue
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False, default=str)
        elif isinstance(value, (date, time)):
            value = value.isoformat()
        elif isinstance(value, (Decimal, UUID, timedelta)):
            # MySQL TIME 和 PostgreSQL interval 可能是时长，沿用湖表文本表示，保留符号和天数。
            value = str(value)
        if isinstance(value, str) and len(value) > _SLIM_CHARS:
            value = value[:_SLIM_CHARS] + "…"
        result[key] = value
    return result


def resolve_primary_key(
    name: str, mode: str, pipeline_pk: Sequence[str], lake_pk: Sequence[str]
) -> tuple[list[str], str, str | None]:
    """照参考 resolve_pk：只有全量覆盖能改写湖内主键声明。返回 (主键, 来源, 警告)。"""
    pipe, lake_keys = list(pipeline_pk), list(lake_pk)
    if mode != "overwrite" and pipe and lake_keys and pipe != lake_keys:
        raise dataset_error(
            "validation_failed",
            f"数据集「{name}」湖中已声明主键 {lake_keys}，与流水线契约的 {pipe} 不一致。"
            "主键是该资产的身份契约，增量/合并入库不能改写；若确需变更，请以「全量覆盖」入库方式运行一次"
            "重建该资产（重建会重写湖中声明），或修改流水线契约与湖中声明保持一致。",
        )
    if mode == "overwrite" and pipe and pipe != lake_keys:
        warning = (
            f"本次全量覆盖将重写湖中主键声明：{','.join(lake_keys)} → {','.join(pipe)}"
            "（原声明派生的实例身份将随重建作废）"
            if lake_keys
            else None
        )
        return pipe, "pipeline", warning
    if lake_keys:
        return lake_keys, "lake", None
    if pipe:
        return pipe, "pipeline", None
    return [], "", None


def _normalize_output(name: str, rows: Sequence[Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for index, row in enumerate(rows, start=1):
        if not isinstance(row, Mapping):
            raise dataset_error(
                "validation_failed",
                f"数据集「{name}」第 {index} 行不是对象（实际为 {type(row).__name__}）。"
                "流水线输出必须是行式数据：每行一个 {列名: 值} 对象。",
            )
        item: dict[str, Any] = {}
        for key, value in row.items():
            text_key = str(key)
            if isinstance(value, (bytes, bytearray)) and text_key != "content":
                raise dataset_error(
                    "validation_failed",
                    f"数据集「{name}」第 {index} 行的列「{text_key}」是二进制值（{len(value)} bytes），"
                    "无法作为行数据入湖。二进制内容请走非结构化路径（route C）或先在流水线中转码。",
                )
            item[text_key] = value
        result.append(item)
    return result


def _columns_of(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            if key != "content":
                seen.setdefault(key, None)
    return list(seen)


def _drift(baseline: Sequence[str], current: Sequence[str]) -> dict[str, list[str]] | None:
    added = [name for name in current if name not in baseline]
    missing = [name for name in baseline if name not in current]
    return {"added": added, "missing": missing} if added or missing else None


class _Changes:
    """明细按行身份有序写入，只在内存里保留分项统计和有限样本。"""

    def __init__(self) -> None:
        self.counts = {"added": 0, "updated": 0, "deleted": 0}
        self.samples: dict[str, list[dict[str, Any]]] = {key: [] for key in self.counts}
        self.digest = hashlib.sha256()

    def include(self, change: RowChange) -> None:
        kind = change.change_type
        self.digest.update(change_bytes(change))
        self.counts[kind] += 1
        if len(self.samples[kind]) >= IMPACT_SAMPLE:
            return
        if kind == "updated":
            sample = {"before": slim_row(change.old_row), "after": slim_row(change.new_row)}
        else:
            sample = slim_row(change.old_row if kind == "deleted" else change.new_row)
        self.samples[kind].append(sample)

    def impact(self, keys: Sequence[str], before: int, after: int) -> dict[str, Any]:
        return {
            "keyed_by": list(keys) or None,
            "total_before": before,
            "total_after": after,
            "added_count": self.counts["added"],
            "updated_count": self.counts["updated"],
            "deleted_count": self.counts["deleted"],
            "unchanged_count": max(0, after - self.counts["added"] - self.counts["updated"]),
            "added_sample": self.samples["added"],
            "updated_sample": self.samples["updated"],
            "deleted_sample": self.samples["deleted"],
            "sample_truncated": max(self.counts.values()) > IMPACT_SAMPLE,
        }


def _checked_rows(
    incoming: Iterator[tuple[str, Row]], name: str, primary_key: Sequence[str], mode: str
) -> Iterator[tuple[str, Row]]:
    """排序后相同主键相邻，跨批冲突与同批冲突采用相同规则。"""
    previous_key = None
    previous = None
    for key, row in incoming:
        if key == previous_key:
            if mode == "append_dedup" and previous == row:
                continue
            if primary_key:
                raise dataset_error(
                    "validation_failed",
                    f"数据集「{name}」本次输出存在主键重复，"
                    "同一主键只能对应一行。请先在源端确定要保留的记录。",
                )
        previous_key, previous = key, row
        yield key, row


def _aligned_batches(
    previous: SortedRows, incoming: Iterator[tuple[str, Row]]
) -> Iterator[tuple[list[Row], list[Row]]]:
    """按行身份归并。相等时各消费一行，无主键重复行的出现次数也能逐一核对。"""
    history = iter(previous)
    old, new = next(history, None), next(incoming, None)
    before: list[Row] = []
    after: list[Row] = []
    size = 0
    while old is not None or new is not None:
        take_old = old is not None and (new is None or old[0] <= new[0])
        take_new = new is not None and (old is None or new[0] <= old[0])
        if take_old and old is not None:
            before.append(old[1])
            size += sum(len(value) for value in old[1].values() if value)
            old = next(history, None)
        if take_new and new is not None:
            after.append(new[1])
            size += sum(len(value) for value in new[1].values() if value)
            new = next(incoming, None)
        if max(len(before), len(after)) >= 1000 or size >= 8 * 1024 * 1024:
            yield before, after
            before, after, size = [], [], 0
    if before or after:
        yield before, after


@dataclass
class _Gate:
    rows: list[dict[str, Any]]
    raw_columns: list[str]
    primary_key: list[str]
    pk_source: str
    warnings: list[str]
    filled: int
    total_cells: int
    watermark: str | None
    sample: list[dict[str, Any]]


@dataclass(frozen=True)
class StagedIngest:
    """只在 stage 上下文内消费一次，源连接已释放，临时文件归该上下文所有。"""

    baseline: IngestBaseline
    request: IngestRequest
    mode: str
    gate: _Gate
    columns: list[dict[str, Any]]
    incoming: Iterator[tuple[str, Row]]
    row_count: int


class LakeIngest:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)

    # -------------------------------------------------------------- 产物数据集

    async def baseline(self, pipeline: PipelineRecord) -> IngestBaseline:
        dataset, name = await self.target(pipeline, for_update=False)
        return await self._target_baseline(dataset, name)

    async def _target_baseline(self, dataset: DatasetRecord | None, name: str) -> IngestBaseline:
        if dataset is None:
            return IngestBaseline(dataset_id=None, version_id=None, name=name)
        # 审核批准会原地修改当前版本。收尾时已持有审核也要先锁定的数据集行。
        version = None
        if dataset.latest_version_id is not None:
            version = await self.repo.version(dataset.id, dataset.latest_version_id)
        return IngestBaseline(
            dataset_id=dataset.id,
            version_id=dataset.latest_version_id,
            name=name,
            primary_key=dataset.primary_key,
            columns=tuple(dict(column) for column in dataset.columns or []),
            version_checksum=version.checksum if version is not None else None,
            row_count=version.rowcount if version is not None else None,
        )

    async def target(
        self, pipeline: PipelineRecord, *, for_update: bool = True
    ) -> tuple[DatasetRecord | None, str]:
        """按 (producer_pipeline_id, default) 定位；首次运行按「{流水线名} curated」取名，重名加摘要。"""
        found = await self.repo.curated_by_producer(
            pipeline.workspace_id, pipeline.id, output_key=OUTPUT_KEY, for_update=for_update
        )
        if len(found) > 1:
            raise dataset_error(
                "conflict",
                f"流水线「{pipeline.name}」产物身份 ({pipeline.id}, {OUTPUT_KEY}) 对应多个资产 "
                f"{sorted(item.id for item in found)}，无法安全决定写入目标。请先保留正确资产并解除其余重复绑定。",
            )
        if found:
            return found[0], found[0].name
        base = f"{pipeline.name} curated"
        if not await self.repo.name_taken(pipeline.workspace_id, base):
            return None, base
        digest = hashlib.sha256(f"{pipeline.id}:{OUTPUT_KEY}".encode()).hexdigest()[:8]
        for index in range(1, 100):
            suffix = f" [{digest}]" if index == 1 else f" [{digest}-{index}]"
            candidate = f"{base[: 200 - len(suffix)].rstrip()}{suffix}"
            if not await self.repo.name_taken(pipeline.workspace_id, candidate):
                return None, candidate
        raise dataset_error("conflict", f"流水线「{pipeline.name}」的成品资产名称已无可用候选。")

    # -------------------------------------------------------------- 闸门

    @staticmethod
    def _gate(
        request: IngestRequest,
        name: str,
        mode: str,
        lake_pk: Sequence[str],
        batch: Sequence[dict[str, Any]],
    ) -> _Gate:
        rows = _normalize_output(name, batch)
        raw_columns = _columns_of(rows)
        definitions = list(request.definitions)
        if definitions:
            if rows and isinstance(request.rows, AsyncIterator):
                sources = {
                    item["source_key"] for item in contract.normalize_definitions(definitions)
                }
                missing = sorted(sources.difference(rows[0]))
                if missing:
                    raise dataset_error(
                        "validation_failed",
                        f"数据库查询缺少已发布的输出列 {missing[:20]}，请检查源表和业务 SQL。",
                    )
            errors = contract.validate_contract_structure(definitions)
            if errors and rows:
                raise dataset_error(
                    "validation_failed", f"数据集「{name}」的字段契约结构非法：{'；'.join(errors)}"
                )
            try:
                gated = contract.map_contract_rows(name, definitions, rows)
            except contract.PipelineContractError as exc:
                raise dataset_error("validation_failed", str(exc)) from exc
            pipeline_pk = contract.primary_keys(contract.normalize_definitions(definitions))
        else:
            gated = [{key: value for key, value in row.items() if key != "content"} for row in rows]
            pipeline_pk = []
        primary_key, pk_source, warning = resolve_primary_key(name, mode, pipeline_pk, lake_pk)
        warnings = [warning] if warning else []
        if gated and primary_key:
            present = set(_columns_of(gated))
            missing = [key for key in primary_key if key not in present]
            if missing:
                raise dataset_error(
                    "validation_failed",
                    f"数据集「{name}」本次输出中不存在主键列 {missing}（现有列：{sorted(present)[:20]}）。"
                    "请核对任务的主键配置，或调整流水线让输出携带该列。",
                )
            for row in gated:
                for key in primary_key:
                    if not (to_text(row.get(key)) or "").strip():
                        raise dataset_error(
                            "validation_failed", f"数据集「{name}」的主键列「{key}」不能为空。"
                        )
        if mode == "upsert" and not primary_key:
            raise dataset_error("validation_failed", "主键更新要求已发布的契约包含主键。")
        soft = request.soft_delete_column.strip()
        if mode == "upsert" and soft:
            now = datetime.now(UTC).isoformat()
            for row in gated:
                if soft_deleted(row.get(soft)):
                    row[DELETED_FLAG] = "True"
                    row[DELETED_AT] = now
                else:
                    row[DELETED_FLAG] = None
                    row[DELETED_AT] = None
        total_cells = sum(len(row) for row in gated)
        filled = sum(
            1
            for row in gated
            for value in row.values()
            if value is not None and str(value).strip() != ""
        )
        watermark: str | None = None
        cursor = request.cursor_column.strip()
        if cursor and gated:
            normalized = contract.normalize_definitions(definitions)
            types = {item["field_key"]: item["field_type"] for item in normalized}
            field_type = types.get(cursor, "string")
            # SQL 批次已在源端按游标有序，最后一行遵循数据库自身的排序规则。
            ordered = isinstance(request.rows, AsyncIterator)
            for row in gated:
                value = to_text(row.get(cursor))
                if not value or not value.strip():
                    raise dataset_error("validation_failed", f"增量游标列「{cursor}」不能为空。")
                watermark = max_watermark(None if ordered else watermark, value, field_type)
        return _Gate(
            rows=gated,
            raw_columns=raw_columns,
            primary_key=primary_key,
            pk_source=pk_source,
            warnings=warnings,
            filled=filled,
            total_cells=total_cells,
            watermark=watermark,
            sample=[slim_row(row) for row in gated[:SAMPLE_ROWS]],
        )

    # -------------------------------------------------------------- 事务外暂存

    @classmethod
    @asynccontextmanager
    async def stage(
        cls, baseline: IngestBaseline, request: IngestRequest
    ) -> AsyncIterator[StagedIngest]:
        """先耗尽并关闭数据源，再将可分批读取的暂存结果交给收尾事务。"""
        with SortedRows() as incoming:
            async with AsyncExitStack() as source:
                if isinstance(request.rows, AsyncIterator) and isinstance(
                    request.rows, SupportsClose
                ):
                    await source.enter_async_context(aclosing(request.rows))
                mode = normalize_write_mode(request.write_mode)
                lake_pk = parse_primary_key(baseline.primary_key)
                first: Sequence[dict[str, Any]]
                if isinstance(request.rows, AsyncIterator):
                    async for first in request.rows:
                        if first:
                            break
                    else:
                        first = []
                else:
                    first = request.rows
                gate = cls._gate(request, baseline.name, mode, lake_pk, first)
                definitions = contract.normalize_definitions(list(request.definitions))
                columns = cls._columns(baseline, definitions, gate, mode, request)
                names = [str(item["name"]) for item in columns]
                row_count = await cls._stage_batches(
                    request, baseline.name, mode, gate, lake_pk, names, incoming
                )
            yield StagedIngest(baseline, request, mode, gate, columns, iter(incoming), row_count)

    # -------------------------------------------------------------- 入湖

    async def ingest(
        self, pipeline: PipelineRecord, request: IngestRequest | StagedIngest
    ) -> IngestOutcome:
        if isinstance(request, StagedIngest):
            return await self._write(pipeline, request)
        baseline = await self.baseline(pipeline)
        async with self.stage(baseline, request) as staged:
            return await self._write(pipeline, staged)

    async def _write(self, pipeline: PipelineRecord, prepared: StagedIngest) -> IngestOutcome:
        # 首次入湖没有数据集行可锁，调用方必须先锁流水线，串行化目标的检查和创建。
        dataset, name = await self.target(pipeline)
        baseline = await self._target_baseline(dataset, name)
        if baseline != prepared.baseline:
            raise dataset_error("conflict", "取数期间目标数据集已变更，请重新运行任务。")
        request = prepared.request
        mode = prepared.mode
        gate = prepared.gate
        columns = prepared.columns
        row_count = prepared.row_count
        if not gate.rows and request.skip_empty:
            return self._skipped(pipeline, dataset, "empty_output", lake_rows=baseline.row_count)
        if not columns:
            return self._skipped(pipeline, dataset, "empty_output")
        names = [str(item["name"]) for item in columns]
        primary_key = gate.primary_key
        lake_pk = parse_primary_key(baseline.primary_key)
        warnings = list(gate.warnings)
        drift = self._schema_drift(dataset, request, gate, warnings)
        if request.recover_legacy_cursor:
            warnings.append("已重新核对旧版 SQL 增量任务的历史数据，并按源端顺序计算水位。")
        with SortedRows() as previous:
            if dataset is None:
                dataset = await self._create(pipeline, request, name, columns, primary_key, mode)
                total_before = 0
                rebuilt = True
            else:
                definitions = contract.normalize_definitions(list(request.definitions))
                total_before, rebuilt = await self._prepare_table(
                    dataset,
                    mode,
                    names,
                    primary_key,
                    lake_pk,
                    definitions,
                    previous,
                    previous_row_count=baseline.row_count,
                )
            changes = _Changes()
            version = None
            changeset = None
            checked = _checked_rows(prepared.incoming, name, primary_key, mode)
            for old_rows, staged in _aligned_batches(previous, checked):
                if primary_key and mode != "overwrite" and total_before:
                    old_rows = await lake.rows_by_keys(
                        self.db, dataset.id, dataset.lake_columns, primary_key, staged
                    )
                delta = await self._apply(
                    dataset, mode, staged, old_rows, primary_key, lake_pk, request, rebuilt
                )
                if not delta:
                    continue
                if changeset is None:
                    version, changeset = await self._start_version(dataset, columns)
                await self._record_changes(changeset.id, changes, delta)

        if version is None or changeset is None:
            if (
                request.skip_empty
                and request.cursor_since
                and gate.watermark == request.cursor_since
                and mode != "overwrite"
            ):
                return self._skipped(pipeline, dataset, "no_changes", row_count, total_before)
            version, changeset = await self._start_version(dataset, columns)
        total_after = total_before + changes.counts["added"] - changes.counts["deleted"]
        rows_out = (
            row_count
            if mode == "overwrite"
            else changes.counts["added"] + changes.counts["updated"]
        )
        version.rowcount = total_after
        version.checksum = changeset.checksum = changes.digest.hexdigest()
        changeset.added_count = changes.counts["added"]
        changeset.updated_count = changes.counts["updated"]
        changeset.deleted_count = changes.counts["deleted"]
        dataset.columns = [dict(item) for item in columns]
        dataset.primary_key = ",".join(primary_key)
        dataset.write_mode = mode
        quality = 0.4 + 0.6 * gate.filled / (gate.total_cells or 1) if row_count else 0.0
        dataset.quality_score = Decimal(str(round(quality * 100, 1)))
        dataset.output_key = dataset.output_key or OUTPUT_KEY
        dataset.latest_version_id = version.id
        await self.db.flush()
        impact = changes.impact(primary_key, total_before, total_after)
        output: dict[str, Any] = {
            "source_dataset_id": None,
            "source_file": pipeline.name,
            "route": "A",
            "table_name": None,
            "curated_dataset_id": str(dataset.id),
            "curated_dataset_name": dataset.name,
            "dataset_version_id": str(version.id),
            "version_no": version.version_no,
            "rows_in": row_count,
            "rows_out": rows_out,
            "lake_rows": total_after,
            "output_columns": _columns_of(gate.rows) or names,
            "output_sample": gate.sample,
            "lake_impact": impact,
            "merge": {
                "mode": mode,
                "rows_before": total_before,
                "rows_new": rows_out,
                "rows_after": total_after,
            },
            "primary_key": ",".join(primary_key) or None,
            "pk_source": gate.pk_source or None,
            "schema_drift": drift,
            "gate_warnings": warnings or None,
            "watermark_after": gate.watermark,
            "meta": {},
        }
        return IngestOutcome(
            output=output,
            curated_dataset_id=dataset.id,
            dataset_version_id=version.id,
            rows_out=rows_out,
            lake_rows=total_after,
            watermark=gate.watermark,
            skipped=False,
            warnings=tuple(warnings),
        )

    @staticmethod
    def _schema_drift(
        dataset: DatasetRecord | None,
        request: IngestRequest,
        gate: _Gate,
        warnings: list[str],
    ) -> dict[str, list[str]] | None:
        if dataset is not None and gate.rows:
            drift = _drift(
                [
                    str(item["name"])
                    for item in dataset.columns or []
                    if item["name"] not in MARKERS
                ],
                [name for name in _columns_of(gate.rows) if name not in MARKERS],
            )
            if drift:
                warnings.append(
                    f"列集合相对湖中上一版发生漂移：新增 {drift['added'] or '无'}，缺失 {drift['missing'] or '无'}"
                )
        else:
            drift = None
        engine_drift = (
            _drift(list(request.engine_columns), gate.raw_columns)
            if request.engine_columns and gate.rows
            else None
        )
        if engine_drift:
            warnings.append(
                f"列集合相对引擎审批契约漂移：新增 {engine_drift['added'] or '无'}，"
                f"缺失 {engine_drift['missing'] or '无'}"
            )
            drift = drift or engine_drift

        return drift

    @classmethod
    async def _stage_batches(
        cls,
        request: IngestRequest,
        name: str,
        mode: str,
        gate: _Gate,
        lake_pk: list[str],
        names: list[str],
        incoming: SortedRows,
    ) -> int:
        """先完整读完并校验来源，再改动湖表。只保存首批、当前批和审计样本。"""
        staged = [cls._stage(row, names, gate.primary_key) for row in gate.rows]
        await incoming.extend(staged, gate.primary_key)
        row_count = len(gate.rows)
        if not isinstance(request.rows, AsyncIterator):
            return row_count
        async for batch in request.rows:
            if not batch:
                continue
            current = cls._gate(request, name, mode, lake_pk, batch)
            if current.raw_columns != gate.raw_columns:
                raise dataset_error("validation_failed", "同一次同步的查询输出列发生变化。")
            staged = [cls._stage(row, names, gate.primary_key) for row in current.rows]
            await incoming.extend(staged, gate.primary_key)
            row_count += len(current.rows)
            gate.filled += current.filled
            gate.total_cells += current.total_cells
            gate.watermark = current.watermark
            gate.sample.extend(current.sample[: SAMPLE_ROWS - len(gate.sample)])
        return row_count

    async def _prepare_table(
        self,
        dataset: DatasetRecord,
        mode: str,
        names: list[str],
        primary_key: list[str],
        lake_pk: list[str],
        definitions: list[dict[str, Any]],
        previous: SortedRows,
        *,
        previous_row_count: int | None,
    ) -> tuple[int, bool]:
        """增量沿用已锁定版本的行数。覆盖和无主键去重需要保留旧行来逐一核对。"""
        lake_columns = dict(dataset.lake_columns or {})
        if mode != "overwrite":
            lake_columns = await self._evolve(
                dataset, mode, names, primary_key, lake_columns, definitions
            )
            if primary_key or mode == "append":
                if previous_row_count is not None:
                    return previous_row_count, False
                count = await lake.count_rows(self.db, dataset.id, lake_columns, lake_pk)
                return count, False

        total_before = 0
        batches = lake.stream_batches(self.db, dataset.id, lake_columns, lake_pk)
        async with aclosing(batches):
            async for batch in batches:
                await previous.extend(batch, lake_pk)
                total_before += len(batch)
        if mode != "overwrite":
            return total_before, False
        old_names = [str(item["name"]) for item in dataset.columns or []]
        if names != old_names or primary_key != lake_pk:
            await lake.drop_table(self.db, dataset.id)
            lake_columns = lake.physical_columns(names)
            dataset.lake_columns = lake_columns
            dataset.lake_table = await lake.create_table(
                self.db, dataset.id, lake_columns, primary_key
            )
            return total_before, True
        if not primary_key:
            await lake.clear_rows(self.db, dataset.id, lake_columns, lake_pk)
        return total_before, False

    async def _record_changes(
        self, changeset_id: UUID, changes: _Changes, delta: Sequence[RowChange]
    ) -> None:
        """归并已保证批次有序，批内按既有摘要规则排序后即可逐批写入明细。"""
        details = []
        for change in sorted(delta, key=lambda item: (item.row_pk, item.change_type)):
            changes.include(change)
            detail = {
                "changeset_id": changeset_id,
                "row_pk": change.row_pk,
                "change_type": change.change_type,
                "old_row": change.old_row,
                "new_row": change.new_row,
            }
            details.append(detail)
        await self.repo.add_changeset_rows(details)

    def _skipped(
        self,
        pipeline: PipelineRecord,
        dataset: DatasetRecord | None,
        reason: str,
        rows_in: int = 0,
        lake_rows: int | None = None,
    ) -> IngestOutcome:
        """空输出保护：不出版本、不推进水位；首次运行就为空时不建数据集（参考会留空资产，按缺陷修）。"""
        output: dict[str, Any] = {
            "source_dataset_id": None,
            "source_file": pipeline.name,
            "route": "A",
            "table_name": None,
            "curated_dataset_id": str(dataset.id) if dataset is not None else None,
            "dataset_version_id": None,
            "rows_in": rows_in,
            "rows_out": 0,
            "lake_rows": lake_rows,
            "skipped": reason,
            "meta": {},
        }
        return IngestOutcome(
            output=output,
            curated_dataset_id=dataset.id if dataset is not None else None,
            dataset_version_id=None,
            rows_out=0,
            lake_rows=lake_rows,
            watermark=None,
            skipped=True,
        )

    @staticmethod
    def _columns(
        baseline: IngestBaseline,
        definitions: Sequence[Mapping[str, Any]],
        gate: _Gate,
        mode: str,
        request: IngestRequest,
    ) -> list[dict[str, Any]]:
        """列定义：有契约按契约；没有契约时全量覆盖取本次输出列，增量在原有列后追加新列。"""
        keys = set(gate.primary_key)
        if definitions:
            columns = [
                {
                    "name": item["field_key"],
                    "display_name": item["field_name"],
                    "type": item["field_type"],
                    "nullable": bool(item["nullable"]) and item["field_key"] not in keys,
                    "is_primary_key": item["field_key"] in keys,
                }
                for item in definitions
            ]
        else:
            existing = [dict(item) for item in baseline.columns]
            output = [name for name in _columns_of(gate.rows) if name not in MARKERS]
            if mode == "overwrite" and output:
                base: list[dict[str, Any]] = []
                names = output
            else:
                base = (
                    existing
                    if mode != "overwrite"
                    else [item for item in existing if item.get("name") not in MARKERS]
                )
                names = [name for name in output if name not in {item["name"] for item in base}]
            columns = base + [
                {
                    "name": name,
                    "display_name": name,
                    "type": infer_type(to_text(row.get(name)) for row in gate.rows[:2000]),
                    "nullable": any(to_text(row.get(name)) is None for row in gate.rows),
                    "is_primary_key": name in keys,
                }
                for name in names
            ]
            for item in columns:
                item["is_primary_key"] = item["name"] in keys
                if item["is_primary_key"]:
                    item["nullable"] = False
        if columns and baseline.dataset_id is not None and mode != "overwrite":
            # 增量入库保留湖表已有、本次没输出的列（如软删除标记），缺失值写空。
            present = {item["name"] for item in columns}
            columns += [dict(item) for item in baseline.columns if item.get("name") not in present]
        if columns and mode == "upsert" and request.soft_delete_column.strip():
            columns += [
                {
                    "name": marker,
                    "display_name": marker,
                    "type": "string",
                    "nullable": True,
                    "is_primary_key": False,
                }
                for marker in MARKERS
                if marker not in {item["name"] for item in columns}
            ]
        return columns

    async def _create(
        self,
        pipeline: PipelineRecord,
        request: IngestRequest,
        name: str,
        columns: list[dict[str, Any]],
        primary_key: list[str],
        mode: str,
    ) -> DatasetRecord:
        record = DatasetRecord(
            workspace_id=pipeline.workspace_id,
            name=name,
            kind="curated",
            source="pipeline",
            primary_key=",".join(primary_key),
            columns=columns,
            write_mode=mode,
            producer_pipeline_id=pipeline.id,
            output_key=OUTPUT_KEY,
            created_by_user_id=request.actor_user_id,
        )
        await self.repo.add(record)
        lake_columns = lake.physical_columns([str(item["name"]) for item in columns])
        record.lake_columns = lake_columns
        record.lake_table = await lake.create_table(self.db, record.id, lake_columns, primary_key)
        return record

    async def _evolve(
        self,
        dataset: DatasetRecord,
        mode: str,
        names: list[str],
        primary_key: list[str],
        lake_columns: dict[str, str],
        definitions: Sequence[Mapping[str, Any]],
    ) -> dict[str, str]:
        """增量入湖：主键必须与湖内一致；有契约时不许出现契约外列，没有契约时补新列。"""
        lake_pk = parse_primary_key(dataset.primary_key)
        if lake_pk != primary_key:
            raise dataset_error(
                "validation_failed",
                f"数据集「{dataset.name}」湖中存量数据的物理主键（{','.join(lake_pk) or '无'}）"
                f"与契约主键 {primary_key} 不一致，无法安全执行合并（{mode}）。"
                "请先用 overwrite 方式重建该资产，让全量数据经过主键校验后再切回增量模式。",
            )
        new = [name for name in names if name not in lake_columns]
        business = [name for name in new if name not in MARKERS]
        if definitions and business:
            raise dataset_error(
                "validation_failed",
                f"数据集「{dataset.name}」存在已发布字段契约，来数出现契约外列 {business[:20]}。"
                "已发布契约不允许额外列静默入湖，请重新试跑并发布流水线契约。",
            )
        if new:
            added = lake.next_physical(lake_columns, new)
            await lake.add_columns(self.db, dataset.id, list(added.values()))
            lake_columns = {**lake_columns, **added}
            dataset.lake_columns = lake_columns
        return lake_columns

    @staticmethod
    def _stage(row: Mapping[str, Any], names: Sequence[str], primary_key: Sequence[str]) -> Row:
        keys = set(primary_key)
        staged: Row = {}
        for name in names:
            value = to_text(row.get(name))
            if value is not None and name in keys:
                value = value.strip() or None
            staged[name] = value
        return staged

    async def _apply(
        self,
        dataset: DatasetRecord,
        mode: str,
        staged: list[Row],
        old_rows: list[Row],
        primary_key: list[str],
        lake_pk: list[str],
        request: IngestRequest,
        rebuilt: bool,
    ) -> list[RowChange]:
        lake_columns = dataset.lake_columns
        if mode == "overwrite":
            changes = diff_rows(old_rows, staged, primary_key, mode, previous_primary_key=lake_pk)
            if rebuilt or not primary_key:
                await lake.insert_rows(self.db, dataset.id, lake_columns, primary_key, staged)
            else:
                # 已按完整结果对齐主键，旧表结构未变时仅更新差异，避免整表重写。
                changed = [item.new_row for item in changes if item.new_row is not None]
                deleted = [
                    item.old_row
                    for item in changes
                    if item.change_type == "deleted" and item.old_row is not None
                ]
                await lake.upsert_rows(self.db, dataset.id, lake_columns, primary_key, changed)
                await lake.delete_rows(self.db, dataset.id, lake_columns, primary_key, deleted)
            return changes

        old_by_pk = {row_pk(row, primary_key): row for row in old_rows}
        if mode in ("append", "append_dedup"):
            additions = []
            for row in staged:
                old = old_by_pk.get(row_pk(row, primary_key))
                if old is None or (not primary_key and mode == "append"):
                    additions.append(row)
                    continue
                at_boundary = (
                    isinstance(request.rows, AsyncIterator)
                    and request.cursor_since is not None
                    and row.get(request.cursor_column) == request.cursor_since
                )
                if old == row and (
                    mode == "append_dedup" or request.recover_legacy_cursor or at_boundary
                ):
                    continue
                raise dataset_error(
                    "validation_failed",
                    f"数据集「{dataset.name}」合并后的全量数据存在主键重复。"
                    "追加不会覆盖已有主键，追加去重仅跳过内容完全相同的行。"
                    "如需更新已有记录，请使用主键更新（upsert）。本次数据不会入湖。",
                )
            await lake.insert_rows(self.db, dataset.id, lake_columns, primary_key, additions)
            return [RowChange(row_pk(row, primary_key), "added", None, row) for row in additions]

        if request.soft_delete_column.strip():
            for row in staged:
                old = old_by_pk.get(row_pk(row, primary_key))
                if (
                    row.get(DELETED_FLAG) == "True"
                    and old is not None
                    and old.get(DELETED_FLAG) == "True"
                    and old.get(DELETED_AT)
                ):
                    row[DELETED_AT] = old[DELETED_AT]
        changes = diff_rows(old_rows, staged, primary_key, mode)
        upserts = [change.new_row for change in changes if change.new_row is not None]
        await lake.upsert_rows(self.db, dataset.id, lake_columns, primary_key, upserts)
        return changes

    async def _start_version(
        self, dataset: DatasetRecord, columns: list[dict[str, Any]]
    ) -> tuple[DatasetVersionRecord, DatasetChangesetRecord]:
        """首次写明细时分配本次唯一版本，行数和校验和在所有批次成功后写回。"""
        version = await self.repo.add(
            DatasetVersionRecord(
                dataset_id=dataset.id,
                version_no=await self.repo.max_version_no(dataset.id) + 1,
                checksum="",
                columns=[dict(item) for item in columns],
                review_status="pending_review",
                processed_at=datetime.now(UTC),
            )
        )
        changeset = await self.repo.add(
            DatasetChangesetRecord(
                dataset_id=dataset.id,
                dataset_version_id=version.id,
                change_type="run",
                checksum="",
            )
        )
        return version, changeset
