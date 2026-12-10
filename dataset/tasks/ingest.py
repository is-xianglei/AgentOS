"""数据任务入湖的数据层（docs/data-integration-design.html T4，照参考 lake_gate 与 lake_store）。

一次运行的产物写进该流水线唯一的成品数据集（输出口 default）：闸门校验 → 主键仲裁 → 对齐表结构 →
按入库方式算行差异并落物理表 → 写待审核版本、run 变更集与版本事件。差异在内存里算，单次输出上限由
引擎侧保证（50,000 行）。调用方负责锁住流水线行并在同一事务里写运行记录。
"""

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from dataset import lake
from dataset.models import (
    DatasetChangesetRecord,
    DatasetRecord,
    DatasetVersionEventRecord,
    DatasetVersionRecord,
    PipelineRecord,
)
from dataset.pipeline import contract
from dataset.repository import DatasetRepository
from dataset.rows import (
    Row,
    RowChange,
    changes_checksum,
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
class IngestRequest:
    """一次入湖的输入：任务配置、发布契约与引擎原始输出。"""

    workspace_id: int
    write_mode: str
    skip_empty: bool
    soft_delete_column: str
    cursor_column: str
    definitions: tuple[dict[str, Any], ...]
    engine_columns: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]
    actor_user_id: int | None = None


@dataclass(frozen=True)
class IngestOutcome:
    output: dict[str, Any]
    curated_dataset_id: int | None
    dataset_version_id: int | None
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


def slim_row(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """样本行：去掉 content，长文本截到 200 字符，对象先转 JSON（同参考 _slim_row）。"""
    result: dict[str, Any] = {}
    for key, value in (row or {}).items():
        if key == "content":
            continue
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False, default=str)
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


def _cell(value: Any) -> str | None:
    return to_text(value)


def _impact(
    primary_key: Sequence[str], total_before: int, total_after: int, changes: Sequence[RowChange]
) -> dict[str, Any]:
    by_type: dict[str, list[RowChange]] = {"added": [], "updated": [], "deleted": []}
    for change in sorted(changes, key=lambda item: item.row_pk):
        by_type[change.change_type].append(change)
    added, updated, deleted = (len(by_type[name]) for name in ("added", "updated", "deleted"))
    return {
        "keyed_by": list(primary_key) or None,
        "total_before": total_before,
        "total_after": total_after,
        "added_count": added,
        "updated_count": updated,
        "deleted_count": deleted,
        "unchanged_count": max(0, total_after - added - updated),
        "added_sample": [slim_row(item.new_row) for item in by_type["added"][:IMPACT_SAMPLE]],
        "updated_sample": [
            {"before": slim_row(item.old_row), "after": slim_row(item.new_row)}
            for item in by_type["updated"][:IMPACT_SAMPLE]
        ],
        "deleted_sample": [slim_row(item.old_row) for item in by_type["deleted"][:IMPACT_SAMPLE]],
        "sample_truncated": max(added, updated, deleted) > IMPACT_SAMPLE,
    }


@dataclass
class _Gate:
    rows: list[dict[str, Any]]
    raw_columns: list[str]
    primary_key: list[str]
    pk_source: str
    warnings: list[str]
    quality: float
    watermark: str | None
    sample: list[dict[str, Any]]


class LakeIngest:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)

    # -------------------------------------------------------------- 产物数据集

    async def target(self, pipeline: PipelineRecord) -> tuple[DatasetRecord | None, str]:
        """按 (producer_pipeline_id, default) 定位；首次运行按「{流水线名} curated」取名，重名加摘要。"""
        found = [
            item
            for item in await self.repo.curated_by_producer(pipeline.workspace_id, pipeline.id)
            if item.output_key in (None, OUTPUT_KEY)
        ]
        if len(found) > 1:
            raise dataset_error(
                "conflict",
                f"流水线「{pipeline.name}」产物身份 ({pipeline.id}, {OUTPUT_KEY}) 对应多个资产 "
                f"{sorted(item.id for item in found)}，无法安全决定写入目标。请先保留正确资产并解除其余重复绑定。",
            )
        if found:
            dataset = await self.repo.get(pipeline.workspace_id, found[0].id, for_update=True)
            return dataset, found[0].name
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

    def _gate(
        self,
        request: IngestRequest,
        name: str,
        mode: str,
        lake_pk: Sequence[str],
    ) -> _Gate:
        rows = _normalize_output(name, request.rows)
        raw_columns = _columns_of(rows)
        definitions = list(request.definitions)
        if definitions:
            errors = contract.validate_contract_structure(definitions)
            if errors and rows:
                raise dataset_error(
                    "validation_failed", f"数据集「{name}」的字段契约结构非法：{'；'.join(errors)}"
                )
            try:
                gated = contract.apply_contract(name, definitions, rows)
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
            try:
                contract.check_primary_key(name, primary_key, gated)
            except contract.PipelineContractError as exc:
                raise dataset_error("validation_failed", str(exc)) from exc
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
        quality = round(0.4 + 0.6 * (filled / (total_cells or 1)), 3) if gated else 0.0
        watermark: str | None = None
        cursor = request.cursor_column.strip()
        if cursor:
            for row in gated:
                value = _cell(row.get(cursor))
                if value and (watermark is None or value > watermark):
                    watermark = value
        return _Gate(
            rows=gated,
            raw_columns=raw_columns,
            primary_key=primary_key,
            pk_source=pk_source,
            warnings=warnings,
            quality=quality,
            watermark=watermark,
            sample=[slim_row(row) for row in gated[:SAMPLE_ROWS]],
        )

    # -------------------------------------------------------------- 入湖

    async def ingest(self, pipeline: PipelineRecord, request: IngestRequest) -> IngestOutcome:
        mode = normalize_write_mode(request.write_mode)
        dataset, name = await self.target(pipeline)
        lake_pk = parse_primary_key(dataset.primary_key) if dataset is not None else []
        gate = self._gate(request, name, mode, lake_pk)
        row_count = len(gate.rows)
        if row_count == 0 and request.skip_empty:
            return self._skipped(pipeline, dataset, "empty_output")
        definitions = contract.normalize_definitions(list(request.definitions))
        columns = self._columns(dataset, definitions, gate, mode, request)
        if not columns:
            return self._skipped(pipeline, dataset, "empty_output")
        names = [str(item["name"]) for item in columns]
        primary_key = gate.primary_key
        warnings = list(gate.warnings)
        if dataset is not None and row_count:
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
            if request.engine_columns and row_count
            else None
        )
        if engine_drift:
            warnings.append(
                f"列集合相对引擎审批契约漂移：新增 {engine_drift['added'] or '无'}，"
                f"缺失 {engine_drift['missing'] or '无'}"
            )
            drift = drift or engine_drift

        created = dataset is None
        rebuilt = False
        total_before = 0
        if dataset is None:
            dataset = await self._create(pipeline, request, name, columns, primary_key, mode)
            lake_columns = dict(dataset.lake_columns or {})
        else:
            lake_columns = dict(dataset.lake_columns or {})
            total_before = await lake.count_rows(self.db, dataset.id, lake_columns, lake_pk)
            old_names = [str(item["name"]) for item in dataset.columns or []]
            if mode == "overwrite" and (names != old_names or primary_key != lake_pk):
                await lake.drop_table(self.db, dataset.id)
                lake_columns = lake.physical_columns(names)
                dataset.lake_columns = lake_columns
                dataset.lake_table = await lake.create_table(
                    self.db, dataset.id, lake_columns, primary_key
                )
                rebuilt = True
            elif mode != "overwrite":
                lake_columns = await self._evolve(
                    dataset, mode, names, primary_key, lake_columns, definitions
                )
        staged = [self._stage(row, names, primary_key) for row in gate.rows]
        old_rows = (
            []
            if created or rebuilt
            else await lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
        )
        changes = await self._apply(
            dataset, name, mode, staged, old_rows, primary_key, lake_columns, request
        )
        total_after = await lake.count_rows(self.db, dataset.id, lake_columns, primary_key)
        version = await self._publish(dataset, columns, primary_key, mode, gate, changes, total_after)
        impact = _impact(primary_key, total_before, total_after, changes)
        output = {
            "source_dataset_id": None,
            "source_file": pipeline.name,
            "route": "A",
            "table_name": None,
            "curated_dataset_id": dataset.id,
            "curated_dataset_name": dataset.name,
            "dataset_version_id": version.id,
            "version_no": version.version_no,
            "rows_in": row_count,
            "rows_out": row_count,
            "lake_rows": total_after,
            "output_columns": _columns_of(gate.rows) or names,
            "output_sample": gate.sample,
            "lake_impact": impact,
            "merge": {
                "mode": mode,
                "rows_before": 0 if mode == "overwrite" else total_before,
                "rows_new": row_count,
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
            rows_out=row_count,
            lake_rows=total_after,
            watermark=gate.watermark,
            skipped=False,
            warnings=tuple(warnings),
        )

    def _skipped(
        self, pipeline: PipelineRecord, dataset: DatasetRecord | None, reason: str
    ) -> IngestOutcome:
        """空输出保护：不出版本、不推进水位；首次运行就为空时不建数据集（参考会留空资产，按缺陷修）。"""
        output = {
            "source_dataset_id": None,
            "source_file": pipeline.name,
            "route": "A",
            "table_name": None,
            "curated_dataset_id": dataset.id if dataset is not None else None,
            "dataset_version_id": None,
            "rows_in": 0,
            "rows_out": 0,
            "lake_rows": None,
            "skipped": reason,
            "meta": {},
        }
        return IngestOutcome(
            output=output,
            curated_dataset_id=dataset.id if dataset is not None else None,
            dataset_version_id=None,
            rows_out=0,
            lake_rows=None,
            watermark=None,
            skipped=True,
        )

    def _columns(
        self,
        dataset: DatasetRecord | None,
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
            existing = [
                dict(item) for item in (dataset.columns if dataset is not None else []) or []
            ]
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
                    "type": infer_type(_cell(row.get(name)) for row in gate.rows[:2000]),
                    "nullable": any(_cell(row.get(name)) is None for row in gate.rows),
                    "is_primary_key": name in keys,
                }
                for name in names
            ]
            for item in columns:
                item["is_primary_key"] = item["name"] in keys
                if item["is_primary_key"]:
                    item["nullable"] = False
        if columns and dataset is not None and mode != "overwrite":
            # 增量入库保留湖表已有、本次没输出的列（如软删除标记），缺失值写空。
            present = {item["name"] for item in columns}
            columns += [
                dict(item) for item in dataset.columns or [] if item.get("name") not in present
            ]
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
            value = _cell(row.get(name))
            if value is not None and name in keys:
                value = value.strip() or None
            staged[name] = value
        return staged

    async def _apply(
        self,
        dataset: DatasetRecord,
        name: str,
        mode: str,
        staged: list[Row],
        old_rows: list[Row],
        primary_key: list[str],
        lake_columns: dict[str, str],
        request: IngestRequest,
    ) -> list[RowChange]:
        if not primary_key:
            return await self._apply_keyless(dataset, mode, staged, old_rows, lake_columns)
        old_by_pk = {row_pk(row, primary_key): row for row in old_rows}
        if mode in ("append", "append_dedup"):
            if mode == "append_dedup":
                unique: dict[str, Row] = {}
                for row in staged:
                    unique.setdefault(json.dumps(row, sort_keys=True, ensure_ascii=False), row)
                staged = [
                    row for row in unique.values() if old_by_pk.get(row_pk(row, primary_key)) != row
                ]
            seen: set[str] = set()
            conflicts: list[dict[str, Any]] = []
            for row in staged:
                key = row_pk(row, primary_key)
                if key in seen or key in old_by_pk:
                    conflicts.append({column: row.get(column) for column in primary_key})
                seen.add(key)
            if conflicts:
                raise dataset_error(
                    "validation_failed",
                    f"数据集「{name}」合并后的全量数据存在主键重复（{conflicts[:5]}）。同一主键值代表同一业务对象，"
                    "追加模式不会合并同主键行；当前使用追加模式，有主键的资产应改用 upsert，或确保各批次主键互不重复。"
                    "为保护既有版本，本次数据不会入湖。",
                )
            await lake.insert_rows(self.db, dataset.id, lake_columns, primary_key, staged)
            return [RowChange(row_pk(row, primary_key), "added", None, dict(row)) for row in staged]
        soft = request.soft_delete_column.strip()
        if mode == "upsert" and soft:
            for row in staged:
                old = old_by_pk.get(row_pk(row, primary_key))
                if (
                    row.get(DELETED_FLAG) == "True"
                    and old is not None
                    and old.get(DELETED_FLAG) == "True"
                    and old.get(DELETED_AT)
                ):
                    row[DELETED_AT] = old.get(DELETED_AT)
        changes = diff_rows(old_rows, staged, primary_key, mode)
        if mode == "upsert" and soft:
            touched = {row_pk(row, primary_key) for row in staged}
            now = datetime.now(UTC).isoformat()
            for key, old in old_by_pk.items():
                if key in touched:
                    continue
                marked = old.get(DELETED_FLAG) == "True"
                truthy = soft_deleted(old.get(soft))
                if truthy and not marked:
                    changes.append(
                        RowChange(
                            key,
                            "updated",
                            dict(old),
                            {**old, DELETED_FLAG: "True", DELETED_AT: now},
                        )
                    )
                elif marked and not truthy:
                    changes.append(
                        RowChange(
                            key, "updated", dict(old), {**old, DELETED_FLAG: None, DELETED_AT: None}
                        )
                    )
        upserts = [change.new_row for change in changes if change.new_row is not None]
        deletes = [
            change.old_row
            for change in changes
            if change.change_type == "deleted" and change.old_row
        ]
        await lake.upsert_rows(self.db, dataset.id, lake_columns, primary_key, upserts)
        await lake.delete_rows(self.db, dataset.id, lake_columns, primary_key, deletes)
        return changes

    async def _apply_keyless(
        self,
        dataset: DatasetRecord,
        mode: str,
        staged: list[Row],
        old_rows: list[Row],
        lake_columns: dict[str, str],
    ) -> list[RowChange]:
        """没有主键时行身份是整行内容：全量覆盖按集合差记增删，追加类逐行追加（同参考）。"""
        old_keys = {row_pk(row, ()): row for row in old_rows}
        if mode == "overwrite":
            new_keys = {row_pk(row, ()): row for row in staged}
            changes = [
                RowChange(key, "added", None, dict(row))
                for key, row in new_keys.items()
                if key not in old_keys
            ] + [
                RowChange(key, "deleted", dict(row), None)
                for key, row in old_keys.items()
                if key not in new_keys
            ]
            await lake.clear_rows(self.db, dataset.id, lake_columns, ())
            await lake.insert_rows(self.db, dataset.id, lake_columns, (), staged)
            return changes
        if mode == "append_dedup":
            unique: dict[str, Row] = {}
            for row in staged:
                unique.setdefault(row_pk(row, ()), row)
            staged = [row for key, row in unique.items() if key not in old_keys]
        await lake.insert_rows(self.db, dataset.id, lake_columns, (), staged)
        return [RowChange(row_pk(row, ()), "added", None, dict(row)) for row in staged]

    async def _publish(
        self,
        dataset: DatasetRecord,
        columns: list[dict[str, Any]],
        primary_key: list[str],
        mode: str,
        gate: _Gate,
        changes: list[RowChange],
        total_after: int,
    ) -> DatasetVersionRecord:
        """写待审核版本、run 变更集与 version_published 事件；同一事务内更新数据集声明。"""
        checksum = changes_checksum(changes)
        version = await self.repo.add(
            DatasetVersionRecord(
                dataset_id=dataset.id,
                version_no=await self.repo.max_version_no(dataset.id) + 1,
                rowcount=total_after,
                checksum=checksum,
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
                added_count=sum(1 for item in changes if item.change_type == "added"),
                updated_count=sum(1 for item in changes if item.change_type == "updated"),
                deleted_count=sum(1 for item in changes if item.change_type == "deleted"),
                checksum=checksum,
            )
        )
        await self.repo.add_changeset_rows(
            [
                {
                    "changeset_id": changeset.id,
                    "row_pk": change.row_pk,
                    "change_type": change.change_type,
                    "old_row": change.old_row,
                    "new_row": change.new_row,
                }
                for change in changes
            ]
        )
        dataset.columns = [dict(item) for item in columns]
        dataset.primary_key = ",".join(primary_key)
        dataset.write_mode = mode
        dataset.quality_score = Decimal(str(round(gate.quality * 100, 1)))
        dataset.output_key = dataset.output_key or OUTPUT_KEY
        dataset.latest_version_id = version.id
        await self.repo.add(
            DatasetVersionEventRecord(
                dataset_id=dataset.id,
                dataset_version_id=version.id,
                event_type="version_published",
                status="pending",
            )
        )
        await self.db.flush()
        return version
