"""成品数据集审核的数据层（docs/data-integration-design.html「D2 成品数据集」）。

审核记录就是版本（R1）：review_id 即 dataset_versions.id，pending_review 为待审核，批准、驳回写在版本行上；
审核的版本不再是最新版本即过期。行级修正追加写进 dataset_review_edits，批准时写进物理表与该版本的
变更集（R2），之后所有读取方读到的都是批准后的数据。差异相对上一已批准版本（R3）。
"""

import json
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from dataset import lake
from dataset.contract import TYPE_LABELS, cell_type_ok
from dataset.models import DatasetChangesetRecord, DatasetRecord, DatasetVersionRecord
from dataset.repository import DatasetRepository
from dataset.rows import (
    Row,
    RowChange,
    changes_checksum,
    diff_rows,
    parse_primary_key,
    row_pk,
    to_text,
    version_primary_key,
)
from dataset.rows import checksum as rows_checksum
from dataset.schemas import (
    CuratedDataset,
    CuratedPage,
    CuratedReviewDiff,
    DatasetDeleteResult,
    DiffDelta,
    DiffPage,
    MappingDispatch,
    ReviewDecision,
    ReviewEditItem,
    ReviewEditsResult,
    ReviewInfo,
    ReviewStarted,
)
from dataset.service import DatasetService, dataset_error, utc_now
from dataset.tasks.repository import TaskRepository

SAMPLE_LIMIT = 200
_SLIM_CHARS = 200
_REVIEW_STATUS = {"pending_review": "pending", "approved": "approved", "rejected": "rejected"}
_DECIDED_LABEL = {"approved": "已通过", "rejected": "已拒绝"}

type EditMap = dict[str, dict[str, str | None]]


def _slim(row: Mapping[str, Any] | None) -> dict[str, Any]:
    """差异样本：长文本截到 200 字符（同参考 _slim_row）。"""
    result: dict[str, Any] = {}
    for key, value in (row or {}).items():
        if isinstance(value, str) and len(value) > _SLIM_CHARS:
            value = value[:_SLIM_CHARS] + "…"
        result[key] = value
    return result


def _overlay(row: Row, primary_key: Sequence[str], edits: EditMap) -> Row:
    fields = edits.get(row_pk(row, primary_key)) if edits else None
    return {**row, **fields} if fields else row


def _key_complete(row: Row, primary_key: Sequence[str]) -> bool:
    return bool(primary_key) and all(row.get(name) not in (None, "") for name in primary_key)


class CuratedService:
    def __init__(self, db: AsyncSession):
        self.db = db
        self.repo = DatasetRepository(db)
        self.datasets = DatasetService(db)

    # -------------------------------------------------------------- 查找

    async def require(
        self, workspace_id: UUID, dataset_id: UUID, *, for_update: bool = False
    ) -> DatasetRecord:
        dataset = await self.repo.get(workspace_id, dataset_id, for_update=for_update)
        if dataset is None or dataset.kind != "curated":
            raise dataset_error("dataset_not_found", "成品数据集不存在", {"dataset_id": dataset_id})
        return dataset

    async def items(
        self, workspace_id: UUID, *, pipeline: str = "", status: str = "", task_id: UUID | None = None
    ) -> list[CuratedDataset]:
        """task_id 优先于 pipeline：按任务挂接的流水线筛选，任务不存在时结果为空（同参考）。"""
        items = await self.datasets.curated(workspace_id)
        if task_id is not None:
            task = await TaskRepository(self.db).get(workspace_id, task_id)
            if task is None:
                return []
            target_id = task.pipeline_id
            items = [item for item in items if item.producer_pipeline_id == target_id]
        elif pipeline:
            pipelines = await self.repo.pipelines(workspace_id)
            match = next(
                (
                    item
                    for item in pipelines
                    if str(item.id) == pipeline or item.name == pipeline
                ),
                None,
            )
            if match is None:
                return []
            items = [item for item in items if item.producer_pipeline_id == match.id]
        if status == "pending_review":
            items = [item for item in items if item.status == "pending_review"]
        elif status == "reviewed":
            items = [item for item in items if item.status in {"approved", "rejected"}]
        elif status:
            items = [item for item in items if item.status == status]
        return items

    async def item(self, workspace_id: UUID, dataset_id: UUID) -> CuratedDataset:
        await self.require(workspace_id, dataset_id)
        items = await self.datasets.curated(workspace_id)
        return next(item for item in items if item.id == dataset_id)

    async def _review(
        self, workspace_id: UUID, review_id: UUID, *, for_update: bool
    ) -> tuple[DatasetRecord, DatasetVersionRecord]:
        """加锁顺序：先数据集行，再版本行（同参考）。"""
        version = await self.repo.version_by_id(review_id)
        dataset = (
            await self.repo.get(workspace_id, version.dataset_id, for_update=for_update)
            if version is not None
            else None
        )
        if version is None or dataset is None or dataset.kind != "curated":
            raise dataset_error("review_not_found", "审核记录不存在", {"review_id": review_id})
        if for_update:
            version = await self.repo.version(dataset.id, version.id, for_update=True) or version
        return dataset, version

    @staticmethod
    def _ensure_pending(version: DatasetVersionRecord) -> None:
        if version.review_status != "pending_review":
            raise dataset_error(
                "review_already_decided",
                f"审核已处于 {version.review_status} 状态，不能继续编辑或重复决定。",
            )

    async def _ensure_current(self, dataset: DatasetRecord, version: DatasetVersionRecord) -> None:
        if dataset.latest_version_id == version.id:
            return
        latest = await self.datasets.latest_version(dataset)
        raise dataset_error(
            "review_version_stale",
            "审核发起后数据集已产生新版本，本次审核仅对应旧版本，不能继续保存、批准或拒绝。"
            "请为最新版本重新发起审核。",
            {
                "review_dataset_version_id": version.id,
                "latest_dataset_version_id": latest.id if latest is not None else None,
                "latest_version_no": latest.version_no if latest is not None else None,
            },
        )

    async def _require_manager(self, workspace_id: UUID, user_id: UUID, message: str) -> None:
        if not await self.datasets.is_manager(workspace_id, user_id):
            raise dataset_error("dataset_permission_denied", message)

    # -------------------------------------------------------------- 取行

    def _context(self, dataset: DatasetRecord) -> tuple[dict[str, str], tuple[str, ...]]:
        return dict(dataset.lake_columns or {}), tuple(parse_primary_key(dataset.primary_key))

    async def _rows(
        self,
        dataset: DatasetRecord,
        version: DatasetVersionRecord,
        *,
        offset: int = 0,
        limit: int | None = None,
    ) -> tuple[list[Row], int]:
        """某一版本的行：最新版本直接分页读物理表，历史版本按变更集倒推后切片。"""
        lake_columns, primary_key = self._context(dataset)
        if version.id == dataset.latest_version_id:
            rows = await lake.read_rows(
                self.db, dataset.id, lake_columns, primary_key, offset=offset, limit=limit
            )
            return rows, await lake.count_rows(self.db, dataset.id, lake_columns, primary_key)
        all_rows = await self.datasets._rows_at(dataset, version, lake_columns, primary_key)
        end = offset + limit if limit is not None else None
        return all_rows[offset:end], len(all_rows)

    async def _rows_by_keys(
        self, dataset: DatasetRecord, version: DatasetVersionRecord, keys: Sequence[str]
    ) -> dict[str, Row]:
        lake_columns, primary_key = self._context(dataset)
        wanted = set(keys)
        if version.id == dataset.latest_version_id:
            rows = await lake.rows_by_keys(
                self.db,
                dataset.id,
                lake_columns,
                primary_key,
                [self._decode_key(key, primary_key) for key in wanted],
            )
        else:
            rows = await self.datasets._rows_at(dataset, version, lake_columns, primary_key)
            primary_key = version_primary_key(version.columns, primary_key)
        return {row_pk(row, primary_key): row for row in rows if row_pk(row, primary_key) in wanted}

    @staticmethod
    def _decode_key(key: str, primary_key: Sequence[str]) -> Row:
        if len(primary_key) == 1:
            return {primary_key[0]: key}
        return dict(zip(primary_key, json.loads(key), strict=True))

    async def _edits(self, version_id: UUID) -> EditMap:
        """同一单元格多次保存以最后一条为准。"""
        merged: EditMap = {}
        for record in await self.repo.review_edits(version_id):
            merged.setdefault(record.row_pk, {})[record.field_name] = record.new_value
        return merged

    # -------------------------------------------------------------- 审核

    async def start_review(self, workspace_id: UUID, dataset_id: UUID) -> ReviewStarted:
        dataset = await self.require(workspace_id, dataset_id, for_update=True)
        latest = await self.datasets.latest_version(dataset)
        if latest is None:
            raise dataset_error(
                "dataset_has_no_version", "该成品数据集尚无可审核版本，请先成功执行流水线入湖。"
            )
        if latest.review_status in _DECIDED_LABEL:
            raise dataset_error(
                "review_version_already_decided",
                f"当前数据版本 v{latest.version_no} {_DECIDED_LABEL[latest.review_status]}，"
                "审核决定不可重开；请由流水线产生新版本后再发起审核。",
                {
                    "dataset_version_id": latest.id,
                    "review_id": latest.id,
                    "status": latest.review_status,
                },
            )
        return ReviewStarted(review_id=latest.id, status="pending", dataset_version_id=latest.id)

    async def review_diff(
        self, workspace_id: UUID, dataset_id: UUID, review_id: UUID | None, offset: int, limit: int
    ) -> CuratedReviewDiff:
        dataset = await self.require(workspace_id, dataset_id)
        _, primary_key = self._context(dataset)
        latest = await self.datasets.latest_version(dataset)
        empty = DiffPage(
            version_no=None, total=0, rows=[], offset=offset, limit=limit, has_more=False
        )
        if latest is None:
            return CuratedReviewDiff(
                pk=list(primary_key),
                row_pk_encoding="plain-string" if len(primary_key) == 1 else "json-array",
                current_row_pks=[],
                current=empty,
                previous=empty,
                delta=None,
                review=None,
            )
        target = latest
        if review_id is not None:
            found = await self.repo.version(dataset.id, review_id)
            if found is None:
                raise dataset_error("review_not_found", "该数据集下没有这条审核记录")
            target = found
        primary_key = version_primary_key(target.columns, primary_key)
        edits = {} if target.review_status == "approved" else await self._edits(target.id)
        rows, total = await self._rows(dataset, target, offset=offset, limit=limit)
        rows = [_overlay(row, primary_key, edits) for row in rows]
        previous_version = await self.repo.approved_before(dataset.id, target.version_no)
        previous_rows = (
            (await self._rows(dataset, previous_version))[0]
            if previous_version is not None
            else []
        )
        return CuratedReviewDiff(
            pk=list(primary_key),
            row_pk_encoding="plain-string" if len(primary_key) == 1 else "json-array",
            current_row_pks=[
                row_pk(row, primary_key) if _key_complete(row, primary_key) else None
                for row in rows
            ],
            current=DiffPage(
                version_no=target.version_no,
                dataset_version_id=target.id,
                total=total,
                rows=[dict(row) for row in rows],
                offset=offset,
                limit=limit,
                has_more=offset + limit < total,
            ),
            previous=DiffPage(
                version_no=previous_version.version_no if previous_version is not None else None,
                dataset_version_id=previous_version.id if previous_version is not None else None,
                total=len(previous_rows),
                rows=[dict(row) for row in previous_rows[offset : offset + limit]],
                offset=offset,
                limit=limit,
                has_more=offset + limit < len(previous_rows),
            ),
            delta=await self._delta(dataset, target, previous_version, previous_rows, edits),
            review=ReviewInfo(
                id=target.id,
                dataset_version_id=target.id,
                status=_REVIEW_STATUS.get(target.review_status, target.review_status),
                stale=target.id != latest.id,
                latest_dataset_version_id=latest.id,
                latest_version_no=latest.version_no,
            ),
        )

    async def _delta(
        self,
        dataset: DatasetRecord,
        target: DatasetVersionRecord,
        previous: DatasetVersionRecord | None,
        previous_rows: Sequence[Row],
        edits: EditMap,
    ) -> DiffDelta:
        """上一已批准版本恰好紧邻时直接用本版本变更集；否则在内存里整表比较（R3）。"""
        _, lake_key = self._context(dataset)
        primary_key = version_primary_key(target.columns, lake_key)
        changeset = await self.repo.changeset_for_version(target.id)
        immediate = previous is not None and previous.version_no == target.version_no - 1
        if immediate and changeset is not None and changeset.change_type == "run":
            return await self._delta_from_changeset(dataset, target, changeset, edits, primary_key)
        current_rows = [
            _overlay(row, primary_key, edits)
            for row in (await self._rows(dataset, target))[0]
        ]
        previous_key = version_primary_key(previous.columns, lake_key) if previous else None
        changes = diff_rows(
            previous_rows,
            current_rows,
            primary_key,
            "overwrite",
            previous_primary_key=previous_key,
        )
        by_type: dict[str, list[RowChange]] = {"added": [], "updated": [], "deleted": []}
        for change in sorted(changes, key=lambda item: item.row_pk):
            by_type[change.change_type].append(change)
        added, updated, deleted = (len(by_type[name]) for name in ("added", "updated", "deleted"))
        return DiffDelta(
            keyed_by=list(primary_key) or None,
            total_before=len(previous_rows),
            total_after=len(current_rows),
            added_count=added,
            updated_count=updated,
            deleted_count=deleted,
            unchanged_count=max(0, len(current_rows) - added - updated),
            added_sample=[_slim(item.new_row) for item in by_type["added"][:SAMPLE_LIMIT]],
            updated_sample=[
                {"before": _slim(item.old_row), "after": _slim(item.new_row)}
                for item in by_type["updated"][:SAMPLE_LIMIT]
            ],
            deleted_sample=[_slim(item.old_row) for item in by_type["deleted"][:SAMPLE_LIMIT]],
            sample_truncated=max(added, updated, deleted) > SAMPLE_LIMIT,
        )

    async def _delta_from_changeset(
        self,
        dataset: DatasetRecord,
        target: DatasetVersionRecord,
        changeset: DatasetChangesetRecord,
        edits: EditMap,
        primary_key: Sequence[str],
    ) -> DiffDelta:
        """变更集样本再叠加已保存、未批准的修正：改到已变化的行就替换样本，改到未变化的行记为一条更新。"""
        changeset_id = changeset.id
        samples = {
            name: [
                (record.row_pk, record.old_row, record.new_row)
                for record in await self.repo.changeset_sample(changeset_id, name, SAMPLE_LIMIT)
            ]
            for name in ("added", "updated", "deleted")
        }
        added, updated, deleted = (
            changeset.added_count,
            changeset.updated_count,
            changeset.deleted_count,
        )
        truncated = max(added, updated, deleted) > SAMPLE_LIMIT
        if edits:
            existing = await self.repo.changeset_rows_by_pk(changeset_id, list(edits))
            originals = await self._rows_by_keys(dataset, target, list(edits))
            for key, fields in edits.items():
                original = originals.get(key)
                if original is None:
                    continue
                edited = {**original, **fields}
                record = existing.get(key)
                if record is not None:
                    samples[record.change_type] = [
                        (pk, old, edited if pk == key else new)
                        for pk, old, new in samples[record.change_type]
                    ]
                    continue
                if edited == original:
                    continue
                updated += 1
                if len(samples["updated"]) < SAMPLE_LIMIT:
                    samples["updated"].append((key, original, edited))
                else:
                    truncated = True
            samples["updated"].sort(key=lambda item: item[0])
        total_after = target.rowcount
        return DiffDelta(
            keyed_by=list(primary_key) or None,
            total_before=max(0, total_after - added + deleted),
            total_after=total_after,
            added_count=added,
            updated_count=updated,
            deleted_count=deleted,
            unchanged_count=max(0, total_after - added - updated),
            added_sample=[_slim(new) for _, _, new in samples["added"]],
            updated_sample=[
                {"before": _slim(old), "after": _slim(new)} for _, old, new in samples["updated"]
            ],
            deleted_sample=[_slim(old) for _, old, _ in samples["deleted"]],
            sample_truncated=truncated or updated > SAMPLE_LIMIT,
        )

    def _key_row(self, dataset: DatasetRecord, primary_key: Sequence[str], raw: Any) -> Row:
        """照参考 normalize_row_pk：单主键传值；复合主键传 JSON 数组（字符串或数组）或 {列: 值}。"""

        def missing(name: str) -> Exception:
            return dataset_error(
                "validation_failed",
                f"数据集「{dataset.name}」的审核行缺少主键列「{name}」或值为空，无法应用行级编辑。",
            )

        if len(primary_key) == 1:
            value = raw.get(primary_key[0]) if isinstance(raw, dict) else raw
            if isinstance(value, list):
                value = value[0] if len(value) == 1 else None
            text = "" if value is None else str(value).strip()
            if not text:
                raise missing(primary_key[0])
            return {primary_key[0]: text}
        values: Any = raw
        if isinstance(raw, str):
            try:
                values = json.loads(raw)
            except ValueError as exc:
                raise dataset_error(
                    "invalid_composite_row_pk",
                    f"复合主键 {list(primary_key)} 的 row_pk 必须是 JSON 数组或对象。",
                ) from exc
        if isinstance(values, dict):
            values = [values.get(name) for name in primary_key]
        elif isinstance(values, list):
            if len(values) != len(primary_key):
                raise dataset_error(
                    "invalid_composite_row_pk",
                    f"row_pk 提供了 {len(values)} 个值，但主键需要 {len(primary_key)} 列 "
                    f"{list(primary_key)}。",
                )
        else:
            raise dataset_error("invalid_composite_row_pk", "复合主键 row_pk 格式非法")
        row: Row = {}
        for name, value in zip(primary_key, values, strict=True):
            text = "" if value is None else str(value).strip()
            if not text:
                raise missing(name)
            row[name] = text
        return row

    async def save_edits(
        self, workspace_id: UUID, user_id: UUID, review_id: UUID, items: Sequence[ReviewEditItem]
    ) -> ReviewEditsResult:
        dataset, version = await self._review(workspace_id, review_id, for_update=True)
        self._ensure_pending(version)
        await self._ensure_current(dataset, version)
        lake_columns, primary_key = self._context(dataset)
        if not primary_key:
            raise dataset_error(
                "review_primary_key_required",
                f"数据集「{dataset.name}」未声明主键，无法安全编辑具体行。"
                "请先在流水线数据契约中声明主键并重新入湖。",
            )
        columns = {str(item["name"]): item for item in dataset.columns or []}
        keys: dict[str, Row] = {}
        records: list[dict[str, Any]] = []
        for item in items:
            field = (item.field_name or "").strip()
            if not field:
                raise dataset_error("validation_failed", "field_name 不能为空")
            if field in primary_key:
                raise dataset_error(
                    "primary_key_edit_forbidden",
                    f"列「{field}」属于主键 {list(primary_key)}，审核编辑不能改变行身份。",
                )
            key_row = self._key_row(dataset, primary_key, item.row_pk)
            column = columns.get(field)
            if column is None:
                raise dataset_error(
                    "review_unknown_field",
                    f"字段「{field}」不在审核绑定的数据版本中，不能通过 API 新增任意列。",
                )
            new_value = to_text(item.new_value)
            if column.get("nullable", True) is False and new_value is None:
                raise dataset_error(
                    "review_null_forbidden",
                    f"字段「{field}」的发布契约不允许为空，审核修改不能清空该值。",
                )
            field_type = str(column.get("type") or "string")
            if not cell_type_ok(new_value, field_type):
                raise dataset_error(
                    "review_type_mismatch",
                    f"数据集「{dataset.name}」类型校验未通过：列「{field}」的值「{new_value}」"
                    f"不符合声明类型 {field_type}（{TYPE_LABELS.get(field_type, field_type)}）。"
                    "请修正后再保存",
                )
            key = row_pk(key_row, primary_key)
            keys[key] = key_row
            records.append(
                {
                    "dataset_id": dataset.id,
                    "dataset_version_id": version.id,
                    "row_pk": key,
                    "field_name": field,
                    "old_value": to_text(item.old_value),
                    "new_value": new_value,
                    "edited_by_user_id": user_id,
                }
            )
        found = {
            row_pk(row, primary_key)
            for row in await lake.rows_by_keys(
                self.db, dataset.id, lake_columns, primary_key, list(keys.values())
            )
        }
        missing = [key for key in keys if key not in found]
        if missing:
            raise dataset_error(
                "review_row_not_found",
                f"行主键 {missing[:5]} 不存在于审核绑定的数据版本。请刷新审核页面后重新选择行。",
            )
        await self.repo.add_review_edits(records)
        return ReviewEditsResult(saved=len(records))

    async def _materialize(
        self, dataset: DatasetRecord, version: DatasetVersionRecord, edits: EditMap
    ) -> None:
        """批准时把修正写进物理表与本版本变更集，并重算校验和（R2）。"""
        lake_columns, primary_key = self._context(dataset)
        originals = await self._rows_by_keys(dataset, version, list(edits))
        changed: list[tuple[str, Row, Row]] = []
        for key, fields in edits.items():
            original = originals.get(key)
            if original is None:
                raise dataset_error(
                    "review_row_not_found",
                    f"行主键 {[key]} 不存在于审核绑定的数据版本。请刷新审核页面后重新选择行。",
                )
            edited = {**original, **fields}
            if edited != original:
                changed.append((key, original, edited))
        if not changed:
            return
        await lake.upsert_rows(
            self.db, dataset.id, lake_columns, primary_key, [edited for _, _, edited in changed]
        )
        changeset = await self.repo.changeset_for_version(version.id)
        if changeset is not None and changeset.change_type == "run":
            existing = await self.repo.changeset_rows_by_pk(changeset.id, [key for key, _, _ in changed])
            additions = []
            for key, original, edited in changed:
                record = existing.get(key)
                if record is None:
                    additions.append(
                        {
                            "changeset_id": changeset.id,
                            "row_pk": key,
                            "change_type": "updated",
                            "old_row": original,
                            "new_row": edited,
                        }
                    )
                else:
                    record.new_row = edited
            await self.repo.add_changeset_rows(additions)
            changeset.updated_count += len(additions)
            await self.db.flush()
            changeset.checksum = changes_checksum(
                [
                    RowChange(item.row_pk, item.change_type, item.old_row, item.new_row)
                    for item in await self.repo.changeset_rows(changeset.id)
                ]
            )
        names = list(lake_columns)
        version.checksum = rows_checksum(
            names, await lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
        )

    async def approve(
        self, workspace_id: UUID, user_id: UUID, review_id: UUID, notes: str
    ) -> ReviewDecision:
        await self._require_manager(workspace_id, user_id, "批准成品数据集需要工作区管理员权限")
        dataset, version = await self._review(workspace_id, review_id, for_update=True)
        self._ensure_pending(version)
        await self._ensure_current(dataset, version)
        edits = await self._edits(version.id)
        if edits:
            await self._materialize(dataset, version, edits)
        version.review_status = "approved"
        version.reviewed_by_user_id = user_id
        version.reviewed_at = utc_now()
        version.review_note = notes.strip() or None
        event_id = self.datasets.defer_version_event(dataset.id, version.id, "review_approved")
        await self.db.flush()
        return ReviewDecision(
            review_id=version.id,
            status="approved",
            mapping_dispatch=MappingDispatch(
                status="queued", event_id=event_id, event_status="pending", durable=True
            ),
        )

    async def reject(self, workspace_id: UUID, user_id: UUID, review_id: UUID, notes: str) -> ReviewDecision:
        await self._require_manager(workspace_id, user_id, "驳回成品数据集需要工作区管理员权限")
        dataset, version = await self._review(workspace_id, review_id, for_update=True)
        self._ensure_pending(version)
        await self._ensure_current(dataset, version)
        version.review_status = "rejected"
        version.reviewed_by_user_id = user_id
        version.reviewed_at = utc_now()
        version.review_note = notes.strip() or None
        await self.db.flush()
        return ReviewDecision(review_id=version.id, status="rejected")

    # -------------------------------------------------------------- 导出与删除

    async def export_rows(self, workspace_id: UUID, dataset_id: UUID) -> tuple[str, list[str], list[Row]]:
        """导出要求最新版本已批准（同参考 require_approved_version）。"""
        dataset = await self.require(workspace_id, dataset_id)
        latest = await self.datasets.latest_version(dataset)
        if latest is None:
            raise dataset_error(
                "dataset_version_not_approved", "该成品数据集尚无可用于生产导出的数据版本。"
            )
        if latest.review_status == "rejected":
            raise dataset_error(
                "dataset_version_rejected",
                f"当前数据版本 v{latest.version_no} 已拒绝，仅保留用于审核审计，"
                "不能用于普通生产导出或进入本体。",
                {"dataset_version_id": latest.id, "version_no": latest.version_no},
            )
        if latest.review_status != "approved":
            raise dataset_error(
                "dataset_version_not_approved",
                f"当前数据版本 v{latest.version_no} 尚未通过审核，不能用于普通生产导出或进入本体。",
                {"dataset_version_id": latest.id, "version_no": latest.version_no},
            )
        lake_columns, primary_key = self._context(dataset)
        rows = await lake.read_rows(self.db, dataset.id, lake_columns, primary_key)
        return dataset.name, list(lake_columns), rows

    async def delete(self, workspace_id: UUID, user_id: UUID, dataset_id: UUID) -> DatasetDeleteResult:
        await self._require_manager(workspace_id, user_id, "删除数据集需要管理员权限")
        dataset = await self.require(workspace_id, dataset_id, for_update=True)
        pipelines = [
            {"id": item.id, "name": item.name, "status": item.status, "domain": item.domain}
            for item in await self.repo.pipelines_consuming([dataset.id])
        ]
        mappings = await self.datasets.bindings(workspace_id, dataset.id)
        if pipelines or mappings:
            raise dataset_error(
                "in_use",
                f"该数据集被 {len(pipelines)} 条流水线、{len(mappings)} 个本体映射引用，"
                "请先解除依赖后再删除。",
                {"pipelines": pipelines, "mappings": mappings},
            )
        await self.datasets.purge(dataset)
        await self.db.flush()
        return DatasetDeleteResult(status="deleted", id=dataset.id)


# ====================================================================== 脚本


async def list_curated_page(
    db: AsyncSession,
    workspace_id: UUID,
    pipeline: str,
    status: str,
    page: int,
    page_size: int,
    paginated: bool,
    task_id: UUID | None = None,
) -> CuratedPage | list[CuratedDataset]:
    items = await CuratedService(db).items(
        workspace_id, pipeline=pipeline, status=status, task_id=task_id
    )
    if not paginated:
        return items
    start = (page - 1) * page_size
    return CuratedPage(
        items=items[start : start + page_size], total=len(items), page=page, page_size=page_size
    )


async def read_curated(db: AsyncSession, workspace_id: UUID, dataset_id: UUID) -> CuratedDataset:
    return await CuratedService(db).item(workspace_id, dataset_id)


async def start_review(db: AsyncSession, workspace_id: UUID, dataset_id: UUID) -> ReviewStarted:
    return await CuratedService(db).start_review(workspace_id, dataset_id)


async def read_review_diff(
    db: AsyncSession,
    workspace_id: UUID,
    dataset_id: UUID,
    review_id: UUID | None,
    offset: int,
    limit: int,
) -> CuratedReviewDiff:
    return await CuratedService(db).review_diff(workspace_id, dataset_id, review_id, offset, limit)


async def save_review_edits(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, review_id: UUID, items: list[ReviewEditItem]
) -> ReviewEditsResult:
    return await CuratedService(db).save_edits(workspace_id, user_id, review_id, items)


async def approve_review(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, review_id: UUID, notes: str
) -> ReviewDecision:
    return await CuratedService(db).approve(workspace_id, user_id, review_id, notes)


async def reject_review(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, review_id: UUID, notes: str
) -> ReviewDecision:
    return await CuratedService(db).reject(workspace_id, user_id, review_id, notes)


async def read_curated_export(
    db: AsyncSession, workspace_id: UUID, dataset_id: UUID
) -> tuple[str, list[str], list[Row]]:
    return await CuratedService(db).export_rows(workspace_id, dataset_id)


async def delete_curated(
    db: AsyncSession, workspace_id: UUID, user_id: UUID, dataset_id: UUID
) -> DatasetDeleteResult:
    return await CuratedService(db).delete(workspace_id, user_id, dataset_id)
