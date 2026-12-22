"""成品数据集质量报告的抽样指标。"""

import json
from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID

from dataset.schemas import DatasetQualityColumn, DatasetQualityReport

QUALITY_SAMPLE_LIMIT = 200
_TYPE_SAMPLE_LIMIT = 50
_EXAMPLE_LIMIT = 3


def _infer_type(values: Sequence[str]) -> str:
    if not values:
        return "null"
    types: set[str] = set()
    for value in values[:_TYPE_SAMPLE_LIMIT]:
        text = value.strip()
        try:
            int(text)
        except ValueError:
            pass
        else:
            types.add("integer")
            continue
        try:
            float(text)
        except ValueError:
            types.add("boolean" if text.lower() in {"true", "false"} else "string")
        else:
            types.add("float")
    if len(types) == 1:
        return next(iter(types))
    return "float" if types <= {"integer", "float"} else "mixed"


def build_quality_report(
    dataset_id: UUID,
    rows: Sequence[Mapping[str, Any]],
    *,
    total_rows: int,
    sample_size: int,
    primary_key: Sequence[str],
    version_no: int,
    review_status: str,
) -> DatasetQualityReport:
    """以非空率、整行重复和类型一致性衡量样本，沿用参考实现的评分权重。"""
    row_count = len(rows)
    column_names = list(rows[0]) if rows else []
    column_count = len(column_names)
    issues: list[str] = [] if rows else ["数据集为空"]
    columns: list[DatasetQualityColumn] = []
    null_count = 0
    mixed_count = 0
    for name in column_names:
        present: list[str] = []
        for row in rows:
            value = row.get(name)
            if value is not None:
                text = str(value)
                if text.strip():
                    present.append(text)
        missing = row_count - len(present)
        null_count += missing
        null_pct = missing / row_count * 100
        inferred_type = _infer_type(present)
        if inferred_type == "mixed":
            mixed_count += 1
        if null_pct > 50:
            issues.append(f"列「{name}」空值率过高（{null_pct:.1f}%）")
        columns.append(
            DatasetQualityColumn(
                name=name,
                null_pct=round(null_pct, 2),
                distinct_count=len(set(present)),
                inferred_type=inferred_type,
                sample_values=present[:_EXAMPLE_LIMIT],
            )
        )

    full_rows = {
        json.dumps(dict(row), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        for row in rows
    }
    duplicate_count = row_count - len(full_rows)
    if duplicate_count:
        issues.append(f"发现 {duplicate_count} 行重复数据")

    cell_count = row_count * column_count
    completeness = 1 - null_count / cell_count if cell_count else 1.0
    uniqueness = 1 - duplicate_count / row_count if row_count else 1.0
    validity = 1 - mixed_count / column_count if column_count else 1.0
    overall = completeness * 0.4 + uniqueness * 0.4 + validity * 0.2
    return DatasetQualityReport(
        dataset_id=dataset_id,
        version_no=version_no,
        review_status=review_status,
        row_count=row_count,
        column_count=column_count,
        completeness_score=round(completeness, 3),
        uniqueness_score=round(uniqueness, 3),
        validity_score=round(validity, 3),
        overall_score=round(overall, 3),
        duplicate_count=duplicate_count,
        issues=issues,
        columns=columns,
        sampled=total_rows > row_count,
        sample_size=sample_size,
        sampled_rows=row_count,
        total_rows=total_rows,
        sampling_method="first_rows_by_primary_key" if primary_key else "first_rows_by_all_columns",
    )
