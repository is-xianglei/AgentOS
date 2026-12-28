"""本体文件的版本契约、跨工作区数据集绑定及导入前检查。预览和正式导入共用检查。"""

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import TypeAdapter, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from dataset.service import DatasetService
from ontology import snapshot as snap
from ontology.errors import ontology_error
from ontology.exploration.canvas import normalize_canvas
from ontology.gates import DatasetInfo, mapping_dataset_ids, mapping_issues
from ontology.portable_structure import validate_structure
from ontology.schemas import (
    DatasetBinding,
    OntologyExportPackage,
    OntologyImportPreview,
    OntologyStructurePackage,
    PortableSemantic,
)
from ontology.semantic import CANVAS_KINDS, document_stale
from ontology_runtime.schemas import PortableInstances

_DATASET_KEYS = ("curated_dataset_id", "src_dataset_id", "tgt_dataset_id", "edge_dataset_id")
_BINDINGS = TypeAdapter(dict[UUID, UUID])


@dataclass(frozen=True)
class PreparedImport:
    preview: OntologyImportPreview
    package: OntologyExportPackage
    snapshot: dict[str, list[dict[str, Any]]]
    layout: dict[str, Any]
    id_map: dict[str, str]
    dynamic_sentinels: list[dict[str, Any]]


def validation_failed(errors: list[dict[str, Any]]) -> AgentException:
    return ontology_error(
        "ontology_import_validation_failed",
        f"本体导入校验未通过（{len(errors)} 项）",
        {"errors": errors[:100]},
    )


def _validate_json(value: Any) -> None:
    """在写入前拒绝 PostgreSQL JSONB 无法表示的数字和文本。"""
    if isinstance(value, dict):
        for key, child in value.items():
            _validate_json(key)
            _validate_json(child)
    elif isinstance(value, list):
        for child in value:
            _validate_json(child)
    elif isinstance(value, str):
        if "\x00" in value:
            raise validation_failed([{"code": "invalid_text", "message": "文件含有空字符"}])
        if not value.isascii():
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise validation_failed(
                    [{"code": "invalid_text", "message": "文本编码无效"}]
                ) from exc
    elif isinstance(value, float) and not math.isfinite(value):
        raise validation_failed([{"code": "invalid_number", "message": "数字必须为有限值"}])


def parse_package(
    raw: Mapping[str, Any],
) -> tuple[OntologyExportPackage, dict[UUID, UUID]]:
    """只升级 AgentOS 自身的 v1 文件。绑定参数只用于本次请求，不写入导出包。"""
    data = dict(raw)
    version = data.get("format_version")
    if type(version) is not int or version not in (1, 2):
        raise validation_failed(
            [{"code": "version_invalid", "path": "format_version", "message": "仅支持版本 1 或 2"}]
        )
    if data.get("format") != "ontology-structure":
        raise validation_failed([{"code": "format_invalid", "message": "请选择 AgentOS 本体文件"}])
    _validate_json(data)
    try:
        bindings = _BINDINGS.validate_python(data.pop("dataset_bindings", {}))
        if version == 1:
            legacy = OntologyStructurePackage.model_validate(data)
            package = OntologyExportPackage(
                exported_at=legacy.exported_at,
                ontology=legacy.ontology,
                structure=legacy.structure,
                canvas_layout=legacy.canvas_layout,
                semantic=None,
                datasets=[],
                dynamic_sentinels=[],
                instances=None,
            )
        else:
            package = OntologyExportPackage.model_validate(data)
    except ValidationError as exc:
        errors = []
        for issue in exc.errors(include_input=False, include_context=False, include_url=False):
            path = ".".join(str(key) for key in issue["loc"])
            message = "字段值或类型不合法"
            if issue["type"] == "extra_forbidden":
                message = "文件包含不支持的字段"
            elif issue["type"] == "missing":
                message = "缺少必填字段"
            errors.append({"code": issue["type"], "path": path, "message": f"{path} {message}"})
        raise validation_failed(errors) from exc
    expected = set(snap.COLLECTIONS[:4] if version == 1 else snap.COLLECTIONS)
    unexpected = expected.symmetric_difference(package.structure)
    if unexpected:
        keys = "、".join(sorted(unexpected))
        raise validation_failed(
            [{"code": "collections_invalid", "message": f"结构集合缺失或不受支持：{keys}"}]
        )
    if not package.structure["object_types"] and (version == 1 or any(package.structure.values())):
        raise validation_failed(
            [{"code": "object_type_required", "message": "导入的本体至少需要一个对象类型"}]
        )
    if package.dynamic_sentinels and package.instances is None:
        raise validation_failed(
            [{"code": "release_required", "message": "动态哨兵必须来自当前发布的完整文件"}]
        )
    return package, bindings


def export_semantic(
    semantic: Mapping[str, Any] | None, snapshot_hash: str
) -> PortableSemantic | None:
    if not semantic:
        return None
    stale = document_stale(semantic, snapshot_hash)
    return PortableSemantic(
        document_title=semantic.get("document_title") or "",
        document_md=semantic.get("document_md") or "",
        canvas=semantic.get("canvas"),
        semantic_revision=semantic.get("semantic_revision") or 0,
        stale_structure_hash=semantic.get("structure_hash") if stale else None,
        updated_at=semantic.get("updated_at"),
    )


def clear_source_references(snapshot: Mapping[str, Any]) -> None:
    """原会话、探索文档与数据集版本属于来源工作区，仅保留可移植的业务和映射引用。"""
    for _, item in snap.iter_elements(snapshot):
        source = item.get("source")
        if isinstance(source, dict):
            source.pop("session_id", None)
            source.pop("document_id", None)
        for prop in item.get("properties") or []:
            if not isinstance(prop, dict) or not isinstance(prop.get("data_binding"), dict):
                continue
            binding = prop["data_binding"]
            keys = ("mapping_id", "link_mapping_id", "source_column")
            portable = {key: binding[key] for key in keys if key in binding}
            if portable:
                prop["data_binding"] = portable
            else:
                prop.pop("data_binding")


def restore_semantic(
    semantic: PortableSemantic | None, snapshot_hash: str
) -> dict[str, Any] | None:
    """画布使用独立的数字 ID。结构重发 ID 后，保持原文档的同步或过期状态。"""
    if semantic is None:
        return None
    canvas = semantic.canvas
    return {
        "document_title": semantic.document_title,
        "document_md": semantic.document_md,
        "document_fingerprint": snap.sha256_text(semantic.document_md),
        "canvas": canvas,
        "canvas_fingerprint": snap.sha256_text(snap.canonical_json(canvas or {})),
        "semantic_revision": semantic.semantic_revision,
        "source_session_id": None,
        "structure_hash": semantic.stale_structure_hash or snapshot_hash,
        "updated_at": semantic.updated_at,
    }


def _validate_canvas(canvas: dict[str, Any]) -> None:
    # 先拒绝会被宽松归一化为空数组的错误值。保留原始业务画布，无需重排其内部 ID。
    valid = type(canvas.get("revision", 0)) is int
    for kind in CANVAS_KINDS:
        items = canvas.get(kind, [])
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            valid = False
    if not valid:
        raise validation_failed([{"code": "canvas_invalid", "message": "业务画布格式不正确"}])
    try:
        normalize_canvas(canvas)
    except AgentException as exc:
        raise validation_failed([{"code": "canvas_invalid", "message": str(exc.message)}]) from exc


def _link_column_issues(
    snapshot: Mapping[str, Any], datasets: Mapping[UUID, DatasetInfo]
) -> list[dict[str, Any]]:
    """边表的两个键来自同表，两表关联时分别查对应端，关系属性可来自任一端。"""
    errors = []
    for mapping in snapshot["link_mappings"]:
        columns: set[str] = set()
        missing: set[str] = set()
        for side in ("src", "tgt"):
            raw_id = mapping.get("edge_dataset_id") or mapping.get(f"{side}_dataset_id")
            dataset_id = snap.parse_snapshot_uuid(raw_id)
            if dataset_id is None or dataset_id not in datasets:
                continue
            dataset = datasets[dataset_id]
            columns.update(dataset.columns)
            key = str(mapping.get(f"{side}_key") or "")
            if key not in dataset.columns:
                missing.add(key or f"{side}_key")
        for field, column in (mapping.get("field_mapping") or {}).items():
            if not snap.is_hidden_mapping_key(field) and column not in columns:
                missing.add(str(column))
        if missing:
            name = mapping.get("relation_type") or mapping["id"]
            errors.append(
                {
                    "code": "link_mapping_column_invalid",
                    "message": f"关系映射「{name}」缺少列：{'、'.join(sorted(missing))}",
                }
            )
    return errors


async def _bind_datasets(
    db: AsyncSession,
    workspace_id: UUID,
    package: OntologyExportPackage,
    bindings: dict[UUID, UUID],
    snapshot: dict[str, list[dict[str, Any]]],
    errors: list[dict[str, Any]],
    *,
    for_import: bool,
) -> list[DatasetBinding]:
    from ontology.trial import dataset_infos

    ids = mapping_dataset_ids(snapshot)
    names = {item.id: item.name for item in package.datasets}
    if set(names) != ids or len(names) != len(package.datasets) or bindings.keys() - ids:
        raise validation_failed(
            [{"code": "dataset_list_invalid", "message": "数据集清单或重绑参数与映射引用不一致"}]
        )
    targets = {source: bindings.get(source, source) for source in sorted(ids)}
    infos = await dataset_infos(
        DatasetService(db), workspace_id, sorted(set(targets.values())), for_share=for_import
    )
    result = []
    for source, target in targets.items():
        dataset = infos.get(target)
        name = names[source] or str(source)
        result.append(DatasetBinding(id=source, name=name, target_id=target if dataset else None))
        if dataset is None:
            errors.append(
                {
                    "code": "mapping_dataset_missing",
                    "message": f"请为「{name}」选择当前工作区的数据集",
                }
            )
        elif dataset.kind == "curated" and not dataset.has_approved_version:
            errors.append(
                {
                    "code": "dataset_review_pending",
                    "message": f"成品数据集「{dataset.name}」还没有审核通过的版本",
                }
            )
    if errors:
        return result
    for mapping in (*snapshot["mappings"], *snapshot["link_mappings"]):
        for key in _DATASET_KEYS:
            if mapping.get(key):
                mapping[key] = str(targets[UUID(mapping[key])])
    # 纯定义或手工维护的对象可以没有映射。已经提供的映射必须可用。
    for issue in mapping_issues(snapshot, infos):
        if issue["code"] != "object_type_mapping_required":
            errors.append(issue)
    errors.extend(_link_column_issues(snapshot, infos))
    return result


async def prepare_import(
    db: AsyncSession,
    workspace_id: UUID,
    raw: Mapping[str, Any],
    *,
    for_import: bool,
) -> PreparedImport:
    from ontology_runtime.service import OntologyRuntimeService

    package, bindings = parse_package(raw)
    if package.semantic and package.semantic.canvas is not None:
        _validate_canvas(package.semantic.canvas)
    combined = {**snap.empty_snapshot(), **package.structure}
    static_count = len(combined["sentinels"])
    combined["sentinels"] = [*combined["sentinels"], *package.dynamic_sentinels]
    errors = validate_structure(combined)
    if errors:
        raise validation_failed(errors)
    instances = package.instances or PortableInstances(objects=[], links=[])
    OntologyRuntimeService(db).validate_instances(combined, instances)
    snapshot, layout, id_map = snap.regenerate_ids(combined, package.canvas_layout)
    clear_source_references(snapshot)
    dynamic = snapshot["sentinels"][static_count:]
    snapshot["sentinels"] = snapshot["sentinels"][:static_count]
    datasets = await _bind_datasets(
        db, workspace_id, package, bindings, snapshot, errors, for_import=for_import
    )
    remapped_keys = {}
    for item in datasets:
        if item.target_id is not None:
            id_map[str(item.id)] = str(item.target_id)
            remapped_keys[f"dataset:{item.id}"] = f"dataset:{item.target_id}"
    layout = {remapped_keys.get(key, key): point for key, point in layout.items()}
    counts = snap.snapshot_stats(snapshot)
    counts.update(
        action_rules=sum(len(action.get("rules", [])) for action in snapshot["actions"]),
        canvas_layout=len(layout),
        semantic=int(package.semantic is not None),
        document=int(bool(package.semantic and package.semantic.document_md)),
        objects=len(instances.objects),
        links=len(instances.links),
        dynamic_sentinels=len(dynamic),
    )
    warnings = []
    if raw.get("format_version") == 1:
        warnings.append("旧版文件只包含四类结构定义和画布布局。")
    elif package.instances is None:
        warnings.append("此版本未携带正式实例和动态哨兵。")
    if static_count or dynamic:
        warnings.append("导入后哨兵默认停用，需确认后再启用。")
    if datasets:
        warnings.append("保留映射定义，数据集本身不会复制。导入时不会自动灌入数据。")
    if len(layout) != len(package.canvas_layout or {}):
        warnings.append("已忽略无效或重复的画布坐标。")
    if package.semantic and package.semantic.stale_structure_hash:
        warnings.append("源业务文档已过期，导入后仍需同步。")
    preview = OntologyImportPreview(
        name=package.ontology.name.strip(),
        domain=package.ontology.domain.strip(),
        counts=counts,
        datasets=datasets,
        errors=errors,
        warnings=warnings,
    )
    return PreparedImport(preview, package, snapshot, layout, id_map, dynamic)
