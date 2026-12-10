"""版本快照的纯逻辑：规范化、哈希、计数、校验、时间戳刷新、导入时重发 ID、确定性键。

快照存七类元素（D1），字段一律 snake_case（D11）。本模块不碰数据库，数据层与动作层都可以用。
"""

import copy
import hashlib
import json
import re
import uuid
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

COLLECTIONS: tuple[str, ...] = (
    "object_types",
    "link_types",
    "actions",
    "functions",
    "sentinels",
    "mappings",
    "link_mappings",
)
# 哈希与影响分析忽略的展示字段（D3）。
VOLATILE_KEYS = frozenset({"created_at", "updated_at", "position_x", "position_y"})
# 读工作区时由运行态回填、不存进快照的映射键（docs/ontology-design.html「field_mapping 保留键」）。
# 对象映射回填 __applied_dataset_version_id__；关系映射按数据集角色回填边、源、目标三个键（同参考项目）。
APPLIED_LINK_VERSION_KEYS = {
    "edge": "__applied_edge_version_id__",
    "source": "__applied_source_version_id__",
    "target": "__applied_target_version_id__",
}
APPLIED_MAPPING_KEYS = (
    "__applied_dataset_version_id__",
    *APPLIED_LINK_VERSION_KEYS.values(),
    "__last_apply_error__",
)
# 读工作区时叠加在对象映射上的解析结果（同参考 list_mappings），保存时剥掉。
MAPPING_OVERLAY_KEYS = frozenset({"binding_mode", "resolved_object_type"})
# 哨兵读出时叠加的运行字段，保存时剥掉：定义只看快照，运行态看运行开关表（D4）。
SENTINEL_OVERLAY_KEYS = frozenset(
    {"ontology_id", "release_id", "enable_generation", "origin", "last_scanned_at", "status"}
)
PROPERTY_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_MAX_ELEMENTS = 2000


def empty_snapshot() -> dict[str, list[dict[str, Any]]]:
    return {name: [] for name in COLLECTIONS}


def normalize_snapshot(raw: Mapping[str, Any] | None) -> dict[str, list[dict[str, Any]]]:
    """补齐七个集合，元素深拷贝；哨兵剥掉运行字段，映射剥掉解析结果和运行态回填的键。"""
    snapshot = empty_snapshot()
    for name in COLLECTIONS:
        items = (raw or {}).get(name) or []
        snapshot[name] = [copy.deepcopy(dict(item)) for item in items if isinstance(item, Mapping)]
    for sentinel in snapshot["sentinels"]:
        for key in SENTINEL_OVERLAY_KEYS:
            sentinel.pop(key, None)
    for mapping in snapshot["mappings"]:
        for key in MAPPING_OVERLAY_KEYS:
            mapping.pop(key, None)
    for mapping in (*snapshot["mappings"], *snapshot["link_mappings"]):
        field_mapping = mapping.get("field_mapping")
        if isinstance(field_mapping, dict):
            for key in APPLIED_MAPPING_KEYS:
                field_mapping.pop(key, None)
    return snapshot


def _strip_volatile(value: Any) -> Any:
    if isinstance(value, dict):
        stripped: dict[str, Any] = {}
        for key, item in value.items():
            if key in VOLATILE_KEYS:
                continue
            if key == "field_mapping" and isinstance(item, dict):
                stripped[key] = {
                    name: column
                    for name, column in item.items()
                    if not str(name).startswith("__applied")
                }
                continue
            stripped[key] = _strip_volatile(item)
        return stripped
    if isinstance(value, list):
        return [_strip_volatile(item) for item in value]
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def canonical_snapshot(snapshot: Mapping[str, Any]) -> dict[str, list[Any]]:
    """哈希与 diff 用的规范形：集合按 id 排序，递归去掉展示字段。"""
    normalized = normalize_snapshot(snapshot)
    return {
        name: sorted(
            (_strip_volatile(item) for item in normalized[name]),
            key=lambda item: str(item.get("id", "")),
        )
        for name in COLLECTIONS
    }


def snapshot_hash(snapshot: Mapping[str, Any]) -> str:
    return sha256_text(canonical_json(canonical_snapshot(snapshot)))


def element_fingerprint(element: Mapping[str, Any]) -> str:
    """单个元素去掉展示字段后的指纹，判断「内容是否变了」。"""
    return sha256_text(canonical_json(_strip_volatile(dict(element))))


def snapshot_stats(snapshot: Mapping[str, Any]) -> dict[str, int]:
    normalized = normalize_snapshot(snapshot)
    return {name: len(normalized[name]) for name in COLLECTIONS}


def revision_token(revision: int, digest: str) -> str:
    """接口里的修订令牌 `<revision>:<snapshot_hash>`，保存时原样作为 base_revision 带回。"""
    return f"{revision}:{digest}"


# ------------------------------------------------------------------ 校验


def is_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        uuid.UUID(value)
    except ValueError:
        return False
    return True


def _issue(path: str, message: str) -> dict[str, str]:
    return {"path": path, "message": message}


def _check_unique_ids(
    items: Iterable[Mapping[str, Any]], path: str, *, require_uuid: bool
) -> list[dict[str, str]]:
    errors: list[dict[str, str]] = []
    seen: set[str] = set()
    for index, item in enumerate(items):
        value = item.get("id")
        where = f"{path}[{index}].id"
        if require_uuid and not is_uuid(value):
            errors.append(_issue(where, "元素 ID 必须是 UUID"))
            continue
        if not isinstance(value, str) or not value:
            errors.append(_issue(where, "元素 ID 不能为空"))
            continue
        if value in seen:
            errors.append(_issue(where, f"元素 ID {value} 重复"))
        seen.add(value)
    return errors


def _check_optional_uuid(item: Mapping[str, Any], key: str, path: str) -> list[dict[str, str]]:
    value = item.get(key)
    if value is None or is_uuid(value):
        return []
    return [_issue(f"{path}.{key}", "引用必须是 UUID 或为空")]


def _check_name(item: Mapping[str, Any], path: str) -> list[dict[str, str]]:
    name = item.get("name")
    if not isinstance(name, str) or not name.strip():
        return [_issue(f"{path}.name", "名称不能为空")]
    if len(name) > 128:
        return [_issue(f"{path}.name", "名称不能超过 128 个字符")]
    return []


def _check_properties(properties: Any, path: str) -> list[dict[str, str]]:
    if properties is None:
        return []
    if not isinstance(properties, list):
        return [_issue(path, "属性必须是数组")]
    errors = _check_unique_ids(
        [item for item in properties if isinstance(item, Mapping)], path, require_uuid=False
    )
    names: set[str] = set()
    for index, item in enumerate(properties):
        where = f"{path}[{index}]"
        if not isinstance(item, Mapping):
            errors.append(_issue(where, "属性必须是对象"))
            continue
        name = item.get("name")
        if not isinstance(name, str) or not PROPERTY_NAME_PATTERN.fullmatch(name):
            errors.append(
                _issue(f"{where}.name", "属性名只能包含字母、数字和下划线，且不能以数字开头")
            )
            continue
        if name in names:
            errors.append(_issue(f"{where}.name", f"属性名 {name} 重复"))
        names.add(name)
    return errors


def validate_snapshot(snapshot: Mapping[str, Any]) -> list[dict[str, str]]:
    """结构性校验：元素 ID、名称、属性名、元素间的 UUID 引用格式。引用是否悬空由门禁检查（试跑）负责。"""
    normalized = normalize_snapshot(snapshot)
    errors: list[dict[str, str]] = []
    for name in COLLECTIONS:
        items = normalized[name]
        if len(items) > _MAX_ELEMENTS:
            errors.append(_issue(name, f"元素数量不能超过 {_MAX_ELEMENTS}"))
        errors.extend(_check_unique_ids(items, name, require_uuid=True))
    for index, item in enumerate(normalized["object_types"]):
        path = f"object_types[{index}]"
        errors.extend(_check_name(item, path))
        errors.extend(_check_properties(item.get("properties"), f"{path}.properties"))
    for index, item in enumerate(normalized["link_types"]):
        path = f"link_types[{index}]"
        errors.extend(_check_name(item, path))
        errors.extend(_check_optional_uuid(item, "source_object_type_id", path))
        errors.extend(_check_optional_uuid(item, "target_object_type_id", path))
        errors.extend(_check_properties(item.get("properties"), f"{path}.properties"))
    for index, item in enumerate(normalized["actions"]):
        path = f"actions[{index}]"
        errors.extend(_check_name(item, path))
        errors.extend(_check_optional_uuid(item, "object_type_id", path))
        errors.extend(_check_optional_uuid(item, "validation_function_id", path))
    for index, item in enumerate(normalized["functions"]):
        path = f"functions[{index}]"
        errors.extend(_check_name(item, path))
        errors.extend(_check_optional_uuid(item, "target_object_type_id", path))
        errors.extend(_check_optional_uuid(item, "target_action_id", path))
    for index, item in enumerate(normalized["sentinels"]):
        path = f"sentinels[{index}]"
        errors.extend(_check_name(item, path))
    for index, item in enumerate(normalized["mappings"]):
        path = f"mappings[{index}]"
        errors.extend(_check_optional_uuid(item, "target_object_type_id", path))
        dataset_id = item.get("curated_dataset_id")
        if dataset_id is not None and not isinstance(dataset_id, int):
            errors.append(_issue(f"{path}.curated_dataset_id", "数据集 ID 必须是整数或为空"))
    for index, item in enumerate(normalized["link_mappings"]):
        path = f"link_mappings[{index}]"
        errors.extend(_check_optional_uuid(item, "link_type_id", path))
        for key in ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id"):
            value = item.get(key)
            if value is not None and not isinstance(value, int):
                errors.append(_issue(f"{path}.{key}", "数据集 ID 必须是整数或为空"))
    return errors


# ------------------------------------------------------------------ 时间戳


def refresh_timestamps(
    previous: Mapping[str, Any], candidate: Mapping[str, Any], now_iso: str
) -> dict[str, list[dict[str, Any]]]:
    """只给内容变了的元素刷新 updated_at；新元素补 created_at（D3）。"""
    before = normalize_snapshot(previous)
    after = normalize_snapshot(candidate)
    for name in COLLECTIONS:
        old_by_id = {str(item.get("id")): item for item in before[name]}
        for item in after[name]:
            old = old_by_id.get(str(item.get("id")))
            if old is None:
                item["created_at"] = item.get("created_at") or now_iso
                item["updated_at"] = now_iso
                continue
            item["created_at"] = old.get("created_at") or item.get("created_at") or now_iso
            if element_fingerprint(old) == element_fingerprint(item):
                item["updated_at"] = old.get("updated_at") or item["created_at"]
            else:
                item["updated_at"] = now_iso
    return after


# ------------------------------------------------------------------ 导入：重发元素 ID


def _collect_ids(value: Any, found: set[str]) -> None:
    if isinstance(value, dict):
        element_id = value.get("id")
        if isinstance(element_id, str) and element_id:
            found.add(element_id)
        for item in value.values():
            _collect_ids(item, found)
    elif isinstance(value, list):
        for item in value:
            _collect_ids(item, found)


def _rewrite(value: Any, mapping: Mapping[str, str]) -> Any:
    if isinstance(value, dict):
        return {
            mapping.get(key, key) if isinstance(key, str) else key: _rewrite(item, mapping)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_rewrite(item, mapping) for item in value]
    if isinstance(value, str):
        return mapping.get(value, value)
    return value


def _rewrite_layout_key(key: str, mapping: Mapping[str, str]) -> str:
    return ":".join(mapping.get(part, part) for part in key.split(":"))


def regenerate_ids(
    snapshot: Mapping[str, Any], layout: Mapping[str, Any] | None
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any], dict[str, str]]:
    """导入时所有元素 ID（含属性、参数、规则）重新生成，并改写全部嵌套引用和画布布局的键（D2）。

    元素 ID 在快照里全局唯一，等值替换不会误伤：属性名、列名和表达式文本不会恰好等于某个元素 ID。
    """
    normalized = normalize_snapshot(snapshot)
    found: set[str] = set()
    _collect_ids(normalized, found)
    mapping = {old: str(uuid.uuid4()) for old in sorted(found)}
    rewritten = _rewrite(normalized, mapping)
    new_layout = {
        _rewrite_layout_key(str(key), mapping): value for key, value in (layout or {}).items()
    }
    return rewritten, new_layout, mapping


# ------------------------------------------------------------------ 元素查找


def find_element(
    snapshot: Mapping[str, Any], collection: str, element_id: str
) -> dict[str, Any] | None:
    for item in snapshot.get(collection) or []:
        if str(item.get("id")) == element_id:
            return item
    return None


def iter_elements(snapshot: Mapping[str, Any]) -> Iterator[tuple[str, dict[str, Any]]]:
    for name in COLLECTIONS:
        for item in snapshot.get(name) or []:
            yield name, item


def display_name(element: Mapping[str, Any]) -> str:
    return str(element.get("display_name") or element.get("name") or element.get("id") or "")


def is_hidden_mapping_key(key: str) -> bool:
    return key.startswith("__") and key.endswith("__")


# ------------------------------------------------------------------ 确定性键


def primary_key_identity(values: Mapping[str, Any]) -> str:
    """主键身份：单主键为「列:值」，复合主键为按列名排序的紧凑 JSON。"""
    if len(values) == 1:
        ((column, value),) = values.items()
        return f"{column}:{_scalar_text(value)}"
    ordered = {column: _scalar_text(values[column]) for column in sorted(values)}
    return canonical_json(ordered)


def primary_key_value(values: Mapping[str, Any]) -> str:
    """实例表里的主键原值：单主键是值本身，复合主键为紧凑 JSON。"""
    if len(values) == 1:
        return _scalar_text(next(iter(values.values())))
    return canonical_json({column: _scalar_text(values[column]) for column in sorted(values)})


def _scalar_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, (dict, list)):
        return canonical_json(value)
    return str(value)


def instance_key(ontology_id: int, object_type_id: str, identity: str) -> str:
    digest = sha256_text(f"{ontology_id}|{object_type_id}|{identity}")
    return f"oi_{digest[:24]}"


def link_key(
    ontology_id: int,
    link_type_id: str,
    source_key: str,
    target_key: str,
    edge_identity: str = "",
) -> str:
    digest = sha256_text(f"{ontology_id}|{link_type_id}|{source_key}|{target_key}|{edge_identity}")
    return f"li_{digest[:24]}"


def match_key(binding: Mapping[str, str]) -> str:
    return sha256_text("|".join(f"{alias}={binding[alias]}" for alias in sorted(binding)))
