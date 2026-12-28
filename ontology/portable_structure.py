"""导入前校验原始定义。导入直接产生发布基线，不能把悬空引用留到下一次试跑。"""

from collections.abc import Mapping
from typing import Any

from ontology import snapshot as snap
from ontology.gates import action_rule_issues, resolve_mapping_target, structure_issues

_TEXT_FIELDS = (
    "name",
    "display_name",
    "type",
    "alias",
    "filter",
    "condition",
    "source_type",
    "value_source",
    "trigger_mode",
    "expression",
    "body",
    "target_property",
)
_LINK_DATASETS = ("src_dataset_id", "tgt_dataset_id", "edge_dataset_id")


def _issue(path: str, message: str, code: str = "structure_invalid") -> dict[str, str]:
    return {"code": code, "path": path, "message": message}


def _shape_issues(node: Mapping[str, Any], path: str, seen: set[str]) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    if "id" in node:
        element_id = node["id"]
        if not isinstance(element_id, str) or not element_id.strip():
            errors.append(_issue(f"{path}.id", "元素 ID 必须为非空字符串"))
        elif element_id in seen:
            errors.append(_issue(f"{path}.id", "元素 ID 在包内重复", "duplicate_id"))
        else:
            seen.add(element_id)
    for key in snap.DEFINITION_ARRAYS:
        items = node.get(key, [])
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            errors.append(_issue(f"{path}.{key}", "必须是对象数组"))
    if any(name in node for name in snap.COLLECTIONS):
        errors.append(_issue(path, "元素内部不能嵌套结构集合"))
    if node.get("data_binding") is not None and not isinstance(node["data_binding"], dict):
        errors.append(_issue(f"{path}.data_binding", "属性数据绑定必须是对象"))
    for key in (*snap.DEFINITION_OBJECTS, "action_parameters", "field_mapping", "headers"):
        if key in node and not isinstance(node[key], dict):
            errors.append(_issue(f"{path}.{key}", "必须是 JSON 对象"))
    for key in _TEXT_FIELDS:
        if node.get(key) is not None and not isinstance(node[key], str):
            errors.append(_issue(f"{path}.{key}", "必须是字符串"))
    if isinstance(node.get("parameters"), list):
        names: set[str] = set()
        for parameter in node["parameters"]:
            if not isinstance(parameter, dict):
                continue
            name = parameter.get("name")
            if not isinstance(name, str) or not name.strip() or name in names:
                errors.append(_issue(f"{path}.parameters", "参数名不能为空或重复"))
            else:
                names.add(name)
    for key in ("enabled", "muted", "on_schedule", "on_change", "required", "requires_approval"):
        if key in node and not isinstance(node[key], bool):
            errors.append(_issue(f"{path}.{key}", "必须是布尔值"))
    if "order" in node and type(node["order"]) is not int:
        errors.append(_issue(f"{path}.order", "执行顺序必须是整数"))
    action_ids = node.get("action_ids", [])
    if not isinstance(action_ids, list) or not all(isinstance(key, str) for key in action_ids):
        errors.append(_issue(f"{path}.action_ids", "动作引用必须是字符串数组"))
    elif len(set(action_ids)) != len(action_ids):
        errors.append(_issue(f"{path}.action_ids", "不能重复绑定同一动作"))
    return errors


def _reference_issues(
    node: Mapping[str, Any], path: str, ids: Mapping[str, set[str]]
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    for field, collection in snap.reference_fields(node):
        target = node[field]
        if target is not None and (not isinstance(target, str) or target not in ids[collection]):
            errors.append(_issue(f"{path}.{field}", "引用的定义不存在", "dangling_reference"))
    binding = node.get("data_binding") or {}
    for field in ("mapping_id", "link_mapping_id"):
        target = binding.get(field)
        if target is None:
            continue
        if not isinstance(target, str) or (
            target not in ids["mappings"] and target not in ids["link_mappings"]
        ):
            errors.append(_issue(f"{path}.data_binding.{field}", "引用的映射不存在"))
    if (
        node.get("type") == "reference"
        and ".properties[" in path
        and not node.get("reference_type")
    ):
        errors.append(_issue(f"{path}.reference_type", "引用属性缺少目标对象"))
    if node.get("source_type") == "function" and not (
        node.get("function_id") or node.get("source_value")
    ):
        errors.append(_issue(f"{path}.function_id", "属性映射缺少取值函数"))
    if node.get("value_source") == "function" and not (
        node.get("function_id") or node.get("value")
    ):
        errors.append(_issue(f"{path}.function_id", "更新属性规则缺少取值函数"))
    return errors


def _action_issues(
    actions: list[dict[str, Any]], objects: Mapping[str, set[str]]
) -> list[dict[str, Any]]:
    # 业务探索生成的行为可能尚未配置执行规则。保留这类定义，实际执行仍由运行态门禁拦截。
    configured = [action for action in actions if action.get("rules")]
    errors = action_rule_issues({"actions": configured})
    for index, action in enumerate(actions):
        for number, rule in enumerate(action.get("rules", [])):
            if not rule.get("enabled", True):
                continue
            path = f"actions[{index}].rules[{number}].config"
            config = rule.get("config", {})
            kind = config.get("type")
            if kind in ("create_link", "delete_link") and not config.get("link_type_id"):
                errors.append(_issue(path, "关系规则缺少关系类型"))
            if (
                kind == "notification"
                and config.get("recipient_source") == "link"
                and not config.get("link_type_id")
            ):
                errors.append(_issue(path, "沿关系发送通知需要指定关系类型"))
            if kind == "function" and not config.get("function_id"):
                errors.append(_issue(path, "调用函数规则缺少函数"))
            url = config.get("url")
            if kind == "webhook" and (not isinstance(url, str) or not url.strip()):
                errors.append(_issue(path, "调用接口规则缺少请求地址"))
            if kind == "update_property":
                attributes = objects.get(str(action.get("object_type_id")), set())
                if str(config.get("target_property")) not in attributes:
                    errors.append(_issue(path, "更新规则的目标属性不存在"))
            if kind == "create_object":
                attributes = objects.get(str(config.get("target_object_type_id")), set())
                for item in config.get("property_mappings", []):
                    if str(item.get("target_property")) not in attributes:
                        errors.append(_issue(path, "创建对象规则的目标属性不存在"))
    return errors


def _sentinel_issues(
    item: Mapping[str, Any],
    path: str,
    objects: Mapping[str, set[str]],
    links: Mapping[str, Mapping[str, Any]],
) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    aliases: dict[str, str] = {}
    for binding in item.get("bindings", []):
        alias = binding.get("alias")
        if not isinstance(alias, str) or not alias.strip() or alias in aliases:
            errors.append(_issue(f"{path}.bindings", "监听对象代号不能为空或重复"))
        else:
            aliases[alias] = str(binding.get("object_type_id"))
    if item.get("primary_alias") and str(item["primary_alias"]) not in aliases:
        errors.append(_issue(f"{path}.primary_alias", "主对象代号不存在"))
    for link in item.get("links", []):
        definition = links.get(str(link.get("link_type_id")))
        if definition is None:
            continue  # 引用缺失由结构门禁报告。
        source = aliases.get(str(link.get("from")))
        target = aliases.get(str(link.get("to")))
        if source != definition.get("source_object_type_id") or target != definition.get(
            "target_object_type_id"
        ):
            errors.append(_issue(f"{path}.links", "监听对象与关系端点不匹配"))
    for row in item.get("condition_rows", []):
        sides = ("left", "right") if row.get("right_kind") == "property" else ("left",)
        for side in sides:
            object_id = aliases.get(str(row.get(f"{side}_alias")), "")
            if str(row.get(f"{side}_prop")) not in objects.get(object_id, set()):
                errors.append(_issue(f"{path}.condition_rows", "监听条件的对象或属性不存在"))
    for key, params in item.get("action_parameters", {}).items():
        if key not in item.get("action_ids", []):
            errors.append(_issue(f"{path}.action_parameters", "参数引用了未绑定的动作"))
        if not isinstance(params, dict):
            errors.append(_issue(f"{path}.action_parameters", "各动作的参数必须是对象"))
    pattern = item.get("pattern", {})
    if item.get("trigger_mode") == "on_pattern" and not pattern.get("stages"):
        errors.append(_issue(f"{path}.pattern", "事件模式缺少阶段"))
    for key in ("aggregate", "absence"):
        if pattern.get(key) is not None and not isinstance(pattern[key], dict):
            errors.append(_issue(f"{path}.pattern.{key}", "必须是 JSON 对象"))
    for stage in pattern.get("stages", []):
        if not stage.get("object_type_id"):
            errors.append(_issue(f"{path}.pattern.stages", "事件阶段缺少对象类型"))
    for node in [pattern, *pattern.get("stages", [])]:
        seconds = node.get("within")
        if seconds is not None and (type(seconds) not in (int, float) or seconds <= 0):
            errors.append(_issue(f"{path}.pattern", "事件窗口必须是正数"))
    return errors


def _mapping_issues(data: Mapping[str, Any], seen: set[str]) -> list[dict[str, Any]]:
    errors: list[dict[str, Any]] = []
    links = {item["id"]: item for item in data["link_types"]}
    by_name = {item["name"]: item for item in data["link_types"]}
    for collection in ("mappings", "link_mappings"):
        for index, item in enumerate(data[collection]):
            path = f"{collection}[{index}]"
            if collection == "mappings":
                target = resolve_mapping_target(item, data["object_types"])
                if not item.get("curated_dataset_id"):
                    errors.append(_issue(path, "对象映射缺少数据集"))
                if any(item.get(key) is not None for key in _LINK_DATASETS):
                    errors.append(_issue(path, "对象映射不能引用关系数据源"))
            else:
                target = links.get(item.get("link_type_id")) or by_name.get(
                    str(item.get("relation_type"))
                )
                if item.get("curated_dataset_id") is not None:
                    errors.append(_issue(path, "关系映射不能引用对象数据源字段"))
                if not item.get("edge_dataset_id") and not (
                    item.get("src_dataset_id") and item.get("tgt_dataset_id")
                ):
                    errors.append(_issue(path, "关系映射需要边数据集或完整的两端数据集"))
                for key in ("src_key", "tgt_key"):
                    if not isinstance(item.get(key), str) or not item[key].strip():
                        errors.append(_issue(f"{path}.{key}", "关系映射缺少关联键列名"))
            if target is None:
                errors.append(_issue(path, "找不到映射的目标类型"))
                continue
            for key in ("curated_dataset_id", *_LINK_DATASETS):
                dataset = snap.parse_snapshot_uuid(item.get(key))
                if dataset is not None and str(dataset) in seen:
                    errors.append(_issue(f"{path}.{key}", "数据集 ID 和本体元素 ID 重复"))
            attributes = {prop["name"] for prop in target.get("properties", [])}
            fields = item.get("field_mapping", {})
            for name, column in fields.items():
                if not snap.is_hidden_mapping_key(name) and name not in attributes:
                    errors.append(_issue(f"{path}.field_mapping.{name}", "映射的属性不存在"))
                if name in ("__auto_apply_on_review__", "__auto_apply_on_version__"):
                    if not isinstance(column, bool):
                        errors.append(_issue(f"{path}.field_mapping.{name}", "开关必须是布尔值"))
                elif not isinstance(column, str) or not column.strip():
                    errors.append(_issue(f"{path}.field_mapping.{name}", "列名必须是非空字符串"))
    return errors


def validate_structure(raw: Mapping[str, Any]) -> list[dict[str, Any]]:
    """先校验原始类型和 ID，再做引用校验，以免快照规范化或重发 ID 掩盖错误。"""
    errors: list[dict[str, Any]] = []
    seen: set[str] = set()
    for name in snap.COLLECTIONS:
        items = raw.get(name, [])
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            errors.append(_issue(name, "必须是对象数组"))
            continue
        for path, node in snap.definition_nodes(items, name):
            errors.extend(_shape_issues(node, path, seen))
    if errors:
        return errors
    errors.extend({"code": "structure_invalid", **issue} for issue in snap.validate_snapshot(raw))
    if errors:
        return errors
    data = snap.normalize_snapshot(raw)
    ids = {name: {item["id"] for item in items} for name, items in data.items()}
    for name, items in data.items():
        for path, node in snap.definition_nodes(items, name):
            errors.extend(_reference_issues(node, path, ids))
    if errors:
        return errors
    errors.extend(structure_issues(data))
    objects = {
        item["id"]: {prop["name"] for prop in item.get("properties", [])}
        for item in data["object_types"]
    }
    errors.extend(_action_issues(data["actions"], objects))
    links = {item["id"]: item for item in data["link_types"]}
    for index, sentinel in enumerate(data["sentinels"]):
        errors.extend(_sentinel_issues(sentinel, f"sentinels[{index}]", objects, links))
    errors.extend(_mapping_issues(data, seen))
    return errors
