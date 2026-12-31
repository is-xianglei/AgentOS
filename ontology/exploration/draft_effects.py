"""把模型提出的业务变更编译为动作引擎配置。所有引用均由当前草稿解析。"""

import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from ontology.exploration.draft_values import check_field_type, draft_constant
from ontology.expression import ExpressionError, compile_draft_expression, validate_draft_expression


class _Plan(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class Assignment(_Plan):
    property: str
    source: Literal["parameter", "property", "constant", "expression", "function"]
    value: str


class UpdateProperty(Assignment):
    type: Literal["update_property"]


class CreateObject(_Plan):
    type: Literal["create_object"]
    object_name: str
    mappings: list[Assignment]


class CreateLink(_Plan):
    type: Literal["create_link"]
    relation: str
    source: Literal["parameter", "constant", "expression", "created_object"]
    value: str


class DeleteLink(_Plan):
    type: Literal["delete_link"]
    relation: str
    condition: str


class Notification(_Plan):
    type: Literal["notification"]
    source: Literal["property", "parameter", "link"]
    recipient: str
    recipient_property: str | None
    message: str


EffectPlan = UpdateProperty | CreateObject | CreateLink | DeleteLink | Notification

# 运行态会遍历实例的所有同类边，生成时要求明确指定另一端的筛选值。
_DELETE_FILTER = re.compile(
    r"target\.\w+\s*===?\s*"
    r"""(?:(?:params|object)\.\w+|'[^']+'|"[^"]+"|-?\d+(?:\.\d+)?|true|false)"""
)
_TEMPLATE_FIELD = re.compile(r"\{\{\s*(\w+)\s*\}\}")
_DIRECT_FIELD = re.compile(r"[\s(]*(params|object)\s*\.\s*(\w+)[\s)]*")


def _check_expression(value: str, fields: dict[str, set[str]], *, condition: bool = False) -> None:
    try:
        validate_draft_expression(value, fields, condition=condition)
    except ExpressionError as exc:
        raise ValueError(f"动作表达式无效，{exc}") from exc


def _notification(
    plan: Notification,
    fields: dict[str, set[str]],
    object_id: str,
    relations: dict[str, dict[str, Any]],
    by_id: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    message = plan.message.strip()
    remainder = _TEMPLATE_FIELD.sub("", message)
    if not message or "{{" in remainder or "}}" in remainder:
        raise ValueError("请填写站内通知正文，占位符仅支持 {{字段名}}")
    names = fields["object"] | fields["params"]
    for name in _TEMPLATE_FIELD.findall(message):
        if name not in names:
            raise ValueError(f"通知正文引用了未知字段「{name}」")
    config: dict[str, Any] = {
        "type": "notification",
        "channel": "internal",
        "recipient_source": plan.source,
        "message_template": message,
    }
    if plan.source == "link":
        link = relations.get(plan.recipient)
        if not link or link["source_object_type_id"] != object_id:
            raise ValueError("通知收件人必须通过当前对象的出向关系查找")
        target = by_id.get(link["target_object_type_id"])
        if not target or not any(
            prop["name"] == plan.recipient_property for prop in target["properties"]
        ):
            raise ValueError("通知收件人的关联属性不存在")
        config["link_type_id"] = link["id"]
        config["recipient_property"] = plan.recipient_property
    else:
        if plan.recipient_property is not None:
            raise ValueError("仅沿关系查找收件人时可指定关联属性")
        alias = "params" if plan.source == "parameter" else "object"
        if plan.recipient not in fields[alias]:
            raise ValueError(f"通知收件人字段「{plan.recipient}」不存在")
        config["recipient"] = plan.recipient
    return config


def compile_effects(
    effects: list[EffectPlan],
    action: dict[str, Any],
    objects: dict[str, dict[str, Any]],
    links: list[dict[str, Any]],
    functions: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """保留声明顺序。任一效果有误时拒绝整个计划，避免只执行部分业务变更。"""
    by_id = {obj["id"]: obj for obj in objects.values()}
    relations = {link["name"]: link for link in links}
    current = by_id.get(action.get("object_type_id"))
    if not current:
        raise ValueError("动作缺少有效的作用对象")
    props = {prop["name"]: prop for prop in current["properties"]}
    params = {param["name"]: param for param in action.get("parameters") or []}
    fields = {"object": set(props), "params": set(params)}

    current_name = next(name for name, obj in objects.items() if obj["id"] == current["id"])
    field_types = {
        "object": {name: prop.get("type", "string") for name, prop in props.items()},
        "params": {name: param.get("type", "string") for name, param in params.items()},
    }

    def assignment_value(item: Assignment, target: dict[str, Any] | None) -> Any:
        if not target or target.get("source") == "computed":
            raise ValueError(f"属性「{item.property}」不存在或为只读的计算属性")
        if item.source == "constant":
            return draft_constant(item.value, target)
        if item.source == "function":
            fn = functions.get(item.value)
            if (
                not fn
                or not fn.get("enabled")
                or fn.get("target_object_type_id") != current["id"]
                or fn.get("function_type") != "object"
                or fn.get("language") != "expression"
                or not fn.get("body")
                or not fn.get("return_type")
            ):
                raise ValueError(f"找不到当前对象可用的计算函数「{item.value}」")
            if not (fn["return_type"] == "number" and target.get("type") == "integer"):
                check_field_type({"type": fn["return_type"]}, target)
            return fn["id"]
        name = item.value
        parameter = item.source == "parameter"
        if item.source == "expression":
            if target.get("type") == "enum" or target.get("allowed_values"):
                raise ValueError(f"枚举属性「{item.property}」请使用范围内的常量或枚举参数")
            try:
                value = compile_draft_expression(
                    item.value, fields,
                    object_names={"object": current_name},
                    field_types=field_types,
                    expected_type=target.get("type"),
                )
            except ExpressionError as exc:
                raise ValueError(f"属性「{item.property}」的动作表达式无效，{exc}") from exc
            # 直接引用仍需按原字段校验，不能通过改写成 (params.days) 跳过必填要求。
            direct = _DIRECT_FIELD.fullmatch(value)
            if direct is None:
                return value
            alias, name = direct.groups()
            parameter = alias == "params"
        source = (params if parameter else props).get(name)
        if source is None:
            raise ValueError(f"属性「{item.property}」来源「{name}」不存在")
        if parameter and target.get("required") and not source.get("required"):
            raise ValueError(f"必填属性「{item.property}」不能直接使用可选参数「{name}」")
        check_field_type(source, target)
        return value if item.source == "expression" else item.value

    configs: list[dict[str, Any]] = []
    created_id = None
    auto_key_types: set[str] = set()
    updated: set[str] = set()
    for effect in effects:
        config: dict[str, Any] = {"type": effect.type}
        if isinstance(effect, UpdateProperty):
            if effect.property == current.get("primary_key") or effect.property in updated:
                raise ValueError(f"属性「{effect.property}」是主键或已在本动作中更新")
            updated.add(effect.property)
            value = assignment_value(effect, props.get(effect.property))
            config.update(target_property=effect.property, value_source=effect.source)
            config["function_id" if effect.source == "function" else "value"] = value
        elif isinstance(effect, CreateObject):
            obj = objects.get(effect.object_name)
            if not obj or not effect.mappings:
                raise ValueError(f"创建对象「{effect.object_name}」缺少目标类型或属性映射")
            created_id = obj["id"]
            targets = {prop["name"]: prop for prop in obj["properties"]}
            primary_name = obj.get("primary_key")
            if not primary_name or primary_name not in targets:
                raise ValueError(f"创建对象「{effect.object_name}」缺少有效主键")
            assigned: set[str] = set()
            mappings = []
            for item in effect.mappings:
                if item.property in assigned:
                    raise ValueError(f"创建对象重复赋值「{item.property}」")
                assigned.add(item.property)
                mapping = {
                    "target_property": item.property,
                    "source_type": "source_property" if item.source == "property" else item.source,
                    "source_value": assignment_value(item, targets.get(item.property)),
                }
                if item.source == "function":
                    mapping["function_id"] = mapping["source_value"]
                mappings.append(mapping)
            for name, prop in targets.items():
                if name == primary_name or prop.get("source") == "computed":
                    continue
                if prop.get("required") and name not in assigned:
                    raise ValueError(f"创建「{effect.object_name}」未提供必填属性「{name}」")
            # 同一次动作执行的自动主键使用同一个日志 ID，同类型的第二次创建会冲突。
            if primary_name not in assigned:
                if created_id in auto_key_types:
                    raise ValueError(f"再次创建「{effect.object_name}」必须指定不同的主键")
                auto_key_types.add(created_id)
            config.update(target_object_type_id=created_id, property_mappings=mappings)
        elif isinstance(effect, Notification):
            config = _notification(effect, fields, current["id"], relations, by_id)
        else:
            relation = relations.get(effect.relation)
            if not relation:
                raise ValueError(f"关系「{effect.relation}」不存在")
            source_id = relation["source_object_type_id"]
            target_id = relation["target_object_type_id"]
            forward = current["id"] == source_id
            other = by_id.get(target_id if forward else source_id)
            if not other or current["id"] not in (source_id, target_id):
                raise ValueError(f"关系「{effect.relation}」的端点与动作不匹配")
            config["link_type_id"] = relation["id"]
            other_props = {prop["name"]: prop for prop in other["properties"]}
            if isinstance(effect, DeleteLink):
                condition = effect.condition.strip()
                if not _DELETE_FILTER.fullmatch(condition):
                    raise ValueError(
                        "解除关系需明确另一端的等值条件，如 target.id == params.old_id"
                    )
                scope = {**fields, "target": set(other_props)}
                _check_expression(condition, scope, condition=True)
                config["condition"] = condition
            elif effect.source == "created_object":
                if created_id != other["id"] or effect.value:
                    raise ValueError("新建关系须引用前一步创建的匹配对象，value 请留空")
                config["target_source"] = "created_object"
            else:
                # 按业务主键查找时，执行引擎只查询关系目标端。
                if not forward:
                    raise ValueError("按主键建立关系时，动作必须作用于关系的来源对象")
                primary_name = other.get("primary_key")
                if not primary_name or primary_name not in other_props:
                    raise ValueError(f"关系「{effect.relation}」的目标对象缺少有效主键")
                assignment = Assignment(
                    property=primary_name,
                    source=effect.source,
                    value=effect.value,
                )
                value = assignment_value(assignment, other_props[primary_name])
                if effect.source == "constant":
                    if not value:
                        raise ValueError("建立关系的目标主键不能为空")
                    # 表达式语言没有反斜杠转义，必须选取未出现在主键中的引号。
                    if isinstance(value, str):
                        quote = "'" if "'" not in value else '"'
                        if quote in value:
                            raise ValueError("同时包含单双引号的主键请通过参数传入")
                        value = f"{quote}{value}{quote}"
                    else:
                        value = str(value).lower()
                    _check_expression(value, fields)
                config["target_source"] = (
                    "parameter" if effect.source == "parameter" else "expression"
                )
                config["target_value"] = value
        configs.append(config)
    return configs
