"""画布中的技术引用。只有在当前作用域和约束下唯一的候选才允许隐式绑定。"""

from collections.abc import Mapping, Sequence
from typing import Any


def rule_scope_error(rule_kind: str, *, on_action: bool) -> str | None:
    """校验在动作执行前运行，派生在对象投影时运行。不能代替用户选择触发动作。"""
    if rule_kind == "derivation" and on_action:
        return "派生规则应指向对象，计算时无法读取动作参数"
    if rule_kind == "approval" and not on_action:
        return "审批规则应指向行为"
    if rule_kind in {"constraint", "validation"} and not on_action:
        return "请指定执行校验的行为。仅绑定对象无法拦截操作，仅读取判断结果可使用布尔派生属性"
    return None


def resolve_actor_object(
    actor: Mapping[str, Any], objects: Mapping[str, dict[str, Any]]
) -> dict[str, Any] | None:
    """主体可引用已有业务对象。隐式复用还需同名、相同主键且属性兼容。"""
    reference = actor.get("object_ref")
    key = str(actor.get("key_attribute") or "").strip()
    if reference:
        obj = objects.get(reference)
        if obj is None:
            raise ValueError(f"主体引用的对象「{reference}」不存在")
    else:
        if actor.get("kind") not in {"person", "org"}:
            return None
        obj = objects.get(actor["name"])
        if obj is None:
            return None
        if not key:
            raise ValueError("同名主体与对象缺少主键依据，请用 object_ref 明确关联或区分名称")
    if key and key != str(obj.get("key_attribute") or "").strip():
        raise ValueError(f"主体与对象「{obj['name']}」主键不一致，请核对业务身份")
    fields = {attribute["name"]: attribute for attribute in obj["attributes"]}
    for attribute in actor["attributes"]:
        name = attribute["name"]
        target = fields.get(name)
        if target is None:
            raise ValueError(f"对象「{obj['name']}」缺少主体属性「{name}」，请先统一属性定义")
        if (
            target["type_hint"] != attribute["type_hint"]
            or set(target["enum"]) != set(attribute["enum"])
        ):
            raise ValueError(f"主体属性「{name}」与对象「{obj['name']}」的类型或可选值冲突")
    return obj


def resolve_state_property(
    behavior: Mapping[str, Any], attributes: Sequence[dict[str, Any]]
) -> dict[str, Any] | None:
    """将行为迁移绑定到唯一的属性，支持同一对象中的多组独立迁移。"""
    name = behavior.get("state_property")
    states = {behavior["from_state"].strip(), behavior["to_state"].strip()} - {""}
    if not name and not states:
        return None
    candidates = []
    enums = []
    for attribute in attributes:
        # 画布和草稿分别使用 enum 与 allowed_values 表达同一属性值域。
        if attribute.get("type_hint", attribute.get("type")) != "enum":
            continue
        values = attribute.get("enum", attribute.get("allowed_values", []))
        enums.append(attribute["name"])
        if values and states.issubset(values):
            candidates.append(attribute)
    choices = "、".join(sorted(a["name"] for a in candidates)) or "无"
    if name:
        for attribute in candidates:
            if attribute["name"] == name:
                return attribute
        raise ValueError(f"指定的 state_property「{name}」不存在或不满足迁移，匹配属性有 {choices}")
    if not candidates:
        required = "、".join(sorted(states))
        available = "、".join(sorted(enums)) or "无"
        raise ValueError(f"没有枚举同时包含「{required}」，请核对起止值与枚举属性 {available}")
    if len(candidates) > 1:
        raise ValueError(f"多个枚举满足起止值，请在 state_property 中指定其一（{choices}）")
    return candidates[0]
