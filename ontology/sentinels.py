"""哨兵与动作的纯逻辑：命中组合、条件求值、动作参数渲染、参数校验与效果计划（试跑预览与运行态共用）。

实例以 InstanceView 表示：key、对象类型、属性与派生属性合并后的取值。
"""

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from core.json_types import is_json_object
from ontology.expression import ExpressionError, evaluate, evaluate_bool
from ontology.snapshot import display_name

CANDIDATE_CAP = 5000
EFFECT_RULE_TYPES = frozenset(
    {
        "update_property",
        "create_object",
        "create_link",
        "delete_link",
        "webhook",
        "notification",
        "function",
    }
)
_TEMPLATE = re.compile(r"\{\{\s*([A-Za-z_]\w*)\.([A-Za-z_]\w*)\s*\}\}")
_WHOLE_TEMPLATE = re.compile(r"^\{\{(.+)\}\}$")
_PARAM_TEMPLATE = re.compile(r"\{\{\s*(\w+)\s*\}\}")


@dataclass(frozen=True)
class InstanceView:
    key: str
    type_id: str
    values: Mapping[str, Any]
    properties: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class LinkView:
    key: str
    type_id: str
    source: str
    target: str


@dataclass
class SentinelMatchResult:
    candidates: int = 0
    cap_reached: bool = False
    matches: list[dict[str, str]] = field(default_factory=list)


def sentinel_status(enabled: bool, muted: bool) -> str:
    if not enabled:
        return "disabled"
    return "shadow" if muted else "online"


def primary_alias(sentinel: Mapping[str, Any]) -> str | None:
    bindings = [b for b in sentinel.get("bindings") or [] if isinstance(b, Mapping)]
    alias = sentinel.get("primary_alias")
    if alias and any(b.get("alias") == alias for b in bindings):
        return str(alias)
    return str(bindings[0]["alias"]) if bindings else None


def bound_type_ids(sentinel: Mapping[str, Any]) -> set[str]:
    ids = {
        str(b.get("object_type_id"))
        for b in sentinel.get("bindings") or []
        if isinstance(b, Mapping)
    }
    pattern = sentinel.get("pattern") or {}
    for stage in pattern.get("stages") or [] if isinstance(pattern, Mapping) else []:
        if isinstance(stage, Mapping):
            ids.add(str(stage.get("object_type_id")))
    return ids


def bound_link_type_ids(sentinel: Mapping[str, Any]) -> set[str]:
    return {
        str(link.get("link_type_id"))
        for link in sentinel.get("links") or []
        if isinstance(link, Mapping)
    }


def _row_condition(row: Mapping[str, Any], scope: Mapping[str, Any]) -> bool:
    left = (scope.get(str(row.get("left_alias"))) or {}).get(str(row.get("left_prop")))
    if row.get("right_kind") == "property":
        right = (scope.get(str(row.get("right_alias"))) or {}).get(str(row.get("right_prop")))
    else:
        right = row.get("right_value")
    op = row.get("op")
    if op == "contains":
        return right is not None and left is not None and str(right) in str(left)
    if op in {"==", "!="}:
        equal = left == right or (
            left is not None and right is not None and str(left) == str(right)
        )
        return equal if op == "==" else not equal
    if left is None or right is None:
        return False
    try:
        lv, rv = float(left), float(right)
    except TypeError, ValueError:
        return False
    return {">": lv > rv, ">=": lv >= rv, "<": lv < rv, "<=": lv <= rv}.get(str(op), False)


def condition_holds(sentinel: Mapping[str, Any], scope: Mapping[str, Any], now: datetime) -> bool:
    condition = sentinel.get("condition")
    if isinstance(condition, str) and condition.strip():
        return evaluate_bool(condition, scope, now)
    rows = [row for row in sentinel.get("condition_rows") or [] if isinstance(row, Mapping)]
    if not rows:
        return True
    results = [_row_condition(row, scope) for row in rows]
    return any(results) if sentinel.get("condition_logic") == "or" else all(results)


def match_sentinel(
    sentinel: Mapping[str, Any],
    instances_by_type: Mapping[str, Sequence[InstanceView]],
    links: Sequence[LinkView],
    now: datetime,
    *,
    cap: int = CANDIDATE_CAP,
    only_keys: set[str] | None = None,
) -> SentinelMatchResult:
    """以主别名为起点，沿哨兵 links 展开其余别名，过滤后求判定条件。only_keys 限定主别名的候选。"""
    bindings = [b for b in sentinel.get("bindings") or [] if is_json_object(b)]
    alias = primary_alias(sentinel)
    primary = next((b for b in bindings if b.get("alias") == alias), None)
    if primary is None:
        return SentinelMatchResult()
    by_key = {item.key: item for items in instances_by_type.values() for item in items}
    pool = instances_by_type.get(str(primary.get("object_type_id")), [])
    if only_keys is not None:
        pool = [item for item in pool if item.key in only_keys]
    combos: list[dict[str, str]] = [{str(alias): item.key} for item in pool]
    resolved = {str(alias)}
    forward_index: dict[tuple[str, str], list[str]] = {}
    backward_index: dict[tuple[str, str], list[str]] = {}
    for link in links:
        forward_index.setdefault((link.type_id, link.source), []).append(link.target)
        backward_index.setdefault((link.type_id, link.target), []).append(link.source)
    progress = True
    sentinel_links = [link for link in sentinel.get("links") or [] if isinstance(link, Mapping)]
    while progress:
        progress = False
        for sentinel_link in sentinel_links:
            source_alias, target_alias = (
                str(sentinel_link.get("from")),
                str(sentinel_link.get("to")),
            )
            forward = source_alias in resolved and target_alias not in resolved
            backward = target_alias in resolved and source_alias not in resolved
            if not forward and not backward:
                continue
            link_type = str(sentinel_link.get("link_type_id"))
            expanded: list[dict[str, str]] = []
            for combo in combos:
                anchor = combo[source_alias if forward else target_alias]
                index = forward_index if forward else backward_index
                for neighbor in index.get((link_type, anchor), []):
                    expanded.append(
                        {**combo, (target_alias if forward else source_alias): neighbor}
                    )
            combos = expanded[: cap * 2]
            resolved.add(target_alias if forward else source_alias)
            progress = True
    for binding in bindings:
        name = str(binding.get("alias"))
        if name in resolved:
            continue
        extra = list(instances_by_type.get(str(binding.get("object_type_id")), []))[:20]
        combos = [{**combo, name: item.key} for combo in combos for item in extra]
    result = SentinelMatchResult(candidates=min(len(combos), cap), cap_reached=len(combos) > cap)
    for combo in combos[:cap]:
        scope = {name: dict(by_key[key].values) for name, key in combo.items() if key in by_key}
        if not all(
            evaluate_bool(binding.get("filter"), scope, now)
            for binding in bindings
            if binding.get("filter")
        ):
            continue
        if condition_holds(sentinel, scope, now):
            result.matches.append(combo)
    return result


# 事件上下文可取的键（同参考 SENTINEL_EVENT_PARAMETER_PROPERTIES）；参考存驼峰，这里两种写法都认。
EVENT_CONTEXT_KEYS = {
    "edge": "edge",
    "match_key": "match_key",
    "matchKey": "match_key",
    "occurred_at": "occurred_at",
    "occurredAt": "occurred_at",
    "sentinel_id": "sentinel_id",
    "sentinelId": "sentinel_id",
    "sentinel_name": "sentinel_name",
    "sentinelName": "sentinel_name",
}
_MISSING = object()


def _structured_binding(
    binding: Mapping[str, Any],
    match: Mapping[str, str],
    scope: Mapping[str, Mapping[str, Any]],
    primary: str | None,
    event: Mapping[str, Any],
) -> Any:
    """对象形式的参数绑定（同参考 _resolve_parameter_binding）：固定值、命中属性、主对象实例 ID、事件上下文。
    不认识来源的对象原样当字面量；取不到值返回 _MISSING，交给动作校验按必填 / 默认值处理。"""
    source = binding.get("source_type", binding.get("sourceType", binding.get("source")))
    source = str(source).strip().lower().replace("-", "_") if isinstance(source, str) else None
    if source in ("constant", "literal"):
        return binding.get("value", binding.get("source_value"))
    if source in ("event", "event_property", "edge"):
        prop = str(binding.get("property") or binding.get("source_value") or "edge")
        key = EVENT_CONTEXT_KEYS.get(prop)
        return event.get(key, _MISSING) if key else _MISSING
    if source in ("primary_id", "target_id", "property", "match", "match_property"):
        alias = str(binding.get("alias") or primary or "")
        if source in ("primary_id", "target_id"):
            return match.get(alias, _MISSING)
        prop = str(binding.get("property") or binding.get("source_value") or "")
        if prop == "id":
            return match.get(alias, _MISSING)
        return scope.get(alias, {}).get(prop, _MISSING)
    return dict(binding)


def render_parameters(
    bindings: Mapping[str, Any] | None,
    match: Mapping[str, str],
    lookup: Callable[[str], InstanceView | None],
    now: datetime,
    *,
    primary: str | None = None,
    event: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """渲染动作参数：`{{alias.prop}}` 取命中实例的值；整串模板按表达式求值；`{{event.edge}}` 取事件上下文；
    对象形式的绑定见 _structured_binding。"""
    context = dict(event or {})
    scope: dict[str, Any] = {}
    for alias, key in match.items():
        view = lookup(key)
        scope[alias] = dict(view.values) if view is not None else {}
    scope["event"] = context
    result: dict[str, Any] = {}
    for name, binding in (bindings or {}).items():
        if isinstance(binding, Mapping):
            value = _structured_binding(binding, match, scope, primary, context)
            if value is not _MISSING:
                result[name] = value
            continue
        if not isinstance(binding, str):
            result[name] = binding
            continue
        whole = _WHOLE_TEMPLATE.match(binding)
        if whole and "}}" not in whole.group(1):
            try:
                result[name] = evaluate(whole.group(1), scope, now)
            except ExpressionError:
                result[name] = None
            continue
        result[name] = _TEMPLATE.sub(
            lambda m: (
                "" if (value := scope.get(m.group(1), {}).get(m.group(2))) is None else str(value)
            ),
            binding,
        )
    return result


def action_target_alias(sentinel: Mapping[str, Any], action: Mapping[str, Any]) -> str | None:
    for binding in sentinel.get("bindings") or []:
        if isinstance(binding, Mapping) and str(binding.get("object_type_id")) == str(
            action.get("object_type_id")
        ):
            return str(binding.get("alias"))
    return None


def action_rule_error(action: Mapping[str, Any]) -> str | None:
    """按计划器实际读取的 config.type 判断，单独的校验条件不会产生执行效果。"""
    name = display_name(action)
    rules = action.get("rules")
    if not isinstance(rules, list):
        rules = []
    has_effect = False
    for rule in rules:
        if not isinstance(rule, Mapping):
            return f"动作「{name}」的规则格式无效"
        if not rule.get("enabled", True):
            continue
        config = rule.get("config")
        if not isinstance(config, Mapping):
            return f"动作「{name}」缺少执行规则配置"
        kind = config.get("type")
        if kind == "validation":
            continue
        if not isinstance(kind, str) or kind not in EFFECT_RULE_TYPES:
            return f"动作「{name}」的执行规则类型无效"
        has_effect = True
        if kind == "create_object":
            if not config.get("target_object_type_id"):
                return f"动作「{name}」的创建对象规则缺少目标对象类型"
            mappings = config.get("property_mappings")
            if not isinstance(mappings, list) or not mappings:
                return f"动作「{name}」的创建对象规则缺少属性映射"
            for item in mappings:
                prop = item.get("target_property") if isinstance(item, Mapping) else None
                if not isinstance(prop, str) or not prop.strip():
                    return f"动作「{name}」的创建对象规则缺少目标属性"
    if not has_effect:
        return f"动作「{name}」至少需要一条已启用的执行规则，验证规则不能单独执行"
    return None


def validate_action(
    action: Mapping[str, Any],
    target: InstanceView | None,
    parameters: Mapping[str, Any],
    functions: Mapping[str, Mapping[str, Any]],
    now: datetime,
) -> list[str]:
    rule_error = action_rule_error(action)
    if rule_error:
        return [rule_error]
    errors: list[str] = []
    for parameter in action.get("parameters") or []:
        if not isinstance(parameter, Mapping):
            continue
        name = str(parameter.get("name"))
        value = parameters.get(name)
        missing = value is None or (isinstance(value, str) and not value.strip())
        if parameter.get("required") and missing:
            errors.append(f"参数「{parameter.get('display_name') or name}」必填")
    scope = {
        "": {**dict(target.values if target else {}), **dict(parameters)},
        "object": dict(target.values) if target else {},
        "target": dict(target.values) if target else {},
        "params": dict(parameters),
    }
    function_id = action.get("validation_function_id")
    if function_id:
        fn = functions.get(str(function_id))
        if (
            fn is not None
            and fn.get("enabled", True)
            and fn.get("language", "expression") == "expression"
        ):
            try:
                verdict = evaluate(str(fn.get("body") or ""), scope, now)
            except ExpressionError as exc:
                errors.append(f"校验函数「{display_name(fn)}」执行失败：{exc}")
            else:
                if is_json_object(verdict):
                    if verdict.get("valid") is False:
                        errors.extend(str(item) for item in verdict.get("errors") or ["校验未通过"])
                elif verdict is False:
                    errors.append(fn.get("error_message") or f"校验函数「{display_name(fn)}」未通过")
    for rule in action.get("rules") or []:
        if not isinstance(rule, Mapping) or not rule.get("enabled", True):
            continue
        config = rule.get("config")
        if not isinstance(config, Mapping) or config.get("type") != "validation":
            continue
        condition = str(config.get("condition") or "")
        if condition and not evaluate_bool(condition, scope, now):
            errors.append(
                str(config.get("error_message") or f"规则「{rule.get('name')}」校验未通过")
            )
    return errors


def resolve_value(
    source: str | None,
    value: Any,
    parameters: Mapping[str, Any],
    target: InstanceView | None,
    functions: Mapping[str, Mapping[str, Any]],
    function_id: str | None,
    now: datetime,
) -> Any:
    """动作规则里取值：参数、常量、表达式或函数。"""
    scope = {
        "": {**dict(target.values if target else {}), **dict(parameters)},
        "object": dict(target.values) if target else {},
        "params": dict(parameters),
    }
    if source == "parameter":
        return parameters.get(str(value))
    if source in {"source_property", "property"}:
        return (target.values if target else {}).get(str(value))
    if source == "expression":
        try:
            return evaluate(str(value), scope, now)
        except ExpressionError:
            return None
    if source == "function":
        fn = functions.get(str(function_id or value))
        if fn is None:
            return None
        try:
            return evaluate(str(fn.get("body") or ""), scope, now)
        except ExpressionError:
            return None
    return value


def render_text(template: str, parameters: Mapping[str, Any], target: InstanceView | None) -> str:
    values = target.values if target else {}
    return _PARAM_TEMPLATE.sub(
        lambda m: str(parameters.get(m.group(1), values.get(m.group(1), "")) or ""), template
    )


def plan_effects(
    action: Mapping[str, Any],
    target: InstanceView | None,
    parameters: Mapping[str, Any],
    snapshot: Mapping[str, Any],
    now: datetime,
) -> list[dict[str, Any]]:
    """动作规则 → 预期效果（真实执行与试跑计划共用）。"""
    functions = {str(item.get("id")): item for item in snapshot.get("functions") or []}
    object_types = {str(item.get("id")): item for item in snapshot.get("object_types") or []}
    link_types = {str(item.get("id")): item for item in snapshot.get("link_types") or []}
    effects: list[dict[str, Any]] = []
    rules = sorted(
        (
            rule
            for rule in action.get("rules") or []
            if is_json_object(rule) and rule.get("enabled", True)
        ),
        key=lambda rule: rule.get("order", 0),
    )
    for rule in rules:
        config = rule.get("config")
        if not is_json_object(config):
            continue
        kind = config.get("type")
        if kind == "update_property":
            prop = str(config.get("target_property"))
            new_value = resolve_value(
                config.get("value_source"),
                config.get("value"),
                parameters,
                target,
                functions,
                config.get("function_id"),
                now,
            )
            effects.append(
                {
                    "type": "update_property",
                    "description": f"{prop} → {new_value}",
                    "target_object_type_id": action.get("object_type_id"),
                    "target_instance_id": target.key if target else None,
                    "property": prop,
                    "old_value": (target.properties if target else {}).get(prop),
                    "new_value": new_value,
                }
            )
        elif kind == "create_object":
            object_type = object_types.get(str(config.get("target_object_type_id")))
            values = {
                str(item.get("target_property")): resolve_value(
                    item.get("source_type"),
                    item.get("source_value"),
                    parameters,
                    target,
                    functions,
                    item.get("function_id"),
                    now,
                )
                for item in config.get("property_mappings") or []
                if is_json_object(item)
            }
            effects.append(
                {
                    "type": "create_object",
                    "description": f"创建{display_name(object_type) if object_type else '对象'}",
                    "target_object_type_id": config.get("target_object_type_id"),
                    "new_value": values,
                }
            )
        elif kind in {"create_link", "delete_link"}:
            link_type = link_types.get(str(config.get("link_type_id")))
            verb = "建立" if kind == "create_link" else "解除"
            target_value = None
            if kind == "create_link" and config.get("target_source") == "source":
                # 同参考：源对象自身，关系两端都是本次的目标实例
                target_value = target.key if target else None
            elif kind == "create_link":
                target_value = resolve_value(
                    "parameter"
                    if config.get("target_source") == "parameter"
                    else "expression"
                    if config.get("target_source") == "expression"
                    else "constant",
                    config.get("target_value"),
                    parameters,
                    target,
                    functions,
                    None,
                    now,
                )
            effects.append(
                {
                    "type": kind,
                    "description": f"{verb}关系「{display_name(link_type) if link_type else config.get('link_type_id')}」",
                    "link_type_id": config.get("link_type_id"),
                    "target_instance_id": target.key if target else None,
                    "new_value": target_value,
                    "target_source": config.get("target_source"),
                    "condition": config.get("condition") if kind == "delete_link" else None,
                }
            )
        elif kind == "webhook":
            effects.append(
                {
                    "type": "webhook",
                    "description": f"调用 {config.get('method', 'POST')} {config.get('url')}",
                    "url": config.get("url"),
                    "method": config.get("method", "POST"),
                    "headers": dict(config.get("headers") or {}),
                    "body": render_text(str(config.get("body_template") or ""), parameters, target),
                }
            )
        elif kind == "notification":
            recipient = config.get("recipient")
            if config.get("recipient_source") == "parameter":
                recipient = parameters.get(str(recipient), recipient)
            elif config.get("recipient_source") == "property":
                recipient = (target.values if target else {}).get(str(recipient), recipient)
            elif config.get("recipient_source") == "link":
                recipient = None  # 沿关系取收件人要查库，由动作引擎在执行前解析
            message = render_text(str(config.get("message_template") or ""), parameters, target)
            effects.append(
                {
                    "type": "notification",
                    "description": f"通知 {recipient}：{message}",
                    "channel": config.get("channel", "internal"),
                    "recipient": recipient,
                    "recipient_source": config.get("recipient_source") or "constant",
                    "link_type_id": config.get("link_type_id"),
                    "recipient_property": config.get("recipient_property"),
                    "subject": config.get("subject"),
                    "message": message,
                }
            )
        elif kind == "function":
            fn = functions.get(str(config.get("function_id")))
            effects.append(
                {
                    "type": "function",
                    "description": f"调用函数「{display_name(fn) if fn else config.get('function_id')}」",
                    "function_id": config.get("function_id"),
                }
            )
    return effects
