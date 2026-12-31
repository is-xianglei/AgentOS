"""将哨兵建议解析为运行时定义，仅接受本次草稿中可验证的引用。"""

from typing import Any, Literal

from pydantic import BaseModel, StrictInt

from ontology.exploration.draft_values import check_field_type, draft_constant
from ontology.expression import BinaryExpression, ExpressionError, compile_draft_expression
from ontology.sentinels import action_rule_error
from ontology.snapshot import PROPERTY_NAME_PATTERN


class SentinelBinding(BaseModel, extra="forbid"):
    alias: str
    object_name: str


class SentinelLink(BaseModel, extra="forbid"):
    relation: str
    source_alias: str
    target_alias: str


class ResponseParameter(BaseModel, extra="forbid"):
    name: str
    source: Literal["property", "primary_id", "constant"]
    value: str


class SentinelResponse(BaseModel, extra="forbid"):
    behavior: str
    parameters: list[ResponseParameter]


class SentinelPlan(BaseModel, extra="forbid"):
    source_kind: Literal["events", "rules"]
    source_name: str
    bindings: list[SentinelBinding]
    links: list[SentinelLink]
    condition: str | BinaryExpression
    trigger: Literal["change", "schedule", "both"]
    interval_seconds: StrictInt | None
    responses: list[SentinelResponse]


def _compile_links(
    plan: SentinelPlan, aliases: dict[str, str], links: list[dict[str, Any]]
) -> list[dict[str, str]]:
    definitions = {link["name"]: link for link in links}
    neighbors: dict[str, set[str]] = {alias: set() for alias in aliases}
    result = []
    for edge in plan.links:
        link = definitions.get(edge.relation)
        if link is None:
            raise ValueError(f"找不到关系「{edge.relation}」")
        source, target = edge.source_alias, edge.target_alias
        if (
            aliases.get(source) != link["source_object_type_id"]
            or aliases.get(target) != link["target_object_type_id"]
        ):
            raise ValueError(f"关系「{edge.relation}」与监听对象的端点不匹配")
        neighbors[source].add(target)
        neighbors[target].add(source)
        result.append({"link_type_id": link["id"], "from": source, "to": target})

    # 运行时只展开从已匹配别名到新别名的边，环边会被忽略，孤立别名会产生笛卡尔积。
    seen: set[str] = set()
    pending = [plan.bindings[0].alias]
    while pending:
        alias = pending.pop()
        if alias not in seen:
            seen.add(alias)
            pending.extend(neighbors[alias] - seen)
    if len(seen) != len(aliases) or len(result) != len(aliases) - 1:
        raise ValueError("所有监听对象必须由无环关系连接，不能重复连线")
    return result


def _compile_parameters(
    response: SentinelResponse,
    action: dict[str, Any],
    properties: dict[str, dict[str, dict[str, Any]]],
    primary: str,
) -> dict[str, Any]:
    parameters = {p["name"]: p for p in action.get("parameters") or []}
    values: dict[str, Any] = {}
    for arg in response.parameters:
        field = parameters.get(arg.name)
        if field is None or arg.name in values:
            raise ValueError(f"「{response.behavior}」参数「{arg.name}」未声明或重复绑定")
        if arg.source == "constant":
            value = draft_constant(arg.value, field)
            values[arg.name] = {"source_type": "constant", "value": value}
        elif arg.source == "primary_id":
            if arg.value not in ("", primary):
                raise ValueError(f"主对象实例 ID 只能来自「{primary}」")
            check_field_type({"type": "string"}, field)
            values[arg.name] = {"source_type": "primary_id", "alias": primary}
        else:
            alias, _, name = arg.value.partition(".")
            prop = properties.get(alias, {}).get(name)
            if prop is None:
                raise ValueError(f"参数「{arg.name}」的来源属性「{arg.value}」不存在")
            check_field_type(prop, field)
            # 结构化绑定把 id 特判为实例键，业务属性 id 需要整串模板按原始类型取值。
            if name == "id":
                values[arg.name] = "{{" + arg.value + "}}"
            else:
                values[arg.name] = {"source_type": "property", "alias": alias, "property": name}
    for name, field in parameters.items():
        if field.get("required") and name not in values:
            raise ValueError(f"「{response.behavior}」缺少必填参数「{name}」")
    return values


def compile_sentinel(
    plan: SentinelPlan,
    objects: dict[str, dict[str, Any]],
    actions: dict[str, dict[str, Any]],
    links: list[dict[str, Any]],
) -> dict[str, Any]:
    """第一项为主对象。生成时仅配置影子监控，发布前由用户决定是否启动响应。"""
    if not plan.bindings:
        raise ValueError("请指定哨兵监听对象")
    scheduled = plan.trigger in ("schedule", "both")
    if scheduled and (plan.interval_seconds is None or plan.interval_seconds < 15):
        raise ValueError("定期扫描间隔至少为 15 秒")
    if not scheduled and plan.interval_seconds is not None:
        raise ValueError("仅变化触发时扫描间隔应为空")

    aliases: dict[str, str] = {}
    properties = {}
    for binding in plan.bindings:
        alias = binding.alias
        if (
            not PROPERTY_NAME_PATTERN.fullmatch(alias)
            or alias in aliases
            or alias in {"event", "true", "false", "null", "None", "undefined", "not"}
        ):
            raise ValueError(f"监听别名「{alias}」无效、保留或重复")
        obj = objects.get(binding.object_name)
        if obj is None:
            raise ValueError(f"找不到监听对象「{binding.object_name}」")
        aliases[alias] = obj["id"]
        properties[alias] = {prop["name"]: prop for prop in obj["properties"]}
    compiled_links = _compile_links(plan, aliases, links)
    fields = {alias: set(props) for alias, props in properties.items()}
    try:
        condition = compile_draft_expression(
            plan.condition,
            fields,
            object_names={b.alias: b.object_name for b in plan.bindings},
            field_types={
                alias: {name: prop["type"] for name, prop in props.items()}
                for alias, props in properties.items()
            },
            condition=True,
            allow_clock=scheduled,
        )
    except ExpressionError as exc:
        raise ValueError(f"哨兵条件无效，{exc}") from exc

    primary = plan.bindings[0].alias
    parameters = {}
    for response in plan.responses:
        action = actions.get(response.behavior)
        if not action or action["id"] in parameters:
            raise ValueError(f"响应动作「{response.behavior}」不存在或重复绑定")
        # 运行时按类型取首个别名，多个同类型目标会让动作误指向另一个实例。
        if list(aliases.values()).count(action.get("object_type_id", "")) != 1:
            raise ValueError(f"响应动作「{response.behavior}」缺少唯一的监听目标")
        problem = action_rule_error(action)
        if problem:
            raise ValueError(problem)
        parameters[action["id"]] = _compile_parameters(response, action, properties, primary)
    return {
        "bindings": [{"alias": key, "object_type_id": value} for key, value in aliases.items()],
        "primary_alias": primary,
        "links": compiled_links,
        "condition": condition,
        "trigger_mode": "on_enter",
        "on_schedule": scheduled,
        "on_change": plan.trigger != "schedule",
        "scan_interval_seconds": plan.interval_seconds,
        "action_ids": list(parameters),
        "action_parameters": parameters,
        "enabled": True,
        "muted": True,
    }
