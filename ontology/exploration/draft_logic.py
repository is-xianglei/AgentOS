"""用画布身份解析需求中的业务逻辑。模型只能描述业务名称和表达式，所有引用在本地绑定。"""

from collections import Counter
from collections.abc import Mapping
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel

from ontology.exploration import canvas as canvas_ops
from ontology.exploration import converter
from ontology.exploration.bindings import resolve_state_property, rule_scope_error
from ontology.exploration.draft_effects import EffectPlan, UpdateProperty, compile_effects
from ontology.exploration.draft_review import coverage, issue
from ontology.exploration.draft_sentinels import SentinelPlan, compile_sentinel
from ontology.expression import (
    BinaryExpression,
    ExpressionError,
    compile_draft_expression,
)
from ontology.sentinels import action_rule_error


class CheckPlan(BaseModel, extra="forbid"):
    constraint: str
    condition: str | BinaryExpression
    error_message: str


class ActionPlan(BaseModel, extra="forbid"):
    behavior: str
    checks: list[CheckPlan]
    effects: list[EffectPlan]
    unresolved: str | None


class FunctionPlan(BaseModel, extra="forbid"):
    rule: str
    body: str | BinaryExpression
    return_type: Literal["number", "boolean", "string", "date", "datetime"]
    computed_property: str | None


class DraftPlan(BaseModel, extra="forbid"):
    actions: list[ActionPlan]
    functions: list[FunctionPlan]
    sentinels: list[SentinelPlan]
    warnings: list[str]


_EFFECT_NAMES = {
    "update_property": "更新属性",
    "create_object": "创建对象",
    "create_link": "建立关系",
    "delete_link": "解除关系",
    "notification": "站内通知",
}


def _state_transition(
    behavior: dict[str, Any],
    obj: dict[str, Any],
    effects: list[EffectPlan],
) -> CheckPlan | None:
    before = behavior["from_state"].strip()
    after = behavior["to_state"].strip()
    prop = resolve_state_property(behavior, obj["properties"])
    if prop is None:
        return None
    field = prop["name"]
    if after:
        update = UpdateProperty(
            type="update_property",
            property=field,
            source="constant",
            value=after,
        )
        writes = [e for e in effects if isinstance(e, UpdateProperty) and e.property == field]
        if not writes:
            effects.insert(0, update)
        elif writes != [update]:
            raise ValueError(f"对 {field} 的赋值与画布目标状态「{after}」冲突")
    if not before:
        return None
    quote = '"' if "'" in before else "'"
    if quote in before:
        raise ValueError("起始状态同时包含两种引号，无法安全生成条件")
    return CheckPlan(
        constraint="起始状态",
        condition=f"object.{field} == {quote}{before}{quote}",
        error_message=f"当前{prop['display_name']}必须为「{before}」",
    )


def _action_rules(
    plan: ActionPlan,
    behavior: dict[str, Any],
    action: dict[str, Any],
    objects: dict[str, dict[str, Any]],
    links: list[dict[str, Any]],
    functions: dict[str, dict[str, Any]],
    additional_checks: list[CheckPlan],
    id_map: dict[str, str],
) -> list[dict[str, Any]]:
    if plan.unresolved is not None:
        raise ValueError(plan.unresolved.strip() or "需求中尚有未明确的约束或执行效果")
    obj = objects[behavior["object"].strip()]
    fields = {
        "object": {p["name"] for p in obj["properties"]},
        "params": {p["name"] for p in action["parameters"]},
    }
    field_types = {
        "object": {p["name"]: p["type"] for p in obj["properties"]},
        "params": {p["name"]: p["type"] for p in action["parameters"]},
    }
    constraints = [text.strip() for text in behavior["constraints"] if text.strip()]
    if Counter(check.constraint.strip() for check in plan.checks) != Counter(constraints):
        raise ValueError("请逐条覆盖行为约束，constraint 需填写画布原文")
    effects = list(plan.effects)
    state_check = _state_transition(behavior, obj, effects)
    checks = [*plan.checks, *additional_checks]
    if state_check:
        checks.insert(0, state_check)
    rules: list[dict[str, Any]] = []
    seed = f"action:{behavior['id']}"
    for index, check in enumerate(checks):
        try:
            condition = compile_draft_expression(
                check.condition,
                fields,
                object_names={"object": behavior["object"]},
                field_types=field_types,
                condition=True,
            )
        except ExpressionError as exc:
            raise ValueError(f"约束「{check.constraint}」检查失败，{exc}") from exc
        config = {
            "type": "validation",
            "condition": condition,
            "error_message": check.error_message.strip() or check.constraint,
        }
        rule = {
            "id": converter.stable_id(f"{seed}:check:{index}", id_map),
            "name": check.constraint,
            "type": "validation",
            "order": len(rules) + 1,
            "enabled": True,
            "config": config,
        }
        rules.append(rule)
    configs = compile_effects(effects, action, objects, links, functions)
    for index, config in enumerate(configs):
        kind = config["type"]
        label = config.get("target_property") or ""
        rule = {
            "id": converter.stable_id(f"{seed}:effect:{kind}:{index}", id_map),
            "name": f"{_EFFECT_NAMES[kind]} {label}".strip(),
            "type": kind,
            "order": len(rules) + 1,
            "enabled": True,
            "config": config,
        }
        rules.append(rule)
    error = action_rule_error({**action, "rules": rules})
    if error:
        raise ValueError(error)
    return rules


def _compile_function(
    plan: FunctionPlan,
    rule: dict[str, Any],
    obj: dict[str, Any],
    action: dict[str, Any] | None,
    computed: set[str],
    function_id: str,
    object_name: str,
) -> dict[str, Any]:
    derivation = rule["kind"] == "derivation"
    props = {p["name"]: p for p in obj["properties"]}
    fields = {"object": set(props)}
    if action is not None:
        fields["params"] = {p["name"] for p in action["parameters"]}
    if derivation:
        # 投影按原始属性一次求值，不允许循环或依赖另一个尚未计算的字段。
        fields["object"] -= computed
    elif plan.return_type != "boolean" or plan.computed_property is not None:
        raise ValueError("校验函数应返回布尔值且不绑定计算属性")
    field_types = {"object": {name: prop["type"] for name, prop in props.items()}}
    if action is not None:
        field_types["params"] = {p["name"]: p["type"] for p in action["parameters"]}
    body = compile_draft_expression(
        plan.body,
        fields,
        object_names={"object": object_name},
        field_types=field_types,
        condition=plan.return_type == "boolean",
        expected_type=plan.return_type,
    )
    config = {
        "enabled": True,
        "language": "expression",
        "body": body,
        "return_type": plan.return_type,
        "function_type": "object" if action is None else "action_validation",
    }
    if action is not None:
        config["target_action_id"] = action["id"]
    else:
        config["target_object_type_id"] = obj["id"]
    if rule["error_message"]:
        config["error_message"] = rule["error_message"]
    if derivation and not plan.computed_property:
        raise ValueError("派生规则缺少结果属性，请绑定当前对象的计算目标")
    if derivation and plan.computed_property is not None:
        prop = props.get(plan.computed_property)
        if not prop or prop["name"] == obj.get("primary_key") or prop.get("function_id"):
            raise ValueError("计算属性须为未绑定的非主键属性")
        kind = prop["type"]
        expected = {"integer": "number", "decimal": "number", "enum": "string"}.get(kind, kind)
        if expected != plan.return_type:
            raise ValueError(f"计算属性「{prop['name']}」要求函数返回 {expected}")
        prop.update(source="computed", function_id=function_id)
    return config


def _check_event_bindings(
    name: str,
    action: dict[str, Any],
    config: dict[str, Any],
    object_names: dict[str, str],
) -> None:
    """只认可来源动作已编译的作用对象和创建对象，不能从结果描述推断写入目标。"""
    if not config["on_change"]:
        raise ValueError(f"来源行为「{name}」要求变化触发，请使用 change 或 both")
    targets = {action["object_type_id"]}
    for rule in action["rules"]:
        effect = rule["config"]
        if rule.get("enabled", True) and effect["type"] == "create_object":
            targets.add(effect["target_object_type_id"])
    if not any(binding["object_type_id"] in targets for binding in config["bindings"]):
        choices = "、".join(sorted(object_names[target] for target in targets))
        raise ValueError(f"监听对象须包含来源行为「{name}」的作用对象或实际创建的对象，候选为 {choices}")


def compile_draft(
    canvas: Mapping[str, Any],
    plan: DraftPlan,
    *,
    used_ids: dict[str, str] | None = None,
    document_id: UUID | None = None,
    session_id: UUID | None = None,
) -> dict[str, Any]:
    """依次绑定函数、动作和哨兵。无效效果整组舍弃，保留可审阅的基础结构与原因。"""
    data = canvas_ops.normalize_canvas(canvas)
    result = converter.convert(
        data,
        used_ids=used_ids,
        document_id=document_id,
        session_id=session_id,
    )
    snapshot = result["snapshot"]
    id_map = result["id_map"]
    by_id = {item["id"]: item for item in snapshot["object_types"] + snapshot["actions"]}
    objects = {o["name"]: by_id[id_map[f"object:{o['id']}"]] for o in data["objects"]}
    actions = {}
    for behavior in data["behaviors"]:
        key = f"action:{behavior['id']}"
        if id_map.get(key) in by_id:
            actions[behavior["name"]] = by_id[id_map[key]]
    links = snapshot["link_types"]
    report = {item["target_id"]: item for item in result["created"]}
    sources = {}
    if document_id:
        sources["document_id"] = str(document_id)
    if session_id:
        sources["session_id"] = str(session_id)
    diagnostics: list[dict[str, Any]] = []
    warnings = result["warnings"]
    used_names: dict[str, dict[str, str]] = {"functions": {}, "sentinels": {}}

    def record(
        kind: str,
        group: str,
        item: dict[str, Any],
        reason: str,
        element_id: str = "",
        config: dict[str, Any] | None = None,
        *,
        cause: Exception | None = None,
        dependencies: list[str] | None = None,
        expression: str | BinaryExpression | None = None,
    ) -> None:
        label = item["display_name"] or item["name"]
        if config is None:
            problem = issue(
                kind + "s", group, item["name"], f"「{label}」{reason}",
                cause=cause, dependencies=dependencies, expression=expression,
            )
            diagnostics.append(problem)
            skipped = converter.result_item(f"{kind}_skipped", group, item["id"], label, "", reason)
            result["skipped"].append(skipped)
            return
        collection = kind + "s"
        source = {**sources, "canvas_kind": group, "canvas_id": item["id"]}
        entry = {
            "id": element_id,
            "name": converter.tech_name(item, kind, used_names[collection]),
            "display_name": label,
            "description": item.get("statement") or item["description"],
            "source": source,
            **config,
        }
        snapshot[collection].append(entry)
        created = converter.result_item(kind, group, item["id"], label, element_id, reason)
        result["created"].append(created)

    function_plans = {fn.rule: fn for fn in plan.functions}
    function_counts = Counter(fn.rule for fn in plan.functions)
    functions = {}
    additional_checks: dict[str, list[CheckPlan]] = {key: [] for key in actions}
    object_names = {obj["id"]: name for name, obj in objects.items()}
    blocked: dict[str, list[str]] = {}
    attached_alerts: dict[str, list[dict[str, Any]]] = {}
    monitors = {("events", event["name"]): event for event in data["events"]}
    computed: dict[str, set[str]] = {}
    for rule in data["rules"]:
        fn = function_plans.get(rule["name"])
        target_field = rule.get("computed_property") or (fn.computed_property if fn else None)
        if rule["kind"] == "derivation" and target_field:
            computed.setdefault(rule["applies_to"].strip(), set()).add(target_field)
    for rule in data["rules"]:
        name = rule["name"]
        target = rule["applies_to"].strip()
        action = actions.get(target)
        obj = objects.get(target)
        if rule["kind"] == "alert":
            if rule.get("event_ref"):
                attached_alerts.setdefault(rule["event_ref"], []).append(rule)
            else:
                monitors["rules", name] = rule
            continue
        if rule["kind"] == "approval":
            if action is None or obj is not None:
                if action is not None:
                    blocked.setdefault(target, []).append(name)
                record("rule", "rules", rule, "审批规则需明确指向唯一的行为")
                continue
            action["requires_approval"] = True
            warnings.append(f"「{name}」已设为动作「{target}」全量审批，请复核条件和审批路由")
            continue
        fn = function_plans.pop(name, None)
        fn_id = converter.stable_id(f"function:{rule['id']}", id_map)
        try:
            if (action is None) == (obj is None):
                raise ValueError("请明确唯一的作用对象或行为")
            if scope_error := rule_scope_error(rule["kind"], on_action=action is not None):
                raise ValueError(scope_error)
            if action is not None:
                obj = by_id[action["object_type_id"]]
            assert obj is not None
            target_field = rule.get("computed_property")
            if rule.get("expression"):
                # 已确认的声明由本地编译，模型不能重写运算符、阈值或目标。
                kind: Any = "boolean"
                if rule["kind"] == "derivation":
                    fields = {p["name"]: p["type"] for p in obj["properties"]}
                    if target_field not in fields:
                        raise ValueError("请为派生表达式明确指定存在的计算属性")
                    kind = fields[target_field]
                    kind = {"integer": "number", "decimal": "number", "enum": "string"}.get(kind, kind)
                fn = FunctionPlan(
                    rule=name, body=rule["expression"], return_type=kind,
                    computed_property=target_field,
                )
            elif fn is None or function_counts[name] != 1:
                raise ValueError("缺少唯一的函数定义")
            elif target_field and target_field != fn.computed_property:
                raise ValueError(f"函数必须使用画布已确认的计算属性「{target_field}」")
            config = _compile_function(
                fn, rule, obj, action, computed.get(target, set()), fn_id, object_names[obj["id"]],
            )
        except (ExpressionError, ValueError) as exc:
            record(
                "function", "rules", rule, f"无法生成函数，{exc}",
                cause=exc, expression=fn.body if fn else None,
            )
            if action is not None:
                blocked.setdefault(target, []).append(name)
            continue
        body = config["body"]
        reason = f"对象函数，{body}"
        if action is not None:
            if "validation_function_id" not in action:
                action["validation_function_id"] = fn_id
                reason = f"校验动作「{target}」，{body}"
            else:
                # 运行时每个动作只有一个函数槽，其余校验用同一表达式作为内联规则。
                check = CheckPlan(
                    constraint=name,
                    condition=body,
                    error_message=rule["error_message"],
                )
                additional_checks[target].append(check)
                reason = f"已作为「{target}」的附加校验规则，{body}"
        elif fn.computed_property:
            reason = f"计算 {target}.{fn.computed_property} = {body}"
        record("function", "rules", rule, reason, fn_id, config)
        functions[name] = snapshot["functions"][-1]
    for name in function_plans:
        problem = issue(
            "functions", "rules", name, f"函数引用了缺失或不适用的规则「{name}」",
            code="unknown_plan_source",
        )
        diagnostics.append(problem)

    action_plans = {a.behavior: a for a in plan.actions}
    counts = Counter(a.behavior for a in plan.actions)
    for behavior in data["behaviors"]:
        name = behavior["name"]
        action = actions.get(name)
        if action is None:
            continue
        proposal = action_plans.pop(name, None)
        summary = report[action["id"]]
        try:
            if name in blocked:
                raise ValueError("动作依赖的校验规则尚未完整生成")
            if proposal is None or counts[name] != 1:
                raise ValueError("缺少唯一的行为配置")
            action["rules"] = _action_rules(
                proposal,
                behavior,
                action,
                objects,
                links,
                functions,
                additional_checks[name],
                id_map,
            )
        except (ExpressionError, ValueError) as exc:
            summary["reason"] = f"仅生成动作结构，未配置执行规则，{exc}"
            problem = issue(
                "actions", "behaviors", name, f"动作「{name}」{summary['reason']}",
                cause=exc, dependencies=blocked.get(name),
            )
            diagnostics.append(problem)
            continue
        descriptions = []
        for rule in action["rules"]:
            config = rule["config"]
            if rule["type"] == "validation":
                descriptions.append(f"校验 {config['condition']}")
            elif rule["type"] == "update_property" and config["value_source"] != "function":
                descriptions.append(f"{rule['name']} ← {config['value_source']}({config['value']})")
            else:
                descriptions.append(rule["name"])
        if action.get("validation_function_id"):
            descriptions.insert(0, "校验函数")
        if action["requires_approval"]:
            descriptions.append("需审批")
        summary["reason"] = "、".join(descriptions)
    for name in action_plans:
        problem = issue(
            "actions", "behaviors", name, f"动作引用了未声明的行为「{name}」",
            code="unknown_plan_source",
        )
        diagnostics.append(problem)

    proposals: dict[tuple[str, str], SentinelPlan] = {
        (s.source_kind, s.source_name): s for s in plan.sentinels
    }
    monitor_counts: Counter[tuple[str, str]] = Counter((s.source_kind, s.source_name) for s in plan.sentinels)
    event_configs: list[tuple[dict[str, Any], str]] = []
    shared_rules: set[str] = set()
    for monitor_key, source in monitors.items():
        group, name = monitor_key
        monitor = proposals.pop(monitor_key, None)
        dependencies = []
        origin = None
        try:
            if monitor is None or monitor_counts[monitor_key] != 1:
                raise ValueError("缺少唯一的监听配置")
            origin_name = source["source"].strip() if group == "events" else ""
            if group == "events" and not origin_name:
                raise ValueError("事件缺少来源")
            if origin_name and origin_name not in {"behavior", "external", "time"}:
                origin = actions.get(origin_name)
                if origin is None or action_rule_error(origin):
                    dependencies.append(origin_name)
                    raise ValueError(f"来源行为「{origin_name}」不存在或缺少可执行的规则")
            expected = source.get("response_actions")
            response_names = [r.behavior for r in monitor.responses]
            if expected is not None and Counter(expected) != Counter(response_names):
                raise ValueError(f"响应动作必须与事件声明一致，应为 {expected}")
            if expected is None and source.get("consequences") and not response_names:
                raise ValueError("事件声明了后续处理，尚未配置响应动作")
            for response in response_names:
                if response in actions and action_rule_error(actions[response]):
                    dependencies.append(response)
            config = compile_sentinel(monitor, objects, actions, links)
            if origin_name == "time" and not config["on_schedule"]:
                raise ValueError("时间事件应指定扫描周期")
            if origin is not None:
                _check_event_bindings(origin_name, origin, config, object_names)
            alerts = [source] if group == "rules" else attached_alerts.get(name, [])
            for alert in alerts:
                target = alert["applies_to"].strip()
                owner = objects.get(target)
                target_id = owner["id"] if owner else actions.get(target, {}).get("object_type_id")
                if target and not any(b["object_type_id"] == target_id for b in config["bindings"]):
                    raise ValueError(f"监听对象未包含预警规则「{alert['name']}」的作用目标")
        except ValueError as exc:
            record(
                "sentinel", group, source, f"无法生成哨兵，{exc}",
                cause=exc, dependencies=dependencies, expression=monitor.condition if monitor else None,
            )
            continue
        # 老画布无事件引用时只复用唯一、完整执行配置一致的事件，绝不按标题或阈值合并。
        if group == "rules":
            matches = [item_id for previous, item_id in event_configs if previous == config]
            if len(matches) == 1:
                shared_rules.add(name)
                reused = converter.result_item(
                    "alert_binding", group, source["id"], name, matches[0], "复用相同事件监听和响应",
                )
                result["reused"].append(reused)
                continue
        seed = "event_sentinel" if group == "events" else "sentinel"
        sentinel_id = converter.stable_id(f"{seed}:{source['id']}", id_map)
        if group == "events":
            event_configs.append((config, sentinel_id))
            if origin is not None:
                # 来源是结构依赖，不加入响应动作，也不影响对旧画布相同监听配置的复用判断。
                config = {**config, "source_action_id": origin["id"]}
            for alert in alerts:
                reused = converter.result_item(
                    "alert_binding", "rules", alert["id"], alert["name"], sentinel_id,
                    f"绑定到事件「{name}」",
                )
                result["reused"].append(reused)
        responses = "、".join(response_names)
        triggers = []
        if config["on_change"]:
            triggers.append("数据变化时检查")
        if config["on_schedule"]:
            triggers.append(f"每 {monitor.interval_seconds} 秒扫描")
        reason = (
            f"影子模式，{'、'.join(triggers)}，{config['condition']}，响应动作为{responses or '无'}"
        )
        record("sentinel", group, source, reason, sentinel_id, config)
    for group, name in proposals:
        problem = issue(
            "sentinels", group, name, f"哨兵引用了未声明的来源「{group}.{name}」",
            code="unknown_plan_source",
        )
        diagnostics.append(problem)
    for event, alerts in attached_alerts.items():
        if ("events", event) not in monitors:
            for alert in alerts:
                record("sentinel", "rules", alert, f"绑定的事件「{event}」不存在")
    problems = [problem["message"] for problem in diagnostics]
    result["diagnostics"] = diagnostics
    result["repair_issues"] = problems
    result["warnings"] = list(dict.fromkeys([*problems, *warnings]))
    result["model_notes"] = list(dict.fromkeys(plan.warnings))
    result["coverage"] = coverage(data, result, monitors, shared_rules)
    return result
