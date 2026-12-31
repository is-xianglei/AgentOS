"""业务澄清的十道质量门：纯函数、确定性，不读数据库、不调模型。

输入一份画布与澄清账本，输出每道门的 blocking / advisory、总数与 ready。
``ready = blocking_count == 0`` 才允许生成需求文档与草稿；force 的留痕在文档服务里做。
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from ontology.exploration import canvas as canvas_ops
from ontology.exploration.answer_gates import answered_question_issue
from ontology.exploration.bindings import (
    resolve_actor_object,
    resolve_state_property,
    rule_scope_error,
)
from ontology.exploration.flow_analysis import flow_issues
from ontology.exploration.relations import resolve_inverse
from ontology.expression import ExpressionError, compile_draft_expression

GATE_DEFINITIONS: tuple[tuple[str, str, int], ...] = (
    ("scope", "业务边界", 0),
    ("objects", "对象齐备", 1),
    ("relations", "关系闭合", 2),
    ("behaviors", "行为落位", 3),
    ("lifecycles", "状态闭环", 3),
    ("rules", "规则绑定", 4),
    ("events", "事件可追溯", 4),
    ("processes", "流程编排", 5),
    ("questions", "疑问清零", 6),
    ("coverage", "场景验收", 7),
)

# 只拦截整句占位或明确缺失的口径，保留「待确认订单数」等可独立成立的业务概念。
_PLACEHOLDER = re.compile(
    r"(?:(?:统计|计算)?(?:口径|公式|阈值|门槛|时限|条件|规则|约束)[:：]?)?"
    r"(?:待定|待确认|待明确|待填写|待补充?|待完善|未定|未确认|未定义|尚未确定|暂无|无|未知|"
    r"视情况而定|尽快|尽快(?:完成|处理|办结)[\u4e00-\u9fff]*|TODO|TBD|TBC|N/?A)",
    re.IGNORECASE,
)
_UNBOUND_LIMIT = re.compile(
    r"(?:超过|大于|小于|高于|低于|达到|超出|[><≥≤]=?)(?:规定的?)?(?:阈值|门槛|规定时间)"
    r"(?=时|则|后|需要?|必须|应|不得|[，。；,;]|$)"
)
_AMOUNT_BOUND = re.compile(
    r"[\d零一二两三四五六七八九十百千万亿](?:元|美元|欧元|人民币|港元|日元|USD|CNY|EUR)"
    r"|(?:[¥￥$]|人民币|USD|CNY|EUR)\d"
    r"|(?:金额|价款)(?:[><≥≤]=?|超过|高于|低于|达到)(?:\d|(?:object|params)\.)",
    re.IGNORECASE,
)


def _criterion_gap(text: str) -> str | None:
    """识别待澄清的执行依据。审批人数等无关数字不能充当金额边界。"""
    value = "".join(text.split()).strip("()（）[]【】。.？?！!…—-")
    if not value or _PLACEHOLDER.fullmatch(value):
        return "请补充明确的执行条件"
    if _UNBOUND_LIMIT.search(value):
        if not re.search(r"(?:阈值|门槛|规定时间)(?:为|是|=|[:：])", value):
            return "请明确阈值、单位或实际引用的业务字段"
    if re.search(r"(大额|小额)(?:订单|交易|支付|付款|采购|报销|申请|款项)", value):
        if not _AMOUNT_BOUND.search(value):
            return "请明确金额边界和单位，或指定比较金额所用的业务字段"
    return None


def _label(item: Mapping[str, Any] | None) -> str | None:
    if not item:
        return None
    return str(item.get("display_name") or item.get("name") or "").strip() or None


def _issue(
    code: str,
    kind: str,
    item: Mapping[str, Any] | None,
    message: str,
    *,
    field: str | None = None,
    target: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    issue: dict[str, Any] = {
        "code": code,
        "kind": kind,
        "id": item.get("id") if item else None,
        "name": _label(item),
        "message": message,
    }
    if field is not None:
        issue["field"] = field
    if target is not None:
        issue["target_id"] = target.get("id")
        issue["target_name"] = _label(target)
    return issue


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [dict(item) for item in value or [] if isinstance(item, Mapping)]


def _strings(value: Any) -> list[str]:
    return [str(item).strip() for item in value or [] if str(item).strip()]


def _check_rule_binding(
    rule: dict[str, Any],
    objects: dict[str, dict[str, Any]],
    behaviors: dict[str, dict[str, Any]],
    events: set[str],
    computed: dict[str, set[str]],
) -> dict[str, Any] | None:
    """以作用域和引用校验规则。未提供执行表达式时由生成阶段解析业务陈述。"""
    def problem(field: str, message: str) -> dict[str, Any]:
        return _issue(f"exploration_rule_{field}_invalid", "rules", rule, message, field=field)

    kind = rule["kind"]
    target = rule["applies_to"].strip()
    action = behaviors.get(target)
    obj = objects.get(target)
    if not target or (obj is None and action is None):
        return problem("applies_to", f"规则目标「{target or '未填'}」解析不到对象或行为")
    if obj is not None and action is not None:
        return problem("applies_to", f"对象和行为同名「{target}」，请区分技术名以明确规则目标")
    if scope_error := rule_scope_error(kind, on_action=action is not None):
        return problem("applies_to", scope_error)
    event = rule.get("event_ref")
    if event and (kind != "alert" or event not in events):
        return problem("event_ref", f"只有预警规则可关联已声明的事件，请核对「{event}」")
    body = rule.get("expression")
    prop = rule.get("computed_property")
    if prop and kind != "derivation":
        return problem("computed_property", "仅派生规则可绑定计算属性")
    if body is not None and kind not in {"constraint", "validation", "derivation"}:
        return problem("expression", "仅约束、校验与派生规则支持执行表达式")
    if body is not None and kind == "derivation" and not prop:
        return problem("computed_property", "请明确派生表达式的目标计算属性")
    if not rule["statement"].strip() and body is None:
        return problem("statement", "请提供规则陈述或执行表达式")
    if body is None and (gap := _criterion_gap(rule["statement"])):
        return problem("statement", f"规则「{rule['name']}」的口径尚未明确，{gap}")
    if action is not None:
        obj = objects.get(action["object"].strip())
    if obj is None:
        # 行为门单独报告缺失对象，避免重复报错。
        return None
    field_types = {"object": {p["name"]: p["type_hint"] for p in obj["attributes"]}}
    if prop and (prop not in field_types["object"] or prop == obj["key_attribute"]):
        return problem("computed_property", f"计算属性「{prop}」须为对象上已声明的非主键属性")
    if body is None:
        return None
    if action is not None:
        field_types["params"] = {p["name"]: p["type_hint"] for p in action["inputs"]}
    fields = {alias: set(types) for alias, types in field_types.items()}
    if kind == "derivation":
        fields["object"] -= computed.get(target, set())
    try:
        compile_draft_expression(
            body,
            fields,
            object_names={"object": obj["name"]},
            field_types=field_types,
            condition=kind != "derivation",
            expected_type=field_types["object"].get(prop),
        )
    except ExpressionError as exc:
        return problem("expression", str(exc))
    return None


def evaluate_gates(
    canvas: Mapping[str, Any],
    questions: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """十道门一次算完；顺序就是建议用户推进的阶段。"""
    data = canvas_ops.normalize_canvas(canvas)
    issues: dict[str, dict[str, list[dict[str, Any]]]] = {
        key: {"blocking": [], "advisory": []} for key, _label_text, _stage in GATE_DEFINITIONS
    }

    def blocking(key: str, code: str, kind: str, item: Mapping[str, Any] | None, message: str, **kwargs: Any) -> None:
        issues[key]["blocking"].append(_issue(code, kind, item, message, **kwargs))

    def advisory(key: str, code: str, kind: str, item: Mapping[str, Any] | None, message: str, **kwargs: Any) -> None:
        issues[key]["advisory"].append(_issue(code, kind, item, message, **kwargs))

    objects = _dicts(data["objects"])
    actors = _dicts(data["actors"])
    behaviors = _dicts(data["behaviors"])
    events = _dicts(data["events"])
    rules = _dicts(data["rules"])
    scenarios = _dicts(data["scenarios"])
    processes = _dicts(data["processes"])
    object_by_name = {str(item.get("name")): item for item in objects}
    actor_by_name = {str(item.get("name")): item for item in actors}
    behavior_by_name = {str(item.get("name")): item for item in behaviors}

    process_by_name = {item["name"]: item for item in processes}

    # 1 业务边界
    if not objects:
        blocking("scope", "exploration_scope_missing_object", "objects", None, "至少需要一个业务对象")
    if not actors:
        blocking("scope", "exploration_scope_missing_actor", "actors", None, "至少需要一个业务主体")
    if not processes and not scenarios:
        blocking("scope", "exploration_scope_missing_flow", "scope", None, "至少需要一个业务流程或业务场景")
    for scenario in scenarios:
        if 0 < len(scenario["goal"].strip()) < 4:
            advisory(
                "scope",
                "exploration_scope_goal_short",
                "scenarios",
                scenario,
                "业务场景缺少明确的业务目标",
                field="goal",
            )

    # 2 对象齐备
    data_actors = []
    for actor in actors:
        if not _strings(actor["responsibilities"]):
            advisory(
                "objects", "exploration_actor_duties_missing", "actors", actor,
                "请说明主体承担的职责", field="responsibilities",
            )
        try:
            bound = resolve_actor_object(actor, object_by_name)
        except ValueError as exc:
            blocking(
                "objects", "exploration_actor_binding_invalid", "actors", actor,
                str(exc), field="object_ref",
            )
            continue
        if bound is None and actor["kind"] in {"person", "org"}:
            data_actors.append(actor)
    for kind, elements in (("objects", objects), ("actors", data_actors)):
        for item in elements:
            attributes = item["attributes"]
            names = {attribute["name"] for attribute in attributes}
            key = str(item.get("key_attribute") or "").strip()
            if not attributes or not key:
                blocking(
                    "objects",
                    "exploration_object_missing_key",
                    kind,
                    item,
                    "请定义数据实体的属性与业务主键",
                    field="key_attribute" if attributes else "attributes",
                )
            elif key not in names:
                blocking(
                    "objects",
                    "exploration_object_key_not_attribute",
                    kind,
                    item,
                    f"业务主键「{key}」不在属性列表里",
                    field="key_attribute",
                )
    for kind, elements, field in (
        ("objects", objects, "attributes"),
        ("actors", actors, "attributes"),
        ("behaviors", behaviors, "inputs"),
    ):
        for item in elements:
            for attribute in item[field]:
                values = attribute["enum"]
                if attribute["type_hint"] == "enum":
                    valid = (
                        len(values) >= 2
                        and all(value and value == value.strip() for value in values)
                        and len(values) == len(set(values))
                    )
                    if valid:
                        continue
                    problem = "枚举至少需要两个互不重复的非空值，且值的首尾不能有空格"
                elif values:
                    problem = "只有 enum 类型的字段可以定义枚举值"
                else:
                    continue
                blocking(
                    "behaviors" if kind == "behaviors" else "objects",
                    "exploration_field_invalid_enum",
                    kind,
                    item,
                    f"字段「{attribute['name']}」{problem}",
                    field=f"{field}.{attribute['name']}.enum",
                )
    for obj in objects:
        attributes = obj["attributes"]
        if len(attributes) > 20:
            advisory("objects", "exploration_object_many_attributes", "objects", obj, "属性超过 20 个，建议拆分对象")
        if not str(obj.get("description") or "").strip():
            advisory("objects", "exploration_object_missing_description", "objects", obj, "对象缺少业务描述")

    # 3 关系闭合
    for obj in objects:
        seen: set[str] = set()
        relations = _dicts(obj.get("relations"))
        for relation in relations:
            target_name = str(relation.get("target") or "").strip()
            target = object_by_name.get(target_name)
            if target is None:
                blocking(
                    "relations",
                    "exploration_relation_target_missing",
                    "objects",
                    obj,
                    f"关系目标「{target_name or '未填'}」解析不到对象",
                    field="relations",
                )
            if not relation.get("cardinality"):
                blocking(
                    "relations",
                    "exploration_relation_cardinality_missing",
                    "objects",
                    obj,
                    "关系缺少基数",
                    field="relations",
                )
            relation_name = str(relation.get("name") or target_name or "").strip()
            if relation_name in seen:
                blocking(
                    "relations",
                    "exploration_relation_duplicate",
                    "objects",
                    obj,
                    f"关系名「{relation_name}」在对象内重复",
                    field="relations",
                )
            seen.add(relation_name)
            try:
                resolve_inverse(obj["name"], relation, object_by_name)
            except ValueError as exc:
                blocking(
                    "relations", "exploration_relation_inverse_invalid", "objects", obj,
                    str(exc), field=f"relations.{relation_name}.inverse_of",
                )
            if (
                target is not None
                and target is not obj
                and not any(
                    str(back.get("target") or "").strip() == str(obj.get("name"))
                    for back in _dicts(target.get("relations"))
                )
            ):
                advisory(
                    "relations",
                    "exploration_relation_reverse_missing",
                    "objects",
                    obj,
                    f"「{obj.get('name')}」到「{target_name}」的反向关系未声明",
                    field="relations",
                )

    # 4 行为落位
    for behavior in behaviors:
        actor_name = str(behavior.get("actor") or "").strip()
        object_name = str(behavior.get("object") or "").strip()
        if not actor_name or actor_name not in actor_by_name:
            blocking(
                "behaviors",
                "exploration_behavior_actor_missing",
                "behaviors",
                behavior,
                f"行为主体「{actor_name or '未填'}」解析不到主体",
                field="actor",
            )
        if not object_name or object_name not in object_by_name:
            blocking(
                "behaviors",
                "exploration_behavior_object_missing",
                "behaviors",
                behavior,
                f"行为作用对象「{object_name or '未填'}」解析不到对象",
                field="object",
            )
        if not str(behavior.get("trigger") or "").strip():
            advisory("behaviors", "exploration_behavior_trigger_missing", "behaviors", behavior, "行为缺少触发条件")
        if not str(behavior.get("outcome") or "").strip():
            advisory("behaviors", "exploration_behavior_outcome_missing", "behaviors", behavior, "行为缺少结果描述")
        for index, constraint in enumerate(behavior["constraints"], 1):
            if gap := _criterion_gap(constraint):
                blocking(
                    "behaviors", "exploration_behavior_constraint_unresolved",
                    "behaviors", behavior, f"第 {index} 条执行约束不完整，{gap}",
                    field="constraints",
                )

    # 5 按每个行为实际绑定的属性独立检查，不将分类等普通枚举当作生命周期。
    used_states: dict[tuple[str, str], set[str]] = {}
    for behavior in behaviors:
        owner_obj = object_by_name.get(behavior["object"].strip())
        if owner_obj is None:
            continue
        try:
            bound_field = resolve_state_property(behavior, owner_obj["attributes"])
        except ValueError as exc:
            blocking(
                "lifecycles",
                "exploration_lifecycle_binding_invalid",
                "behaviors",
                behavior,
                f"行为「{behavior['name']}」作用于「{owner_obj['name']}」，{exc}",
                field="state_property",
                target=owner_obj,
            )
            continue
        if bound_field is None:
            continue
        used = used_states.setdefault((owner_obj["name"], bound_field["name"]), set())
        used.update(_strings([behavior["from_state"], behavior["to_state"]]))
    for obj in objects:
        for attribute in obj["attributes"]:
            referenced = used_states.get((obj["name"], attribute["name"]))
            if referenced is None:
                continue
            unreachable = [value for value in attribute["enum"] if value not in referenced]
            if unreachable:
                advisory(
                    "lifecycles",
                    "exploration_lifecycle_state_unreachable",
                    "objects",
                    obj,
                    f"「{attribute['name']}」的状态「{' / '.join(unreachable)}」未出现在任何迁移里",
                    field=f"attributes.{attribute['name']}.enum",
                )

    # 6 规则目标和表达式使用同一作用域。先收集全部计算属性，避免校验结果依赖声明顺序。
    computed: dict[str, set[str]] = {}
    event_names = {event["name"] for event in events}
    for rule in rules:
        prop = rule.get("computed_property")
        if rule["kind"] == "derivation" and prop:
            owner = rule["applies_to"].strip()
            properties = computed.setdefault(owner, set())
            if prop in properties:
                blocking(
                    "rules",
                    "exploration_rule_computed_property_duplicate",
                    "rules",
                    rule,
                    f"「{owner}.{prop}」重复绑定了派生规则",
                    field="computed_property",
                )
            properties.add(prop)
    for rule in rules:
        issue = _check_rule_binding(rule, object_by_name, behavior_by_name, event_names, computed)
        if issue:
            issues["rules"]["blocking"].append(issue)
        if not rule["error_message"].strip() and rule["kind"] in {"constraint", "validation"}:
            advisory("rules", "exploration_rule_error_message_missing", "rules", rule, "校验规则缺少错误提示语")

    # 7 事件可追溯
    for event in events:
        source = str(event.get("source") or "").strip()
        if not source:
            blocking("events", "exploration_event_source_missing", "events", event, "事件缺少来源", field="source")
        elif source not in {"behavior", "external", "time"} and source not in behavior_by_name:
            blocking(
                "events",
                "exploration_event_source_invalid",
                "events",
                event,
                f"事件来源「{source}」不是 behavior / external / time，也解析不到行为",
                field="source",
            )
        responses = event.get("response_actions") or []
        if len(responses) != len(set(responses)):
            blocking(
                "events",
                "exploration_event_response_duplicate",
                "events",
                event,
                "同一事件重复绑定了响应行为",
                field="response_actions",
            )
        for response in responses:
            if response not in behavior_by_name:
                blocking(
                    "events",
                    "exploration_event_response_missing",
                    "events",
                    event,
                    f"响应行为「{response}」没有定义",
                    field="response_actions",
                )
        if event.get("response_actions") is None and not _strings(event["consequences"]):
            advisory(
                "events", "exploration_event_consequences_missing", "events", event,
                "请明确后续响应，若仅监控请将响应行为设为空列表", field="response_actions",
            )
        if not _strings(event.get("payload")):
            advisory("events", "exploration_event_payload_missing", "events", event, "事件载荷为空")

    # 8 流程与场景共用分支端点、可达性和指标口径检查。旧文本不推断为可执行分支。
    for kind, paths, gate, prefix in (
        ("processes", processes, "processes", "exploration_process"),
        ("scenarios", scenarios, "coverage", "exploration_scenario"),
    ):
        for path in paths:
            for message in flow_issues(path, is_process=kind == "processes"):
                blocking(
                    gate, f"{prefix}_branch_invalid", kind, path, message, field="branches",
                )
            for metric in _dicts(path["metrics"]):
                formula = "".join(metric["formula"].split()).strip("()（）[]【】。.？?！!…—-")
                if not formula or _PLACEHOLDER.fullmatch(formula):
                    blocking(
                        gate, f"{prefix}_metric_formula_missing", kind, path,
                        f"度量「{metric['name']}」缺少计算口径，请填写实际统计方法", field="metrics",
                    )
                for name in metric["source_objects"]:
                    if name.strip() not in object_by_name:
                        blocking(
                            gate, f"{prefix}_metric_source_missing", kind, path,
                            f"度量「{metric['name']}」的来源对象「{name}」没有定义",
                            field="metrics",
                        )

    covered_objects: set[str] = set()
    covered_behaviors: set[str] = set()
    for process in processes:
        for field, label in (("goal", "业务目标"), ("expected_outcome", "预期结果")):
            if not (process.get(field) or "").strip():
                blocking(
                    "processes", f"exploration_process_{field}_missing", "processes", process,
                    f"流程缺少{label}", field=field,
                )
        steps = canvas_ops.ordered_steps(process)
        if len(steps) < 2:
            blocking(
                "processes", "exploration_process_steps_missing", "processes", process,
                "流程至少需要起点和终点两个步骤", field="steps",
            )
        seqs = [step["seq"] for step in steps if step["seq"] is not None]
        if len(seqs) != len(steps):
            blocking(
                "processes", "exploration_process_seq_missing", "processes", process,
                "流程步骤缺少序号", field="steps",
            )
        if len(seqs) != len(set(seqs)):
            blocking(
                "processes", "exploration_process_seq_duplicate", "processes", process,
                "流程步骤序号重复", field="steps",
            )
        if not process["metrics"]:
            advisory(
                "processes", "exploration_process_metrics_missing", "processes", process,
                "流程缺少度量", field="metrics",
            )
        if not any(branch["kind"] == "exception" for branch in process["branches"]):
            advisory(
                "processes", "exploration_process_exception_missing", "processes", process,
                "流程未标明异常分支，请核对异常处理方式", field="branches",
            )
        if steps and not any(step["behavior"].strip() for step in steps):
            advisory(
                "processes", "exploration_process_behavior_unbound", "processes", process,
                "流程没有绑定业务行为，请核对哪些步骤需要执行动作", field="steps",
            )
        for step in steps:
            actor = step["actor"].strip()
            action = step["behavior"].strip()
            if not step["name"].strip():
                blocking(
                    "processes", "exploration_process_step_blank", "processes", process,
                    f"第 {step['seq']} 步缺少名称", field="steps",
                )
            if actor and actor not in actor_by_name:
                blocking(
                    "processes", "exploration_process_actor_missing", "processes", process,
                    f"步骤「{step['name']}」引用的主体「{actor}」没有定义", field="steps",
                )
            if action:
                covered_behaviors.add(action)
                behavior = behavior_by_name.get(action)
                if not behavior:
                    blocking(
                        "coverage", "exploration_coverage_process_behavior_missing",
                        "processes", process,
                        f"流程步骤引用的行为「{action}」没有定义", field="steps",
                    )
                elif actor in actor_by_name and actor != behavior["actor"].strip():
                    blocking(
                        "processes", "exploration_process_actor_mismatch", "processes", process,
                        f"步骤「{step['name']}」的主体「{actor}」与行为「{action}」的执行主体不一致",
                        field="steps", target=behavior,
                    )
            if not _strings(step["inputs"]) or not _strings(step["outputs"]):
                advisory(
                    "processes", "exploration_process_step_io_missing", "processes", process,
                    f"步骤「{step['name']}」缺少输入或输出", field="steps",
                )
        for name in _strings(process["objects"]):
            covered_objects.add(name)
            if name not in object_by_name:
                blocking(
                    "coverage", "exploration_coverage_process_object_missing", "processes", process,
                    f"流程引用的对象「{name}」没有定义", field="objects",
                )

    # 9 疑问清零
    for question in questions:
        kind = "blocking" if str(question.get("kind")) == "blocking" else "advisory"
        status = str(question.get("status") or "open")
        if status == "resolved":
            issue = answered_question_issue(data, question)
            if issue:
                if issue["code"] == "exploration_question_target_unverified":
                    kind = "advisory"
                issues["questions"][kind].append(issue)
        if status != "open":
            continue
        issues["questions"][kind].append(
            {
                "code": "exploration_question_open",
                "kind": "question",
                "id": question.get("id"),
                "name": str(question.get("question") or "")[:80],
                "message": str(question.get("question") or ""),
                "field": None,
            }
        )

    # 10 场景验收。挂接场景可沿用父流程，独立路径须能逐项验收。
    for scenario in scenarios:
        reference = scenario["process_ref"].strip()
        parent = process_by_name.get(reference)
        if reference and parent is None:
            blocking(
                "coverage", "exploration_coverage_process_missing", "scenarios", scenario,
                f"场景引用的流程「{reference}」没有定义", field="process_ref",
            )
        steps = scenario["steps"]
        actions = _strings(scenario["behaviors"])
        participants = _strings(scenario["actors"])
        entities = _strings(scenario["objects"])
        covered_objects.update(entities)
        covered_behaviors.update(actions)
        # 已有的行为清单式场景可通过绑定的行为追溯主体和对象，缺少叙述时保留提示。
        checklist = bool(actions and not reference and not steps and not scenario["branches"])
        needs_references = bool(steps) or (not reference and not checklist)
        if not reference and not steps and not checklist:
            blocking(
                "coverage", "exploration_coverage_steps_missing", "scenarios", scenario,
                "请补充场景步骤、关联业务行为或挂接已有流程", field="steps",
            )
        if any(not step.strip() for step in steps):
            blocking(
                "coverage", "exploration_coverage_step_blank", "scenarios", scenario,
                "场景存在空白步骤", field="steps",
            )
        report = advisory if checklist else blocking
        if not scenario["goal"].strip():
            report(
                "coverage", "exploration_coverage_goal_missing", "scenarios", scenario,
                "场景缺少业务目标", field="goal",
            )
        inherited = parent and parent["steps"] and not steps and not scenario["branches"]
        if not scenario["expected_outcome"].strip() and not inherited:
            report(
                "coverage", "exploration_coverage_outcome_missing", "scenarios", scenario,
                "场景缺少预期结果", field="expected_outcome",
            )
        for field, names, lookup, label, code in (
            ("actors", participants, actor_by_name, "主体", "actor"),
            ("objects", entities, object_by_name, "对象", "object"),
            ("behaviors", actions, behavior_by_name, "行为", "behavior"),
        ):
            if needs_references and not names:
                blocking(
                    "coverage", f"exploration_coverage_{code}_required", "scenarios", scenario,
                    f"场景步骤缺少参与的{label}引用", field=field,
                )
            for name in names:
                if name not in lookup:
                    blocking(
                        "coverage", f"exploration_coverage_{code}_missing", "scenarios", scenario,
                        f"场景引用的{label}「{name}」没有定义", field=field,
                    )
        for name in actions:
            action = behavior_by_name.get(name)
            if not action:
                continue
            for field, key, refs, label in (
                ("actors", "actor", participants, "执行主体"),
                ("objects", "object", entities, "作用对象"),
            ):
                value = action[key].strip()
                if refs and value and value not in refs:
                    blocking(
                        "coverage", f"exploration_coverage_{key}_mismatch", "scenarios", scenario,
                        f"行为「{name}」的{label}「{value}」未列入场景", field=field, target=action,
                    )

    if scenarios or processes:
        for name in covered_behaviors:
            if name in behavior_by_name:
                covered_objects.add(behavior_by_name[name]["object"].strip())
        for kind, elements, covered, label in (
            ("objects", objects, covered_objects, "对象"),
            ("behaviors", behaviors, covered_behaviors, "行为"),
        ):
            for item in elements:
                if item["name"] not in covered:
                    advisory(
                        "coverage", f"exploration_coverage_{kind}_unused", kind, item,
                        f"{label}尚未被场景或流程覆盖",
                    )

    gates: list[dict[str, Any]] = []
    for key, label, stage in GATE_DEFINITIONS:
        blocking_issues = issues[key]["blocking"]
        advisory_issues = issues[key]["advisory"]
        gates.append(
            {
                "key": key,
                "label": label,
                "stage": stage,
                "blocking": blocking_issues,
                "advisory": advisory_issues,
                "passed": not blocking_issues,
            }
        )
    blocking_count = sum(len(gate["blocking"]) for gate in gates)
    advisory_count = sum(len(gate["advisory"]) for gate in gates)
    current = next((gate for gate in gates if gate["blocking"]), None)
    return {
        "gates": gates,
        "blocking_count": blocking_count,
        "advisory_count": advisory_count,
        "ready": blocking_count == 0,
        "current_gate": current["key"] if current else None,
        "current_label": current["label"] if current else None,
    }


def prompt_summary(readiness: Mapping[str, Any]) -> str:
    """保留元素定位和修复依据，限制每轮重复注入的诊断数量。"""
    if readiness.get("ready"):
        return "画布质量门已通过，可生成需求文档。草稿的执行能力仍需独立验收。"
    count = readiness.get("blocking_count", 0)
    lines = [f"画布仍有 {count} 项阻塞，暂不能生成需求文档与草稿。"]
    shown = 0
    for gate in readiness.get("gates") or []:
        for issue in gate["blocking"]:
            if shown >= 12:
                lines.append(f"其余 {count - shown} 项请查阅完整质量检查结果。")
                return "\n".join(lines)
            path = issue["kind"]
            if issue.get("id") is not None:
                path += f"[{issue['id']}]"
            if issue.get("field"):
                path += f".{issue['field']}"
            label = issue.get("name") or ""
            lines.append(f"- {gate['label']} {path} {label} {issue['message'][:320]}")
            shown += 1
    return "\n".join(lines)
