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

GATE_DEFINITIONS: tuple[tuple[str, str, int], ...] = (
    ("scope", "业务边界", 0),
    ("objects", "对象齐备", 1),
    ("relations", "关系闭合", 2),
    ("behaviors", "行为落位", 3),
    ("lifecycles", "状态闭环", 3),
    ("rules", "规则定量", 4),
    ("events", "事件可追溯", 4),
    ("processes", "流程编排", 5),
    ("questions", "疑问清零", 6),
    ("coverage", "场景验收", 7),
)

# 规则陈述里出现数字或比较词，才算可形式化；否则视为模糊表述。
_QUANTIFIED = re.compile(
    r"\d|[<>]=?|不等于|大于|小于|超过|不超过|至少|至多|不低于|不高于|以内|以上|以下|等于"
)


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

    # 1 业务边界
    if not actors:
        blocking("scope", "exploration_scope_missing_actor", "actors", None, "至少需要一个业务主体")
    if not processes and not scenarios:
        blocking("scope", "exploration_scope_missing_flow", "scope", None, "至少需要一个业务流程或业务场景")
    for scenario in scenarios:
        if len(str(scenario.get("goal") or "").strip()) < 4:
            advisory(
                "scope",
                "exploration_scope_goal_short",
                "scenarios",
                scenario,
                "业务场景缺少明确的业务目标",
                field="goal",
            )

    # 2 对象齐备
    data_actors = [actor for actor in actors if actor.get("kind") in {"person", "org"}]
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
        actor = str(behavior.get("actor") or "").strip()
        object_name = str(behavior.get("object") or "").strip()
        if not actor or actor not in actor_by_name:
            blocking(
                "behaviors",
                "exploration_behavior_actor_missing",
                "behaviors",
                behavior,
                f"行为主体「{actor or '未填'}」解析不到主体",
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

    # 5 状态闭环
    for obj in objects:
        attributes = _dicts(obj.get("attributes"))
        status_attribute = next(
            (
                attribute
                for attribute in attributes
                if attribute.get("enum") and str(attribute.get("name")) in {"status", "state"}
            ),
            None,
        ) or next((attribute for attribute in attributes if attribute.get("enum")), None)
        if status_attribute is None:
            continue
        values = _strings(status_attribute.get("enum"))
        if not values:
            continue
        transitions: list[tuple[str, str]] = []
        for behavior in behaviors:
            if str(behavior.get("object") or "").strip() != str(obj.get("name")):
                continue
            from_state = str(behavior.get("from_state") or "").strip()
            to_state = str(behavior.get("to_state") or "").strip()
            if not from_state and not to_state:
                continue
            for state in (from_state, to_state):
                if state and state not in values:
                    blocking(
                        "lifecycles",
                        "exploration_lifecycle_state_unknown",
                        "objects",
                        obj,
                        f"行为「{behavior.get('name')}」引用了不在枚举里的状态「{state}」",
                        field="attributes",
                    )
            transitions.append((from_state, to_state))
        if not transitions:
            advisory(
                "lifecycles",
                "exploration_lifecycle_transitions_missing",
                "objects",
                obj,
                "对象有状态枚举，但行为没有声明状态迁移",
                field="attributes",
            )
            continue
        used = {state for pair in transitions for state in pair if state}
        unreachable = [value for value in values if value not in used]
        if unreachable:
            advisory(
                "lifecycles",
                "exploration_lifecycle_state_unreachable",
                "objects",
                obj,
                f"状态「{' / '.join(unreachable)}」没有出现在任何迁移里",
                field="attributes",
            )

    # 6 规则定量
    for rule in rules:
        statement = str(rule.get("statement") or "").strip()
        if not statement:
            blocking("rules", "exploration_rule_statement_missing", "rules", rule, "规则缺少陈述", field="statement")
        elif not _QUANTIFIED.search(statement):
            blocking(
                "rules",
                "exploration_rule_not_quantified",
                "rules",
                rule,
                "规则陈述里没有具体数字或可形式化的比较条件",
                field="statement",
            )
        applies_to = str(rule.get("applies_to") or "").strip()
        if applies_to and applies_to not in object_by_name and applies_to not in behavior_by_name:
            blocking(
                "rules",
                "exploration_rule_target_missing",
                "rules",
                rule,
                f"规则作用对象「{applies_to}」解析不到对象或行为",
                field="applies_to",
            )
        if not str(rule.get("error_message") or "").strip() and rule.get("kind") in {"constraint", "validation"}:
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
        if not _strings(event.get("payload")):
            advisory("events", "exploration_event_payload_missing", "events", event, "事件载荷为空")

    # 8 流程编排
    for process in processes:
        steps = _dicts(process.get("steps"))
        if not steps:
            blocking("processes", "exploration_process_steps_missing", "processes", process, "流程没有步骤")
        seqs = [step.get("seq") for step in steps]
        if any(seq is None for seq in seqs):
            blocking("processes", "exploration_process_seq_missing", "processes", process, "流程步骤缺少序号", field="steps")
        valid_seqs = [seq for seq in seqs if seq is not None]
        if len(valid_seqs) != len(set(valid_seqs)):
            blocking("processes", "exploration_process_seq_duplicate", "processes", process, "流程步骤序号重复", field="steps")
        step_keys: set[Any] = set(valid_seqs) | {str(step.get("name") or "") for step in steps}
        for branch in _dicts(process.get("branches")):
            for field in ("from_step", "to_step"):
                value = branch.get(field)
                if value is None or value == "" or value not in step_keys:
                    blocking(
                        "processes",
                        "exploration_process_branch_endpoint_missing",
                        "processes",
                        process,
                        f"流程分支的 {field} 指向不存在的步骤",
                        field="branches",
                    )
        metrics = _dicts(process.get("metrics"))
        if not metrics:
            advisory("processes", "exploration_process_metrics_missing", "processes", process, "流程缺少度量")
        for metric in metrics:
            if not str(metric.get("formula") or "").strip():
                blocking(
                    "processes",
                    "exploration_process_metric_formula_missing",
                    "processes",
                    process,
                    f"度量「{metric.get('name')}」缺少计算口径",
                    field="metrics",
                )
        for step in steps:
            if not _strings(step.get("inputs")) or not _strings(step.get("outputs")):
                advisory(
                    "processes",
                    "exploration_process_step_io_missing",
                    "processes",
                    process,
                    f"步骤「{step.get('name')}」缺少输入或输出",
                    field="steps",
                )

    # 9 疑问清零
    for question in questions:
        kind = "blocking" if str(question.get("kind")) == "blocking" else "advisory"
        status = str(question.get("status") or "open")
        if status == "resolved" and kind == "blocking":
            issue = answered_question_issue(data, question)
            if issue:
                issues["questions"]["blocking"].append(issue)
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

    # 10 场景验收
    for scenario in scenarios:
        for name in _strings(scenario.get("objects")):
            if name not in object_by_name:
                blocking(
                    "coverage",
                    "exploration_coverage_object_missing",
                    "scenarios",
                    scenario,
                    f"场景引用的对象「{name}」没有定义",
                    field="objects",
                )
        for name in _strings(scenario.get("behaviors")):
            if name not in behavior_by_name:
                blocking(
                    "coverage",
                    "exploration_coverage_behavior_missing",
                    "scenarios",
                    scenario,
                    f"场景引用的行为「{name}」没有定义",
                    field="behaviors",
                )
        for name in _strings(scenario.get("actors")):
            if name not in actor_by_name:
                advisory(
                    "coverage",
                    "exploration_coverage_actor_missing",
                    "scenarios",
                    scenario,
                    f"场景引用的主体「{name}」没有定义",
                    field="actors",
                )
        if not str(scenario.get("expected_outcome") or "").strip():
            advisory("coverage", "exploration_coverage_outcome_missing", "scenarios", scenario, "场景缺少预期结果")
    for process in processes:
        for name in _strings(process.get("objects")):
            if name not in object_by_name:
                blocking(
                    "coverage",
                    "exploration_coverage_process_object_missing",
                    "processes",
                    process,
                    f"流程引用的对象「{name}」没有定义",
                    field="objects",
                )
        for step in _dicts(process.get("steps")):
            behavior_name = str(step.get("behavior") or "").strip()
            if behavior_name and behavior_name not in behavior_by_name:
                blocking(
                    "coverage",
                    "exploration_coverage_process_behavior_missing",
                    "processes",
                    process,
                    f"流程步骤引用的行为「{behavior_name}」没有定义",
                    field="steps",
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
    """系统提示里的质量门摘要：只列第一道未过的门与几项代表性问题。"""
    if readiness.get("ready"):
        return "质量门：全部通过，可以生成需求文档与草稿。"
    failing = [gate for gate in readiness.get("gates") or [] if gate.get("blocking")]
    lines = [f"质量门：还有 {readiness.get('blocking_count', 0)} 项阻塞，暂不能生成需求文档与草稿。"]
    for gate in failing[:5]:
        first = gate["blocking"][0]["message"]
        lines.append(f"- {gate['label']}：{first}")
    return "\n".join(lines)
