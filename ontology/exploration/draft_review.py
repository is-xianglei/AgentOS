"""从编译产物和需求来源核算覆盖率，不以模型自述或创建条数代替执行检查。"""

from typing import Any

from ontology.exploration.canvas import ordered_steps
from ontology.exploration.draft_dependencies import missing_calculations
from ontology.expression import ExpressionReferenceError
from ontology.sentinels import action_rule_error


def issue(
    section: str,
    group: str,
    name: str,
    message: str,
    *,
    code: str = "invalid_configuration",
    cause: BaseException | None = None,
    dependencies: list[str] | None = None,
    expression: Any = None,
) -> dict[str, Any]:
    """保留失败位置及依赖，用同一份信息驱动修复和工具回执。"""
    item: dict[str, Any] = {
        "section": section,
        "source_kind": group,
        "name": name,
        "code": "dependency_failed" if dependencies else code,
        "message": message,
        "depends_on": dependencies or [],
    }
    if expression is not None:
        item["expression"] = expression if isinstance(expression, str) else expression.model_dump()
    while cause is not None:
        if isinstance(cause, ExpressionReferenceError):
            item.update(
                code=cause.code,
                path=cause.path,
                position=cause.position,
                candidates=list(cause.candidates),
            )
            break
        cause = cause.__cause__
    return item


def _path_coverage(
    data: dict[str, Any],
    object_types: list[dict[str, Any]],
    actions: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """按画布来源检查流程与场景的对象、可执行动作。纯线下路径没有可核对项。"""
    object_ids = set()
    for obj in object_types:
        source = obj["source"]
        if source["canvas_kind"] == "objects":
            object_ids.add(source["canvas_id"])
    action_ids = set()
    for action in actions.values():
        source = action["source"]
        if source["canvas_kind"] == "behaviors":
            action_ids.add(source["canvas_id"])
    objects = {obj["name"] for obj in data["objects"] if obj["id"] in object_ids}
    behaviors = {item["name"] for item in data["behaviors"] if item["id"] in action_ids}
    targets = {item["name"]: item["object"].strip() for item in data["behaviors"]}
    processes = {item["name"]: item for item in data["processes"]}
    total = 0
    gaps = []
    for kind in ("processes", "scenarios"):
        for path in data[kind]:
            process = path
            sources = [path]
            if kind == "scenarios":
                process = None
                if not path["steps"] and not path["branches"]:
                    process = processes.get(path["process_ref"].strip())
                    if process:
                        sources.append(process)

            names = [name.strip() for name in path.get("behaviors", [])]
            if process:
                names.extend(step["behavior"].strip() for step in ordered_steps(process))
            required_actions = list(dict.fromkeys(name for name in names if name))
            references = []
            for source in sources:
                references.extend(source["objects"])
                for metric in source["metrics"]:
                    if isinstance(metric, dict):
                        references.extend(metric["source_objects"])
            references.extend(targets[name] for name in required_actions if name in targets)
            object_names = (name.strip() for name in references if name.strip())
            required_objects = list(dict.fromkeys(object_names))
            if not required_objects and not required_actions:
                continue
            total += 1
            missing_objects = [name for name in required_objects if name not in objects]
            missing_behaviors = [name for name in required_actions if name not in behaviors]
            if missing_objects or missing_behaviors:
                gap = {
                    "kind": kind,
                    "name": path["name"],
                    "display_name": path["display_name"] or path["name"],
                    "missing_objects": missing_objects,
                    "missing_behaviors": missing_behaviors,
                }
                gaps.append(gap)
    return {"total": total, "passed": total - len(gaps), "gaps": gaps}


def coverage(
    data: dict[str, Any],
    result: dict[str, Any],
    monitor_sources: dict[tuple[str, str], dict[str, Any]],
    shared_rules: set[str],
) -> dict[str, Any]:
    """按来源逐项比对。编译检查只覆盖已声明的业务约束，不能代替实例试跑。"""
    snapshot = result["snapshot"]
    counts = {key: len(value) for key, value in snapshot.items()}
    counts["properties"] = sum(len(obj["properties"]) for obj in snapshot["object_types"])
    counts["action_rules"] = sum(len(a["rules"]) for a in snapshot["actions"])
    counts["responses"] = sum(len(s["action_ids"]) for s in snapshot["sentinels"])
    functions = {fn["source"]["canvas_id"]: fn for fn in snapshot["functions"]}
    actions = {a["id"]: a for a in snapshot["actions"] if not action_rule_error(a)}
    validations = {"total": 0, "passed": 0}
    total = sum(rule["kind"] == "derivation" for rule in data["rules"])
    calculations = {"total": total, "passed": total - len(missing_calculations(data, snapshot))}
    for rule in data["rules"]:
        fn = functions.get(rule["id"])
        if rule["kind"] in ("constraint", "validation"):
            validations["total"] += 1
            if not fn:
                continue
            action = actions.get(fn.get("target_action_id"))
            if action is None:
                continue
            if action.get("validation_function_id") == fn["id"] or any(
                check["type"] == "validation" and check["name"] == rule["name"]
                and check["config"]["condition"] == fn["body"] for check in action["rules"]
            ):
                validations["passed"] += 1

    monitors = {
        (s["source"]["canvas_kind"], s["source"]["canvas_id"]): s
        for s in snapshot["sentinels"]
    }
    expected_monitors = len(monitor_sources) - len(shared_rules)
    responses = {"total": 0, "passed": 0}
    for (group, name), source in monitor_sources.items():
        if group == "rules" and name in shared_rules:
            continue
        sentinel = monitors.get((group, source["id"]))
        required = source.get("response_actions")
        if required is not None:
            responses["total"] += len(required)
            if sentinel:
                responses["passed"] += len(sentinel["action_ids"])
        elif source.get("consequences"):
            # 老画布只有自然语言后续，最多证明每个事件至少配置一条响应。
            responses["total"] += 1
            if sentinel and sentinel["action_ids"]:
                responses["passed"] += 1
    checks = {
        "actions": {"total": len(data["behaviors"]), "passed": len(actions)},
        "validations": validations,
        "calculations": calculations,
        "monitors": {"total": expected_monitors, "passed": len(monitors)},
        "responses": responses,
        "paths": _path_coverage(data, snapshot["object_types"], actions),
    }
    complete = all(part["passed"] == part["total"] for part in checks.values())
    return {
        **checks,
        "counts": counts,
        "compile_ready": complete and not result["diagnostics"],
        "trial_verified": False,
    }
