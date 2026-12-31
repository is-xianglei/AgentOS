"""把业务画布确定性渲染成 Mermaid：同一份画布永远得到同一段代码。

不调用模型；只做选取、转义与拼接。图种类：
- er：对象、属性与关系
- flow：流程或场景的步骤与分支
- state：对象状态枚举与行为迁移
- sequence：场景 / 流程的参与者与步骤
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from ontology.errors import ontology_error
from ontology.exploration import canvas as canvas_ops
from ontology.exploration.bindings import resolve_state_property
from ontology.exploration.flow_analysis import FlowEdge, analyze_flow

_KIND_ALIASES = {
    "er": "er",
    "erd": "er",
    "flow": "flow",
    "flowchart": "flow",
    "state": "state",
    "sequence": "sequence",
    "seq": "sequence",
}

_CARDINALITY = {
    "one-to-one": "||--||",
    "one-to-many": "||--o{",
    "many-to-one": "}o--||",
    "many-to-many": "}o--o{",
}


def normalize_kind(kind: str) -> str:
    value = _KIND_ALIASES.get(str(kind or "").strip().lower())
    if value is None:
        raise ontology_error(
            "exploration_diagram_kind_invalid",
            "图种类必须是 er / flow / state / sequence",
            {"kind": kind},
        )
    return value


def _text(value: Any) -> str:
    return " ".join(str(value or "").split())


def _label(value: Any) -> str:
    return _text(value).replace('"', "'").replace("\n", " ") or "—"


def _ident(value: Any, fallback: str) -> str:
    text = re.sub(r"[^0-9A-Za-z_]", "_", _text(value))
    text = re.sub(r"_+", "_", text).strip("_")
    if not text or text[0].isdigit():
        text = f"{fallback}_{text}" if text else fallback
    return text


def _display(item: Mapping[str, Any]) -> str:
    return _text(item.get("display_name") or item.get("name"))


def _select(
    items: Sequence[Mapping[str, Any]], name: str | None, what: str
) -> Mapping[str, Any]:
    if not items:
        raise ontology_error(
            "exploration_diagram_target_missing", f"画布还没有{what}，无法出图"
        )
    if name:
        wanted = _text(name)
        for item in items:
            if wanted in {_text(item.get("name")), _text(item.get("display_name"))}:
                return item
        raise ontology_error(
            "exploration_diagram_target_missing",
            f"找不到名为「{wanted}」的{what}",
            {"name": wanted, "available": [_text(item.get("name")) for item in items]},
        )
    if len(items) == 1:
        return items[0]
    raise ontology_error(
        "exploration_diagram_target_required",
        f"有多个{what}，请用 name 指定一个",
        {"available": [_text(item.get("name")) for item in items]},
    )


def _er(canvas: Mapping[str, Any]) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    objects = data["objects"]
    if not objects:
        raise ontology_error(
            "exploration_diagram_target_missing", "画布还没有对象，无法出 ER 图"
        )
    lines = ["erDiagram"]
    for obj in objects:
        lines.append(f'  "{_label(_display(obj) or obj.get("name"))}" {{')
        for index, attribute in enumerate(obj.get("attributes") or [], start=1):
            type_name = _ident(attribute.get("type_hint") or "string", "string")
            attr_name = f"attr_{index}"
            key = " PK" if _text(attribute.get("name")) == _text(obj.get("key_attribute")) else ""
            lines.append(
                f'    {type_name} {attr_name}{key} "{_label(attribute.get("name"))}"'
            )
        lines.append("  }")
    displays = {
        _text(obj.get("name")): _display(obj) or _text(obj.get("name")) for obj in objects
    }
    for obj in objects:
        for relation in obj.get("relations") or []:
            target = _text(relation.get("target"))
            if target not in displays:
                continue
            card = _CARDINALITY.get(str(relation.get("cardinality")), "||--o{")
            label = relation.get("display_name") or relation.get("name") or "关联"
            lines.append(
                f'  "{_label(_display(obj) or obj.get("name"))}" {card} '
                f'"{_label(displays[target])}" : "{_label(label)}"'
            )
    return "\n".join(lines)


def _select_path(
    data: Mapping[str, Any], name: str | None, *, prefer_process: bool
) -> tuple[Mapping[str, Any], bool]:
    """指定名称时跨流程、场景定位。省略时保持流程图优先流程、时序图优先场景。"""
    processes = data["processes"]
    scenarios = data["scenarios"]
    if not name:
        if processes and (prefer_process or not scenarios):
            return _select(processes, name, "业务流程"), True
        return _select(scenarios, name, "业务场景"), False

    wanted = _text(name)
    matches = []
    for items, is_process in ((processes, True), (scenarios, False)):
        for item in items:
            if wanted in {_text(item["name"]), _display(item)}:
                matches.append((item, is_process))
    if len(matches) > 1:
        raise ontology_error(
            "exploration_diagram_target_required",
            f"「{wanted}」匹配到多个流程或场景，请指定唯一的名称",
        )
    if not matches:
        raise ontology_error(
            "exploration_diagram_target_missing", f"找不到名为「{wanted}」的流程或场景"
        )
    return matches[0]


def _diagram_path(
    data: Mapping[str, Any], name: str | None, *, flow: bool
) -> tuple[Mapping[str, Any], bool, list[FlowEdge]]:
    path, is_process = _select_path(data, name, prefer_process=flow)
    if not is_process:
        reference = path["process_ref"].strip()
        # 旧文本分支没有明确起点与去向，禁止把场景自己的分支静默替换成流程主路径。
        if (flow or (reference and not path["steps"])) and any(
            isinstance(branch, str) for branch in path["branches"]
        ):
            raise ontology_error(
                "exploration_diagram_target_missing",
                "场景存在未指定步骤的文本分支，请补齐分支起止步骤和条件后再出图",
            )
        if reference and not path["steps"] and not path["branches"]:
            process = next((p for p in data["processes"] if p["name"] == reference), None)
            if process is None:
                raise ontology_error(
                    "exploration_diagram_target_missing",
                    f"场景「{_display(path)}」引用的流程「{reference}」不存在",
                )
            # 主路径沿用流程的步骤、分支与行为绑定。场景可有自己的目标和验收口径。
            path = {
                **process,
                "goal": path.get("goal") or process.get("goal"),
                "expected_outcome": path.get("expected_outcome") or process.get("expected_outcome"),
            }
            is_process = True
    edges, issues = analyze_flow(path, is_process=is_process)
    if issues:
        raise ontology_error(
            "exploration_diagram_target_missing",
            f"「{_display(path)}」分支检查未通过：" + "；".join(issues[:8]),
        )
    return path, is_process, edges


def _flow(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    path, is_process, edges = _diagram_path(data, name, flow=True)
    if is_process:
        steps = canvas_ops.ordered_steps(path)
    else:
        steps = [{"seq": index, "name": step} for index, step in enumerate(path["steps"], 1)]
    if not steps:
        raise ontology_error(
            "exploration_diagram_target_missing",
            f"「{_display(path)}」还没有步骤，无法出图",
        )
    lines = ["flowchart TD"]
    start = " · ".join(value for value in (path.get("goal"), path.get("trigger")) if value)
    if start:
        lines.append(f'  S0(["{_label(start)}"])')
        lines.append("  S0 --> S1")
    actor_display = {
        _text(actor.get("name")): _display(actor) or _text(actor.get("name"))
        for actor in data["actors"]
    }
    behavior_display = {item["name"]: _display(item) for item in data["behaviors"]}
    decisions = {edge.source for edge in edges if edge.condition}
    for index, step in enumerate(steps, start=1):
        node = f"S{index}"
        title = _text(step.get("name"))
        if step.get("seq"):
            title = f"{step['seq']}. {title}"
        actor = _text(step.get("actor"))
        behavior = _text(step.get("behavior"))
        detail = " · ".join(
            value
            for value in (actor_display.get(actor, actor), behavior_display.get(behavior, behavior))
            if value
        )
        label = _label(f"{title}<br/>{detail}" if detail else title)
        if index in decisions:
            lines.append(f'  {node}{{"{label}"}}')
        else:
            lines.append(f'  {node}["{label}"]')
    lines.append(f'  SE(["{_label(path.get("expected_outcome") or "结束")}"])')
    for edge in edges:
        target = "SE" if edge.target is None else f"S{edge.target}"
        if not edge.condition:
            lines.append(f"  S{edge.source} --> {target}")
            continue
        label = edge.condition
        if edge.kind and edge.kind != "normal":
            branch_kind = "异常" if edge.kind == "exception" else edge.kind
            label = f"{branch_kind} · {label}"
        lines.append(f'  S{edge.source} -->|"{_label(label)}"| {target}')
    return "\n".join(lines)


def _state(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    related = {
        behavior["object"].strip()
        for behavior in data["behaviors"]
        if behavior["from_state"].strip()
        or behavior["to_state"].strip()
        or behavior.get("state_property")
    }
    candidates = [obj for obj in data["objects"] if obj["name"] in related]
    obj = _select(candidates, name, "已声明状态迁移或状态属性的对象")
    properties: dict[str, dict[str, Any]] = {}
    transitions: dict[str, set[tuple[str, str, str]]] = {}
    for behavior in data["behaviors"]:
        if behavior["object"].strip() != obj["name"]:
            continue
        try:
            attribute = resolve_state_property(behavior, obj["attributes"])
        except ValueError as exc:
            details = {"behavior": behavior["name"], "object": obj["name"]}
            raise ontology_error(
                "exploration_diagram_target_missing",
                f"无法定位行为「{behavior['name']}」的状态属性，{exc}",
                details,
            ) from exc
        if attribute is None:
            continue
        field = attribute["name"]
        properties[field] = attribute
        source = behavior["from_state"].strip()
        target = behavior["to_state"].strip()
        if source and target:
            transitions.setdefault(field, set()).add((source, target, _display(behavior)))

    # 只显示已声明的迁移，不从枚举顺序推断初态。独立的属性分组且不共用节点。
    lines = ["stateDiagram-v2"]
    for index, field in enumerate(sorted(properties), start=1):
        attribute = properties[field]
        label = f"{_display(obj)} · {_display(attribute)}（{field}）"
        lines.append(f'  state "{_label(label)}" as Obj{index} {{')
        state_ids = {}
        for step, value in enumerate(attribute["enum"], start=1):
            state_ids[value] = f"s{index}_{step}"
            lines.append(f'    state "{_label(value)}" as {state_ids[value]}')
        for source, target, title in sorted(transitions.get(field, set())):
            lines.append(f"    {state_ids[source]} --> {state_ids[target]} : {_label(title)}")
        lines.append("  }")
    return "\n".join(lines)


def _sequence(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    path, is_process, edges = _diagram_path(data, name, flow=False)
    if is_process:
        steps = canvas_ops.ordered_steps(path)
        labels = [str(step.get("seq") or step["name"]) for step in steps]
    else:
        # 场景步骤是叙述，不能将其与行为按数组下标强行配对。
        steps = [{"name": action, "behavior": action} for action in path["behaviors"]]
        if not steps:
            steps = [{"name": text} for text in path["steps"]]
        labels = [str(index) for index in range(1, len(path["steps"]) + 1)]

    actors = {actor["name"]: _display(actor) for actor in data["actors"]}
    objects = {obj["name"]: _display(obj) for obj in data["objects"]}
    behaviors = {behavior["name"]: behavior for behavior in data["behaviors"]}
    lines = ["sequenceDiagram", "  autonumber"]
    participants: dict[tuple[str, str], str] = {}

    def participant(kind: str, key: str, label: str) -> str:
        # 同名主体和对象也有不同的业务角色，显示名不能作为 Mermaid 节点标识。
        identity = (kind, key)
        if identity not in participants:
            node = f"P{len(participants) + 1}"
            participants[identity] = node
            lines.append(f"  participant {node} as {_label(label)}")
        return participants[identity]

    for name in path.get("actors") or []:
        participant("actors", name, actors.get(name, name))
    body = []
    for step in steps:
        action = behaviors.get(_text(step.get("behavior")), {})
        owner = _text(action.get("actor"))
        actor = _text(step.get("actor")) or owner
        target = _text(action.get("object"))
        sender = participant("actors", actor, actors.get(actor, actor)) if actor else "P1"
        title = _text(step["name"])
        if step.get("seq"):
            title = f"{step['seq']}. {title}"
        if actor not in actors or target not in objects or (owner and actor != owner):
            body.append(f"  Note over {sender}: {_label(title)}")
            continue
        recipient = participant("objects", target, objects[target])
        label = _display(action)
        if is_process and title != label:
            label = f"{title} · {label}"
        if action.get("trigger"):
            label += f"（{action['trigger']}）"
        body.append(f"  {sender}->>{recipient}: {_label(label)}")
        if action.get("outcome"):
            body.append(f"  {recipient}-->>{sender}: {_label(action['outcome'])}")

    if not participants:
        lines.append("  participant P1 as 参与方")
    if not body:
        body.append(f"  Note over P1: {_label(_display(path))}（还没有步骤）")
    for edge in edges:
        if edge.condition:
            source = labels[edge.source - 1]
            target = "结束" if edge.target is None else f"步骤 {labels[edge.target - 1]}"
            body.append(f"  Note over P1: 步骤 {source} · {_label(edge.condition)} → {target}")
    # 分号是 Mermaid 时序图的语句分隔符，业务结果中的分号只作标点。
    return "\n".join(line.replace(";", "；") for line in [*lines, *body])


def render(canvas: Mapping[str, Any], kind: str, name: str | None = None) -> str:
    normalized = normalize_kind(kind)
    if normalized == "er":
        return _er(canvas)
    if normalized == "flow":
        return _flow(canvas, name)
    if normalized == "state":
        return _state(canvas, name)
    return _sequence(canvas, name)
