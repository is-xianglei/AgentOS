"""把业务画布确定性渲染成 Mermaid：同一份画布永远得到同一段代码。

不调用模型；只做选取、转义与拼接。图种类：
- er：对象、属性与关系
- flow：流程步骤与分支
- state：对象状态枚举与行为迁移
- sequence：场景 / 流程的参与者与步骤
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from ontology.errors import ontology_error
from ontology.exploration import canvas as canvas_ops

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


def _flow(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    process = _select(data["processes"], name, "业务流程")
    steps = process.get("steps") or []
    if not steps:
        raise ontology_error(
            "exploration_diagram_target_missing",
            f"流程「{_text(process.get('name'))}」还没有步骤，无法出图",
        )
    lines = ["flowchart TD"]
    actor_display = {
        _text(actor.get("name")): _display(actor) or _text(actor.get("name"))
        for actor in data["actors"]
    }
    key_to_node: dict[str, str] = {}
    for index, step in enumerate(steps, start=1):
        node = f"S{index}"
        title = f"{step.get('seq')}. {_text(step.get('name'))}" if step.get("seq") else _text(step.get("name"))
        actor = _text(step.get("actor"))
        detail = " · ".join(
            value
            for value in (actor_display.get(actor, actor), _text(step.get("behavior")))
            if value
        )
        lines.append(f'  {node}["{_label(title + (f"<br/>{detail}" if detail else ""))}"]')
        if step.get("name"):
            key_to_node[_text(step.get("name"))] = node
        if step.get("seq") is not None:
            key_to_node[str(step.get("seq"))] = node
    for index in range(len(steps) - 1):
        lines.append(f"  S{index + 1} --> S{index + 2}")
    for branch in process.get("branches") or []:
        source = key_to_node.get(_text(branch.get("from_step")))
        target = key_to_node.get(_text(branch.get("to_step")))
        if source is None or target is None:
            continue
        label = _text(branch.get("condition")) or _text(branch.get("kind"))
        if label:
            lines.append(f'  {source} -->|"{_label(label)}"| {target}')
        else:
            lines.append(f"  {source} --> {target}")
    return "\n".join(lines)


def _state(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    candidates = []
    for obj in data["objects"]:
        for attribute in obj.get("attributes") or []:
            if attribute.get("enum"):
                candidates.append(obj)
                break
    obj = _select(candidates, name, "带状态枚举的对象")
    status_attribute = next(
        (
            attribute
            for attribute in obj.get("attributes") or []
            if attribute.get("enum")
            and _text(attribute.get("name")) in {"status", "state"}
        ),
        None,
    ) or next(
        attribute for attribute in obj.get("attributes") or [] if attribute.get("enum")
    )
    values = [_text(value) for value in status_attribute.get("enum") or [] if _text(value)]
    if not values:
        raise ontology_error(
            "exploration_diagram_target_missing",
            f"对象「{_text(obj.get('name'))}」的状态枚举为空，无法出图",
        )
    state_ids = {value: f"s{index}" for index, value in enumerate(values, start=1)}
    lines = ["stateDiagram-v2"]
    lines.append(f'  state "{_label(_display(obj) or obj.get("name"))}" as Obj {{')
    lines.append(f"    [*] --> {state_ids[values[0]]}")
    for value in values:
        lines.append(f'    state "{_label(value)}" as {state_ids[value]}')
    transitions: set[tuple[str, str, str]] = set()
    for behavior in data["behaviors"]:
        if _text(behavior.get("object")) != _text(obj.get("name")):
            continue
        source = _text(behavior.get("from_state"))
        target = _text(behavior.get("to_state"))
        if source in state_ids and target in state_ids and source != target:
            transitions.add(
                (
                    source,
                    target,
                    _display(behavior) or _text(behavior.get("name")),
                )
            )
    for source, target, label in sorted(transitions):
        lines.append(f"    {state_ids[source]} --> {state_ids[target]} : {_label(label)}")
    lines.append("  }")
    return "\n".join(lines)


def _sequence(canvas: Mapping[str, Any], name: str | None) -> str:
    data = canvas_ops.normalize_canvas(canvas)
    scenarios = data["scenarios"]
    if scenarios:
        item = _select(scenarios, name, "业务场景")
        actors = [_text(actor) for actor in item.get("actors") or [] if _text(actor)]
        steps = [_text(step) for step in item.get("steps") or [] if _text(step)]
        title = _text(item.get("name"))
    else:
        item = _select(data["processes"], name, "业务流程")
        actors = []
        steps = []
        for step in item.get("steps") or []:
            actor = _text(step.get("actor"))
            if actor and actor not in actors:
                actors.append(actor)
            title_text = f"{step.get('seq')}. {_text(step.get('name'))}" if step.get("seq") else _text(step.get("name"))
            steps.append(title_text)
        title = _text(item.get("name"))
    lines = ["sequenceDiagram", "  autonumber"]
    actor_display = {
        _text(actor.get("name")): _display(actor) or _text(actor.get("name"))
        for actor in data["actors"]
    }
    participants = actors or ["参与方"]
    for index, actor in enumerate(participants, start=1):
        lines.append(f"  participant P{index} as {_label(actor_display.get(actor, actor))}")
    if not steps:
        lines.append(f"  Note over P1: {_label(title)}（还没有步骤）")
    for step in steps:
        lines.append(f"  Note over P1: {_label(step)}")
    return "\n".join(lines)


def render(canvas: Mapping[str, Any], kind: str, name: str | None = None) -> str:
    normalized = normalize_kind(kind)
    if normalized == "er":
        return _er(canvas)
    if normalized == "flow":
        return _flow(canvas, name)
    if normalized == "state":
        return _state(canvas, name)
    return _sequence(canvas, name)
