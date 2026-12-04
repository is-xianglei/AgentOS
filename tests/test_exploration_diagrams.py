"""Mermaid 确定性渲染测试：ER / 流程 / 状态机 / 时序。"""

from __future__ import annotations

import pytest

from core.errors import AgentException
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import diagrams as diagram_ops


def _canvas() -> dict:
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "display_name": "订单",
                "key_attribute": "order_no",
                "attributes": [
                    {"name": "order_no", "type_hint": "string"},
                    {
                        "name": "status",
                        "type_hint": "string",
                        "enum": ["created", "paid", "shipped"],
                    },
                ],
                "relations": [
                    {"target": "customer", "name": "下单客户", "cardinality": "many-to-one"}
                ],
            },
            {
                "name": "customer",
                "display_name": "客户",
                "key_attribute": "customer_id",
                "attributes": [{"name": "customer_id", "type_hint": "string"}],
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "actors",
        [{"name": "clerk", "display_name": "销售员"}],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "behaviors",
        [
            {
                "name": "pay_order",
                "display_name": "支付订单",
                "actor": "clerk",
                "object": "order",
                "from_state": "created",
                "to_state": "paid",
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "processes",
        [
            {
                "name": "fulfillment",
                "display_name": "履约",
                "steps": [
                    {
                        "seq": 1,
                        "name": "创建订单",
                        "actor": "clerk",
                        "behavior": "create_order",
                    },
                    {
                        "seq": 2,
                        "name": "支付订单",
                        "actor": "clerk",
                        "behavior": "pay_order",
                    },
                ],
                "branches": [
                    {
                        "from_step": 2,
                        "to_step": 1,
                        "condition": "支付失败",
                    }
                ],
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "scenarios",
        [
            {
                "name": "pay_flow",
                "display_name": "支付场景",
                "actors": ["clerk"],
                "steps": ["创建订单", "支付订单"],
            }
        ],
    )
    return canvas


def test_er_diagram_is_deterministic_and_contains_relations():
    canvas = _canvas()
    first = diagram_ops.render(canvas, "er")
    assert first == diagram_ops.render(canvas, "er")
    assert first.startswith("erDiagram")
    assert '"订单" {' in first
    assert "string attr_1 PK" in first
    assert '"订单" }o--|| "客户" : "下单客户"' in first


def test_flow_diagram_uses_selected_process_and_branches():
    code = diagram_ops.render(_canvas(), "flow", "履约")
    assert code.startswith("flowchart TD")
    assert 'S1["1. 创建订单<br/>销售员 · create_order"]' in code
    assert "S1 --> S2" in code
    assert 'S2 -->|"支付失败"| S1' in code


def test_flow_requires_name_when_multiple_processes():
    canvas = canvas_ops.merge_elements(
        _canvas(), "processes", [{"name": "refund", "display_name": "退款", "steps": []}]
    )
    with pytest.raises(AgentException) as exc:
        diagram_ops.render(canvas, "flow")
    assert exc.value.code == "exploration_diagram_target_required"


def test_state_diagram_renders_enum_and_transitions():
    code = diagram_ops.render(_canvas(), "state", "订单")
    assert code.startswith("stateDiagram-v2")
    assert 'state "订单" as Obj {' in code
    assert 'state "创建" as s1' not in code
    assert 'state "created" as s1' in code
    assert "s1 --> s2 : 支付订单" in code


def test_sequence_diagram_uses_scenario_actors_and_steps():
    code = diagram_ops.render(_canvas(), "sequence", "支付场景")
    assert code.startswith("sequenceDiagram")
    assert "participant P1 as 销售员" in code
    assert "Note over P1: 创建订单" in code


def test_unknown_kind_is_rejected():
    with pytest.raises(AgentException) as exc:
        diagram_ops.render(_canvas(), "mindmap")
    assert exc.value.code == "exploration_diagram_kind_invalid"


def test_missing_target_is_rejected():
    with pytest.raises(AgentException) as exc:
        diagram_ops.render(canvas_ops.empty_canvas(), "flow")
    assert exc.value.code == "exploration_diagram_target_missing"
