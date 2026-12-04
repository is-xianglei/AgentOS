"""十道质量门与 readiness 摘要的纯函数测试。"""

from __future__ import annotations

from typing import Any

from ontology.exploration import canvas as canvas_ops
from ontology.exploration import gates as gate_ops


def _canvas() -> dict[str, Any]:
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "display_name": "订单",
                "description": "客户下单产生的履约单",
                "key_attribute": "order_no",
                "attributes": [
                    {"name": "order_no", "type_hint": "string", "required": True},
                    {"name": "amount", "type_hint": "decimal"},
                    {
                        "name": "status",
                        "type_hint": "string",
                        "enum": ["created", "paid", "shipped"],
                    },
                ],
                "relations": [
                    {
                        "target": "customer",
                        "name": "下单客户",
                        "cardinality": "many-to-one",
                    }
                ],
            },
            {
                "name": "customer",
                "display_name": "客户",
                "description": "下订单的个人或组织",
                "key_attribute": "customer_id",
                "attributes": [
                    {"name": "customer_id", "type_hint": "string", "required": True},
                    {"name": "name", "type_hint": "string"},
                ],
                "relations": [
                    {
                        "target": "order",
                        "name": "历史订单",
                        "cardinality": "one-to-many",
                    }
                ],
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "actors",
        [
            {
                "name": "clerk",
                "display_name": "销售员",
                "kind": "role",
                "responsibilities": ["创建订单", "跟进付款"],
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "behaviors",
        [
            {
                "name": "create_order",
                "display_name": "创建订单",
                "actor": "clerk",
                "object": "order",
                "trigger": "客户提交购买意向",
                "outcome": "生成待支付订单",
                "from_state": "",
                "to_state": "created",
            },
            {
                "name": "pay_order",
                "display_name": "支付订单",
                "actor": "clerk",
                "object": "order",
                "trigger": "收到客户付款",
                "outcome": "订单变为已支付",
                "from_state": "created",
                "to_state": "paid",
            },
            {
                "name": "ship_order",
                "display_name": "发货",
                "actor": "clerk",
                "object": "order",
                "trigger": "仓库完成拣货",
                "outcome": "订单变为已发货",
                "from_state": "paid",
                "to_state": "shipped",
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "rules",
        [
            {
                "name": "amount_positive",
                "display_name": "金额必须为正",
                "kind": "validation",
                "applies_to": "order",
                "statement": "订单金额必须大于 0",
                "error_message": "订单金额必须大于 0",
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "events",
        [
            {
                "name": "order_created",
                "display_name": "订单已创建",
                "source": "behavior",
                "payload": ["order_no", "amount"],
                "consequences": ["通知客户"],
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "scenarios",
        [
            {
                "name": "pay_flow",
                "display_name": "完成订单支付",
                "goal": "客户完成订单支付并进入发货",
                "actors": ["clerk"],
                "objects": ["order"],
                "behaviors": ["create_order", "pay_order"],
                "steps": ["创建订单", "完成支付"],
                "expected_outcome": "订单状态变为已支付",
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "processes",
        [
            {
                "name": "order_fulfillment",
                "display_name": "订单履约",
                "objects": ["order"],
                "steps": [
                    {
                        "seq": 1,
                        "name": "创建订单",
                        "actor": "clerk",
                        "behavior": "create_order",
                        "inputs": ["客户信息"],
                        "outputs": ["订单号"],
                    },
                    {
                        "seq": 2,
                        "name": "完成支付",
                        "actor": "clerk",
                        "behavior": "pay_order",
                        "inputs": ["订单号"],
                        "outputs": ["支付流水"],
                    },
                ],
                "metrics": [
                    {
                        "name": "支付成功率",
                        "formula": "已支付订单数 / 总订单数",
                        "source_objects": ["order"],
                    }
                ],
            }
        ],
    )
    return canvas


def _gate(readiness: dict[str, Any], key: str) -> dict[str, Any]:
    return next(gate for gate in readiness["gates"] if gate["key"] == key)


def _codes(gate: dict[str, Any]) -> set[str]:
    return {issue["code"] for issue in gate["blocking"]}


def test_complete_canvas_passes_every_gate():
    readiness = gate_ops.evaluate_gates(_canvas())
    assert readiness["ready"] is True
    assert readiness["blocking_count"] == 0
    assert readiness["current_gate"] is None
    assert len(readiness["gates"]) == 10
    assert all(gate["passed"] for gate in readiness["gates"])


def test_scope_requires_actor_and_flow():
    readiness = gate_ops.evaluate_gates(canvas_ops.empty_canvas())
    assert readiness["ready"] is False
    assert "exploration_scope_missing_actor" in _codes(_gate(readiness, "scope"))
    assert "exploration_scope_missing_flow" in _codes(_gate(readiness, "scope"))
    assert readiness["current_gate"] == "scope"
    assert readiness["current_label"] == "业务边界"


def test_objects_require_key_present_in_attributes_and_typed_attributes():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas, "objects", [{"name": "order", "key_attribute": "missing"}]
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_object_key_not_attribute" in _codes(_gate(readiness, "objects"))


def test_relations_require_existing_target_and_cardinality():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "relations": [
                    {"name": "收货人", "target": "receiver", "cardinality": "one-to-one"}
                ],
            }
        ],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_relation_target_missing" in _codes(_gate(readiness, "relations"))


def test_behaviors_must_resolve_actor_and_object():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "behaviors",
        [{"name": "pay_order", "actor": "nobody", "object": "nothing"}],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_behavior_actor_missing" in _codes(_gate(readiness, "behaviors"))
    assert "exploration_behavior_object_missing" in _codes(_gate(readiness, "behaviors"))


def test_lifecycle_rejects_states_outside_enum():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "behaviors",
        [{"name": "ship_order", "from_state": "paid", "to_state": "delivered"}],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_lifecycle_state_unknown" in _codes(_gate(readiness, "lifecycles"))


def test_rules_must_be_quantified():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "rules",
        [{"name": "amount_positive", "statement": "金额要合理", "kind": "validation"}],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_rule_not_quantified" in _codes(_gate(readiness, "rules"))


def test_events_require_valid_source():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas, "events", [{"name": "order_created", "source": "unknown"}]
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_event_source_invalid" in _codes(_gate(readiness, "events"))


def test_processes_require_steps_and_metric_formula():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "processes",
        [
            {
                "name": "order_fulfillment",
                "steps": [],
                "metrics": [{"name": "支付成功率", "formula": ""}],
            }
        ],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    assert "exploration_process_steps_missing" in _codes(_gate(readiness, "processes"))
    assert "exploration_process_metric_formula_missing" in _codes(
        _gate(readiness, "processes")
    )


def test_open_blocking_question_blocks_but_advisory_only_warns():
    canvas = _canvas()
    blocking = gate_ops.evaluate_gates(
        canvas, [{"id": 1, "kind": "blocking", "question": "签收时间从哪来？"}]
    )
    assert blocking["ready"] is False
    assert "exploration_question_open" in _codes(_gate(blocking, "questions"))

    advisory = gate_ops.evaluate_gates(
        canvas, [{"id": 2, "kind": "advisory", "question": "要不要支持拆单？"}]
    )
    assert advisory["ready"] is True
    assert advisory["advisory_count"] == 1


def test_resolved_questions_do_not_block():
    readiness = gate_ops.evaluate_gates(
        _canvas(),
        [{"id": 1, "kind": "blocking", "question": "已确认", "status": "resolved"}],
    )
    assert readiness["ready"] is True


def test_coverage_rejects_unknown_references():
    canvas = _canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "scenarios",
        [{"name": "pay_flow", "objects": ["refund"], "behaviors": ["refund_order"]}],
    )
    readiness = gate_ops.evaluate_gates(canvas)
    codes = _codes(_gate(readiness, "coverage"))
    assert "exploration_coverage_object_missing" in codes
    assert "exploration_coverage_behavior_missing" in codes


def test_prompt_summary_lists_first_failing_gates():
    readiness = gate_ops.evaluate_gates(canvas_ops.empty_canvas())
    summary = gate_ops.prompt_summary(readiness)
    assert "暂不能生成需求文档" in summary
    assert "业务边界" in summary


def test_prompt_summary_ready():
    assert "全部通过" in gate_ops.prompt_summary(gate_ops.evaluate_gates(_canvas()))
