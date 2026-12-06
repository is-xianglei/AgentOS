"""确定性转换器的纯函数测试。"""

from __future__ import annotations

from typing import Any

from ontology.exploration import canvas as canvas_ops
from ontology.exploration import converter as conv
from ontology import snapshot as snap


def _full_canvas() -> dict[str, Any]:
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
                        "type_hint": "enum",
                        "enum": ["created", "paid", "shipped"],
                    },
                ],
                "relations": [
                    {
                        "target": "customer",
                        "name": "belongs_to_customer",
                        "display_name": "下单客户",
                        "cardinality": "many-to-one",
                    }
                ],
            },
            {
                "name": "customer",
                "display_name": "客户",
                "key_attribute": "customer_id",
                "attributes": [
                    {"name": "customer_id", "type_hint": "string", "required": True},
                    {"name": "name", "type_hint": "string"},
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
            },
            {
                "name": "customer_user",
                "display_name": "客户用户",
                "kind": "person",
                "attributes": [{"name": "user_id", "type_hint": "string", "required": True}],
            },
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
                "inputs": ["customer_id", "amount"],
                "needs_approval": False,
            },
            {
                "name": "pay_order",
                "display_name": "支付订单",
                "actor": "customer_user",
                "object": "order",
                "trigger": "收到付款确认",
                "outcome": "订单变为已支付",
                "needs_approval": True,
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
            },
            {
                "name": "overdue_alert",
                "display_name": "逾期预警",
                "kind": "alert",
                "applies_to": "order",
                "statement": "超过 72 小时未支付时预警",
            },
            {
                "name": "approval_policy",
                "display_name": "大额审批",
                "kind": "approval",
                "applies_to": "order",
                "statement": "金额超过 10000 时需要审批",
            },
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
            }
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "scenarios",
        [{"name": "pay_flow", "display_name": "完成订单支付", "goal": "客户完成支付"}],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "processes",
        [
            {
                "name": "fulfillment",
                "display_name": "订单履约",
                "steps": [
                    {"seq": 1, "name": "创建订单", "actor": "clerk", "behavior": "create_order"}
                ],
            }
        ],
    )
    return canvas


def test_objects_become_object_types_with_properties():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    names = {item["name"] for item in snapshot["object_types"]}
    assert "order" in names
    assert "customer" in names
    order_type = next(item for item in snapshot["object_types"] if item["name"] == "order")
    assert order_type["primary_key"] == "order_no"
    prop_names = {prop["name"] for prop in order_type["properties"]}
    assert "order_no" in prop_names
    assert "amount" in prop_names
    assert "status" in prop_names
    status_prop = next(p for p in order_type["properties"] if p["name"] == "status")
    assert status_prop["type"] == "enum"
    assert status_prop["allowed_values"] == ["created", "paid", "shipped"]


def test_relations_become_link_types():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    link_names = {item["name"] for item in snapshot["link_types"]}
    assert "belongs_to_customer" in link_names
    link = next(item for item in snapshot["link_types"] if item["name"] == "belongs_to_customer")
    assert link["cardinality"] == "many-to-one"
    assert link["source_object_type_id"] != link["target_object_type_id"]


def test_person_actor_becomes_object_type_role_actor_does_not():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    names = {item["name"] for item in snapshot["object_types"]}
    assert "customer_user" in names
    assert "clerk" not in names
    skipped_names = {item["name"] for item in result["skipped"]}
    assert "销售员" in skipped_names or "clerk" in skipped_names


def test_behaviors_become_actions_with_parameters_and_approval():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    action_names = {item["name"] for item in snapshot["actions"]}
    assert "create_order" in action_names
    assert "pay_order" in action_names
    assert all(item["rules"] == [] for item in snapshot["actions"])
    create = next(item for item in snapshot["actions"] if item["name"] == "create_order")
    param_names = {p["name"] for p in create["parameters"]}
    assert "customer_id" in param_names
    assert "amount" in param_names
    pay = next(item for item in snapshot["actions"] if item["name"] == "pay_order")
    assert pay["requires_approval"] is True


def test_validation_rule_becomes_disabled_function():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    fn = next(
        (item for item in snapshot["functions"] if "amount" in item["name"]),
        None,
    )
    assert fn is not None
    assert fn["enabled"] is False
    assert fn.get("error_message")


def test_alert_rule_becomes_muted_sentinel():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    sentinels = snapshot["sentinels"]
    alert = next((item for item in sentinels if "overdue" in item["name"] or "逾期" in item.get("display_name", "")), None)
    assert alert is not None
    assert alert["muted"] is True


def test_events_become_muted_sentinels():
    result = conv.convert(_full_canvas())
    snapshot = result["snapshot"]
    event_sent = next(
        (item for item in snapshot["sentinels"] if item.get("trigger_source") == "behavior"),
        None,
    )
    assert event_sent is not None
    assert event_sent["muted"] is True
    assert "order_no" in event_sent.get("payload_fields", [])


def test_scenarios_and_processes_are_skipped():
    result = conv.convert(_full_canvas())
    skipped_kinds = {item["kind"] for item in result["skipped"]}
    assert "scenario_skipped" in skipped_kinds
    assert "process_skipped" in skipped_kinds


def test_snapshot_passes_structural_validation():
    """转换结果的快照通过 snap.validate_snapshot（UUID ID、名称格式、属性名）。"""
    result = conv.convert(_full_canvas())
    errors = snap.validate_snapshot(result["snapshot"])
    assert errors == [], f"快照校验失败：{errors[:5]}"


def test_id_stability_across_runs():
    """同一画布多次转换，元素 UUID 不变。"""
    canvas = _full_canvas()
    first = conv.convert(canvas)
    second = conv.convert(canvas, used_ids=first["id_map"])
    for collection in ("object_types", "link_types", "actions"):
        ids_first = {item["id"] for item in first["snapshot"][collection]}
        ids_second = {item["id"] for item in second["snapshot"][collection]}
        assert ids_first == ids_second, f"{collection} UUID 不稳定"


def test_duplicate_names_get_suffix():
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "Order",
                "attributes": [{"name": "id", "type_hint": "string"}],
                "key_attribute": "id",
            },
        ],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "actors",
        [
            {
                "name": "Order",
                "kind": "org",
                "attributes": [{"name": "id", "type_hint": "string"}],
                "key_attribute": "id",
            }
        ],
    )
    result = conv.convert(canvas)
    names = [item["name"] for item in result["snapshot"]["object_types"]]
    assert len(set(names)) == len(names), f"存在重名：{names}"


def test_unresolvable_relation_target_is_skipped():
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "key_attribute": "id",
                "attributes": [{"name": "id", "type_hint": "string"}],
                "relations": [
                    {"target": "ghost_object", "name": "ghost_rel", "cardinality": "one-to-one"}
                ],
            }
        ],
    )
    result = conv.convert(canvas)
    assert result["snapshot"]["link_types"] == []
    assert any(item["kind"] == "link_type_skipped" for item in result["skipped"])


def test_merge_into_adds_new_and_records_conflicts():
    canvas = _full_canvas()
    result = conv.convert(canvas)
    base = snap.empty_snapshot()
    merged, conflicts = conv.merge_into(base, result["snapshot"])
    assert len(merged["object_types"]) > 0
    assert len(merged["actions"]) > 0

    # 再合并一次：同 ID 应产生冲突
    _, conflicts2 = conv.merge_into(merged, result["snapshot"])
    assert len(conflicts2) > 0
    assert all("已存在" in item["reason"] or "跳过" in item["reason"] for item in conflicts2)


def test_enum_with_less_than_two_values_falls_back_to_string():
    canvas = canvas_ops.empty_canvas()
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "item",
                "key_attribute": "id",
                "attributes": [
                    {"name": "id", "type_hint": "string"},
                    {"name": "state", "type_hint": "enum", "enum": ["only_one"]},
                ],
            }
        ],
    )
    result = conv.convert(canvas)
    item_type = next(item for item in result["snapshot"]["object_types"] if item["name"] == "item")
    state_prop = next(p for p in item_type["properties"] if p["name"] == "state")
    assert state_prop["type"] == "string"
    assert len(result["warnings"]) > 0
