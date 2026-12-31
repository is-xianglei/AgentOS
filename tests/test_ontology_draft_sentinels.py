"""哨兵草稿必须可以沿已声明关系匹配，并向现有动作传递预期参数。"""

from datetime import UTC, datetime
from typing import Any

import pytest

from ontology.exploration.draft_sentinels import SentinelPlan, compile_sentinel
from ontology.exploration.draft_values import check_field_type, draft_constant
from ontology.sentinels import (
    InstanceView,
    LinkView,
    action_target_alias,
    match_sentinel,
    plan_effects,
    render_parameters,
    validate_action,
)

OBJECTS = {
    "请假单": {
        "id": "leave",
        "properties": [
            {"name": "id", "type": "integer"},
            {"name": "status", "type": "enum", "allowed_values": ["待审批", "已审批"]},
            {"name": "submitted_at", "type": "datetime"},
        ],
    },
    "负责人": {"id": "manager", "properties": [{"name": "account", "type": "string"}]},
}
LINKS = [
    {
        "id": "link1",
        "name": "handled_by",
        "source_object_type_id": "leave",
        "target_object_type_id": "manager",
    }
]
ACTIONS = {
    "催办": {
        "id": "notify",
        "object_type_id": "leave",
        "parameters": [
            {"name": "recipient", "type": "string", "required": True},
            {"name": "ticket", "type": "integer"},
            {"name": "primary", "type": "string"},
            {"name": "urgent", "type": "boolean"},
        ],
        "rules": [
            {
                "config": {
                    "type": "notification",
                    "recipient_source": "parameter",
                    "recipient": "recipient",
                    "message_template": "请处理申请 {{ticket}}",
                }
            }
        ],
    }
}


@pytest.fixture
def plan() -> SentinelPlan:
    data = {
        "source_kind": "rules",
        "source_name": "超时提醒",
        "bindings": [
            {"alias": "req", "object_name": "请假单"},
            {"alias": "mgr", "object_name": "负责人"},
        ],
        "links": [{"relation": "handled_by", "source_alias": "req", "target_alias": "mgr"}],
        "condition": "req.status == '待审批' && hours_since(req.submitted_at) > 24",
        "trigger": "schedule",
        "interval_seconds": 3600,
        "responses": [
            {
                "behavior": "催办",
                "parameters": [
                    {"name": "recipient", "source": "property", "value": "mgr.account"},
                    {"name": "ticket", "source": "property", "value": "req.id"},
                    {"name": "primary", "source": "primary_id", "value": "req"},
                    {"name": "urgent", "source": "constant", "value": "true"},
                ],
            }
        ],
    }
    return SentinelPlan.model_validate(data)


def test_reminder_uses_bound_manager_and_typed_parameters(plan: SentinelPlan) -> None:
    definition = compile_sentinel(plan, OBJECTS, ACTIONS, LINKS)
    assert definition["enabled"] and definition["muted"]
    assert definition["on_schedule"] and not definition["on_change"]
    assert definition["trigger_mode"] == "on_enter"
    assert definition["scan_interval_seconds"] == 3600
    assert definition["action_ids"] == ["notify"]
    now = datetime(2026, 1, 2, 1, tzinfo=UTC)
    values = {"status": "待审批", "submitted_at": "2026-01-01T00:00:00Z", "id": 42}
    req = InstanceView("L1", "leave", values)
    recent = InstanceView("L2", "leave", {**values, "submitted_at": "2026-01-02T00:00:00Z"})
    approved = InstanceView("L3", "leave", {**values, "status": "已审批"})
    mgr = InstanceView("M1", "manager", {"account": "李经理"})
    other = InstanceView("M2", "manager", {"account": "王经理"})
    instances = {"leave": [req, recent, approved], "manager": [mgr, other]}
    links = [LinkView(item.key, "link1", item.key, "M1") for item in instances["leave"]]
    matches = match_sentinel(definition, instances, links, now).matches
    assert matches == [{"req": "L1", "mgr": "M1"}]
    action = ACTIONS["催办"]
    assert action_target_alias(definition, action) == "req"
    bindings = definition["action_parameters"]["notify"]
    lookup = {item.key: item for item in (req, mgr)}
    args = render_parameters(bindings, matches[0], lookup.get, now, primary="req")
    assert args == {"recipient": "李经理", "ticket": 42, "primary": "L1", "urgent": True}
    assert not validate_action(action, req, args, {}, now)
    effect = plan_effects(action, req, args, {}, now)[0]
    assert effect["recipient"] == "李经理"
    assert effect["message"] == "请处理申请 42"


def test_change_monitor_can_be_observation_only(plan: SentinelPlan) -> None:
    plan.responses.clear()
    plan.condition = "req.status == '待审批'"
    plan.trigger = "change"
    plan.interval_seconds = None
    definition = compile_sentinel(plan, OBJECTS, ACTIONS, LINKS)
    assert definition["on_change"] and not definition["on_schedule"]
    assert definition["action_ids"] == []
    assert definition["action_parameters"] == {}


@pytest.mark.parametrize(
    ("case", "error"),
    [
        ("bad_alias", "监听别名"),
        ("missing_binding", "监听对象"),
        ("wrong_direction", "端点"),
        ("cycle", "无环关系"),
        ("disconnected", "无环关系"),
        ("invalid_interval", "扫描间隔"),
        ("unknown_field", "哨兵条件"),
        ("missing_parameter", "缺少必填"),
        ("wrong_parameter", "来源属性"),
        ("wrong_type", "需要 integer"),
        ("duplicate_action", "重复绑定"),
        ("no_effect", "执行规则"),
    ],
)
def test_invalid_plans_are_rejected(plan: SentinelPlan, case: str, error: str) -> None:
    actions = ACTIONS.copy()
    if case == "bad_alias":
        plan.bindings[1].alias = "event"
    elif case == "missing_binding":
        plan.bindings.clear()
    elif case == "wrong_direction":
        plan.links[0].source_alias = "mgr"
    elif case == "cycle":
        plan.links.extend(plan.links)
    elif case == "disconnected":
        plan.links.clear()
    elif case == "invalid_interval":
        plan.interval_seconds = 14
    elif case == "unknown_field":
        plan.condition = "req.missing == '待审批'"
    elif case == "missing_parameter":
        plan.responses[0].parameters.clear()
    elif case == "wrong_parameter":
        plan.responses[0].parameters[0].value = "req.missing"
    elif case == "wrong_type":
        plan.responses[0].parameters[1].value = "mgr.account"
    elif case == "duplicate_action":
        plan.responses.extend(plan.responses)
    elif case == "no_effect":
        actions["催办"] = {**actions["催办"], "rules": []}
    with pytest.raises(ValueError, match=error):
        compile_sentinel(plan, OBJECTS, actions, LINKS)


@pytest.mark.parametrize(
    ("kind", "value", "expected"),
    [
        ("integer", "42", 42),
        ("decimal", "1.5", 1.5),
        ("boolean", "false", False),
        ("date", "2026-02-01", "2026-02-01"),
        ("datetime", "2026-02-01T09:00:00Z", "2026-02-01T09:00:00+00:00"),
    ],
)
def test_constants_are_typed(kind: str, value: str, expected: Any) -> None:
    assert draft_constant(value, {"type": kind}) == expected


@pytest.mark.parametrize(
    ("kind", "value"),
    [("integer", "1.2"), ("decimal", "inf"), ("boolean", "1"), ("date", "2026-02-29")],
)
def test_invalid_constants_are_rejected(kind: str, value: str) -> None:
    with pytest.raises(ValueError, match="类型"):
        draft_constant(value, {"type": kind})


def test_enum_must_be_a_subset_of_destination() -> None:
    target = {"type": "enum", "allowed_values": ["通过", "拒绝"]}
    with pytest.raises(ValueError, match="枚举"):
        draft_constant("待审批", target)
    with pytest.raises(ValueError, match="枚举"):
        check_field_type({"type": "enum", "allowed_values": ["待审批", "通过"]}, target)
    check_field_type({"type": "enum", "allowed_values": ["通过"]}, target)


def test_time_criteria_require_scans_even_without_data_changes(plan: SentinelPlan) -> None:
    plan.trigger = "change"
    plan.interval_seconds = None
    with pytest.raises(ValueError, match="定期扫描"):
        compile_sentinel(plan, OBJECTS, ACTIONS, LINKS)
