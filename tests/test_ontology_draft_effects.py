"""把结构化效果建议交给真实试跑计划器，检查取值、引用与副作用边界。"""

from datetime import UTC, datetime
from typing import Any

import pytest
from pydantic import TypeAdapter, ValidationError

from ontology.exploration.draft_effects import EffectPlan, compile_effects
from ontology.expression import evaluate
from ontology.sentinels import InstanceView, plan_effects, validate_action

PLANS = TypeAdapter(list[EffectPlan])
NOW = datetime(2026, 1, 1, tzinfo=UTC)
ACTION = {
    "object_type_id": "employee",
    "parameters": [
        {"name": "days", "type": "integer", "required": True},
        {"name": "approver", "type": "string", "required": True},
        {"name": "old_id", "type": "string", "required": True},
    ],
}
OBJECTS = {
    "员工": {
        "id": "employee",
        "primary_key": "id",
        "properties": [
            {"name": "id", "type": "string"},
            {"name": "manager", "type": "string"},
            {"name": "remaining", "type": "integer"},
            {"name": "used", "type": "integer"},
            {"name": "total", "type": "integer", "source": "computed"},
            {"name": "pending", "type": "boolean"},
        ],
    },
    "请假单": {
        "id": "leave",
        "primary_key": "id",
        "properties": [
            {"name": "id", "type": "string", "required": True},
            {"name": "requester", "type": "string", "required": True},
            {"name": "days", "type": "integer", "required": True},
            {"name": "hours", "type": "decimal"},
            {"name": "balance", "type": "integer"},
            {"name": "status", "type": "enum", "allowed_values": ["待审批", "已通过"]},
        ],
    },
}
LINKS = [
    {
        "id": "link-1",
        "name": "employee_leaves",
        "source_object_type_id": "employee",
        "target_object_type_id": "leave",
    },
]
FUNCTION = {
    "id": "fn-1",
    "function_type": "object",
    "language": "expression",
    "target_object_type_id": "employee",
    "return_type": "number",
    "body": "object.remaining * 8",
    "enabled": True,
}
PARAMS = {"days": 2, "approver": "E2", "old_id": "L1"}
VALUES = {"id": "E1", "manager": "E3", "remaining": 7, "used": 3, "pending": False}
CREATE = {
    "type": "create_object",
    "object_name": "请假单",
    "mappings": [
        {"property": "requester", "source": "property", "value": "id"},
        {"property": "days", "source": "parameter", "value": "days"},
        {"property": "balance", "source": "expression", "value": "object.remaining - params.days"},
        {"property": "hours", "source": "function", "value": "剩余小时"},
        {"property": "status", "source": "constant", "value": "待审批"},
    ],
}
LINK = {
    "type": "create_link",
    "relation": "employee_leaves",
    "source": "created_object",
    "value": "",
}
UNLINK = {
    "type": "delete_link",
    "relation": "employee_leaves",
    "condition": "target.id == params.old_id",
}
NOTIFY = {
    "type": "notification",
    "source": "parameter",
    "recipient": "approver",
    "recipient_property": None,
    "message": "{{id}} 申请休假 {{ days }} 天",
}


def _preview(plans: list[dict[str, Any]]) -> list[dict[str, Any]]:
    functions = {"剩余小时": FUNCTION}
    configs = compile_effects(PLANS.validate_python(plans), ACTION, OBJECTS, LINKS, functions)
    rules = [{"order": i, "config": config} for i, config in enumerate(configs)]
    action = {**ACTION, "rules": rules}
    target = InstanceView("employee:E1", "employee", VALUES, VALUES)
    snapshot = {
        "object_types": list(OBJECTS.values()),
        "link_types": LINKS,
        "functions": [FUNCTION],
    }
    assert not validate_action(action, target, PARAMS, {"fn-1": FUNCTION}, NOW)
    return plan_effects(action, target, PARAMS, snapshot, NOW)


def test_create_and_link_use_the_declared_order_and_resolve_business_names() -> None:
    effects = _preview([CREATE, LINK, UNLINK])
    create, link, unlink = effects
    assert create["type"] == "create_object" and create["target_object_type_id"] == "leave"
    # 留空主键，由执行引擎根据日志 ID 生成。
    assert create["new_value"] == {
        "requester": "E1",
        "days": 2,
        "balance": 5,
        "hours": 56,
        "status": "待审批",
    }
    assert link["type"] == "create_link" and link["link_type_id"] == "link-1"
    assert link["target_source"] == "created_object"
    assert unlink["type"] == "delete_link" and unlink["link_type_id"] == "link-1"
    scope = {"params": PARAMS, "target": {"id": "L1"}}
    assert evaluate(unlink["condition"], scope, NOW)
    scope["target"]["id"] = "L2"
    assert not evaluate(unlink["condition"], scope, NOW)


@pytest.mark.parametrize(
    "prop, source, value, expected",
    [
        ("used", "parameter", "days", 2),
        ("used", "property", "remaining", 7),
        ("pending", "constant", "true", True),
        ("remaining", "expression", "object.remaining - params.days", 5),
        ("used", "function", "剩余小时", 56),
    ],
)
def test_update_values(prop: str, source: str, value: str, expected: int | bool) -> None:
    update = {"type": "update_property", "property": prop, "source": source, "value": value}
    (effect,) = _preview([update])
    assert effect["property"] == prop and effect["old_value"] == VALUES[prop]
    assert effect["new_value"] == expected
    assert type(effect["new_value"]) is type(expected)


def test_link_sources_and_notification_templates() -> None:
    plans = [
        {**LINK, "source": "parameter", "value": "old_id"},
        {**LINK, "source": "expression", "value": "'L' + params.days"},
        {**LINK, "source": "constant", "value": r"L\O'Connor"},
        NOTIFY,
        {**NOTIFY, "source": "property", "recipient": "manager"},
        {
            **NOTIFY,
            "source": "link",
            "recipient": "employee_leaves",
            "recipient_property": "requester",
        },
    ]
    effects = _preview(plans)
    assert [effect["new_value"] for effect in effects[:3]] == ["L1", "L2", r"L\O'Connor"]
    assert [effect["recipient"] for effect in effects[3:]] == ["E2", "E3", None]
    assert effects[-1]["link_type_id"] == "link-1"
    assert effects[-1]["recipient_property"] == "requester"
    for effect in effects[3:]:
        assert effect["channel"] == "internal"
        assert effect["message"] == "E1 申请休假 2 天"


@pytest.mark.parametrize(
    "prop, source, value, error",
    [
        ("id", "constant", "X", "主键"),
        ("total", "constant", "1", "计算属性"),
        ("missing", "constant", "1", "不存在"),
        ("used", "property", "manager", "需要 integer"),
        ("used", "parameter", "unknown", "不存在"),
        ("pending", "constant", "1", "boolean"),
        ("used", "expression", "params.unknown + 1", "表达式无效"),
        ("used", "function", "fn-1", "计算函数"),
    ],
)
def test_reject_invalid_updates(prop: str, source: str, value: str, error: str) -> None:
    update = {"type": "update_property", "property": prop, "source": source, "value": value}
    with pytest.raises(ValueError, match=error):
        _preview([CREATE, update])


@pytest.mark.parametrize(
    "source, value",
    [("parameter", "days"), ("expression", "( params.days )")],
)
def test_required_fields_cannot_use_optional_parameters(source: str, value: str) -> None:
    parameter = {"name": "days", "type": "integer", "required": False}
    assignment = {"property": "days", "source": source, "value": value}
    action = {"object_type_id": "leave", "parameters": [parameter]}
    update = {"type": "update_property", **assignment}
    with pytest.raises(ValueError, match="不能直接使用可选参数"):
        compile_effects(PLANS.validate_python([update]), action, OBJECTS, LINKS, {})
    create = {**CREATE, "mappings": [CREATE["mappings"][0], assignment]}
    action["object_type_id"] = "employee"
    with pytest.raises(ValueError, match="不能直接使用可选参数"):
        compile_effects(PLANS.validate_python([create]), action, OBJECTS, LINKS, {})


def test_enum_assignment_enforces_choices_for_updates_and_creation() -> None:
    parameter = {"name": "next", "type": "enum", "allowed_values": ["已通过"]}
    action = {"object_type_id": "leave", "parameters": [parameter]}
    invalid = {"property": "status", "source": "expression", "value": "'未知状态'"}
    update = {"type": "update_property", **invalid}
    with pytest.raises(ValueError, match="范围内的常量或枚举参数"):
        compile_effects(PLANS.validate_python([update]), action, OBJECTS, LINKS, {})
    create = {**CREATE, "mappings": [*CREATE["mappings"][:2], invalid]}
    with pytest.raises(ValueError, match="范围内的常量或枚举参数"):
        _preview([create])
    valid = {**update, "source": "parameter", "value": "next"}
    (config,) = compile_effects(PLANS.validate_python([valid]), action, OBJECTS, LINKS, {})
    assert config["value_source"] == "parameter" and config["value"] == "next"


@pytest.mark.parametrize(
    "change",
    [
        {"enabled": False},
        {"function_type": "validation"},
        {"target_object_type_id": "leave"},
        {"language": "python"},
    ],
)
def test_only_bound_derived_functions_are_accepted(change: dict[str, Any]) -> None:
    functions = {"剩余小时": {**FUNCTION, **change}}
    with pytest.raises(ValueError, match="计算函数"):
        compile_effects(PLANS.validate_python([CREATE]), ACTION, OBJECTS, LINKS, functions)


@pytest.mark.parametrize(
    "plans, error",
    [
        ([{**CREATE, "mappings": CREATE["mappings"][1:]}], "必填属性"),
        ([{**CREATE, "mappings": CREATE["mappings"] * 2}], "重复赋值"),
        ([CREATE, CREATE], "必须指定不同的主键"),
        ([LINK], "前一步创建"),
        ([{**LINK, "relation": "unknown"}], "不存在"),
        ([{**UNLINK, "condition": ""}], "等值条件"),
        ([{**UNLINK, "condition": "true"}], "等值条件"),
        ([{**UNLINK, "condition": "target.id == target.id"}], "等值条件"),
        ([{**UNLINK, "condition": "target.id == params.old_id || true"}], "等值条件"),
        ([{**UNLINK, "condition": "target.bad == params.old_id"}], "未声明"),
        ([{**NOTIFY, "message": "{{unknown}}"}], "未知字段"),
        ([{**NOTIFY, "message": "{{object.id}}"}], "占位符"),
        ([{**NOTIFY, "recipient": "missing"}], "收件人字段"),
        ([{**NOTIFY, "source": "link", "recipient": "employee_leaves"}], "关联属性"),
    ],
)
def test_reject_incomplete_or_unsafe_effects(plans: list[dict[str, Any]], error: str) -> None:
    with pytest.raises(ValueError, match=error):
        _preview(plans)


def test_check_link_endpoints_and_lookup_direction() -> None:
    reverse = {**ACTION, "object_type_id": "leave"}
    plans = PLANS.validate_python([{**LINK, "source": "parameter", "value": "old_id"}])
    with pytest.raises(ValueError, match="来源对象"):
        compile_effects(plans, reverse, OBJECTS, LINKS, {})
    other = [{**LINKS[0], "source_object_type_id": "leave"}]
    with pytest.raises(ValueError, match="端点"):
        compile_effects(plans, ACTION, OBJECTS, other, {})


def test_plans_forbid_external_calls_and_unknown_fields() -> None:
    schema = PLANS.json_schema()
    assert "anyOf" in schema["items"] and "discriminator" not in schema["items"]
    for definition in schema["$defs"].values():
        assert definition["additionalProperties"] is False
        assert set(definition["properties"]) == set(definition["required"])
    for data in ({"type": "webhook"}, {**NOTIFY, "channel": "email"}):
        with pytest.raises(ValidationError):
            PLANS.validate_python([data])
