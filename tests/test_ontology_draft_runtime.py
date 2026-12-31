"""业务画布编译出的请假审批草稿直接交给投影、动作和试跑引擎。"""

from datetime import UTC, datetime
from typing import Any

import pytest

from ontology.exploration.draft_logic import DraftPlan, compile_draft
from ontology.gates import action_rule_issues, structure_issues
from ontology.portable_structure import validate_structure
from ontology.projection import ProjectionResult, compute_derived
from ontology.sentinels import InstanceView, plan_effects, validate_action
from ontology.snapshot import validate_snapshot
from ontology.trial import preview_sentinels

NOW = datetime(2026, 1, 2, 12, tzinfo=UTC)
PENDING = {
    "id": "L001",
    "status": "pending",
    "days": 2,
    "balance": 5,
    "submitted_at": "2026-01-01T11:59:00Z",
}


@pytest.fixture
def snapshot() -> dict[str, Any]:
    canvas = {
        "objects": [
            {
                "name": "leave",
                "display_name": "请假单",
                "key_attribute": "id",
                "attributes": [
                    {"name": "id", "display_name": "单号", "type_hint": "string"},
                    {"name": "days", "display_name": "请假天数", "type_hint": "integer"},
                    {"name": "balance", "display_name": "可用天数", "type_hint": "integer"},
                    {"name": "remaining", "display_name": "预计余额", "type_hint": "decimal"},
                    {"name": "submitted_at", "display_name": "提交时间", "type_hint": "datetime"},
                    {
                        "name": "status",
                        "display_name": "状态",
                        "type_hint": "enum",
                        "enum": ["pending", "approved"],
                    },
                ],
                "relations": [
                    {"name": "reviewed_by", "target": "manager", "cardinality": "many-to-one"},
                ],
            },
            {
                "name": "manager",
                "display_name": "主管",
                "key_attribute": "account",
                "attributes": [{"name": "account", "display_name": "账号", "type_hint": "string"}],
            },
        ],
        "behaviors": [
            {
                "name": "approve",
                "object": "leave",
                "from_state": "pending",
                "to_state": "approved",
                "constraints": ["请假天数应大于零"],
                "outcome": "将请假单状态改为 approved",
            },
            {
                "name": "remind",
                "object": "leave",
                "inputs": [
                    {
                        "name": "recipient",
                        "display_name": "收件人",
                        "type_hint": "string",
                        "required": True,
                    },
                ],
                "outcome": "向主管账号发站内通知，附上请假单号",
            },
        ],
        "rules": [
            {
                "name": "within_balance",
                "kind": "validation",
                "applies_to": "approve",
                "statement": "请假天数不得超过可用天数",
            },
            {
                "name": "expected_balance",
                "kind": "derivation",
                "applies_to": "leave",
                "statement": "预计余额为可用天数减去请假天数",
            },
            {
                "name": "overdue",
                "kind": "alert",
                "applies_to": "leave",
                "statement": "每十五分钟检查一次，待处理超过 24 小时后首次提醒主管",
            },
        ],
    }
    check = {
        "constraint": "请假天数应大于零",
        "condition": "object.days > 0",
        "error_message": "请假天数应大于零",
    }
    notification = {
        "type": "notification",
        "source": "parameter",
        "recipient": "recipient",
        "recipient_property": None,
        "message": "请处理请假单 {{id}}",
    }
    parameter = {"name": "recipient", "source": "property", "value": "mgr.account"}
    plan = {
        "actions": [
            {"behavior": "approve", "checks": [check], "effects": [], "unresolved": None},
            {"behavior": "remind", "checks": [], "effects": [notification], "unresolved": None},
        ],
        "functions": [
            {
                "rule": "within_balance",
                "body": "object.days <= object.balance",
                "return_type": "boolean",
                "computed_property": None,
            },
            {
                "rule": "expected_balance",
                "body": "object.balance - object.days",
                "return_type": "number",
                "computed_property": "remaining",
            },
        ],
        "sentinels": [
            {
                "source_kind": "rules",
                "source_name": "overdue",
                "bindings": [
                    {"alias": "req", "object_name": "leave"},
                    {"alias": "mgr", "object_name": "manager"},
                ],
                "links": [
                    {"relation": "reviewed_by", "source_alias": "req", "target_alias": "mgr"},
                ],
                "condition": "req.status == 'pending' && hours_since(req.submitted_at) > 24",
                "trigger": "schedule",
                "interval_seconds": 900,
                "responses": [{"behavior": "remind", "parameters": [parameter]}],
            },
        ],
        "warnings": [],
    }
    draft = compile_draft(canvas, DraftPlan.model_validate(plan))
    assert not draft["warnings"]
    assert not draft["skipped"]
    data = draft["snapshot"]
    assert not validate_structure(data)
    assert not validate_snapshot(data)
    assert not structure_issues(data)
    assert not action_rule_issues(data)
    return data


def test_approval_uses_derived_property_validation_and_transition(snapshot: dict[str, Any]) -> None:
    leave = next(obj for obj in snapshot["object_types"] if obj["name"] == "leave")
    approve = next(action for action in snapshot["actions"] if action["name"] == "approve")
    functions = {fn["id"]: fn for fn in snapshot["functions"]}
    assert functions[approve["validation_function_id"]]["name"] == "within_balance"
    computed = compute_derived(leave, PENDING, functions, NOW)
    assert computed == {"remaining": 3}
    target = InstanceView("k1", leave["id"], {**PENDING, **computed}, PENDING)
    assert validate_action(approve, target, {}, functions, NOW) == []
    (update,) = plan_effects(approve, target, {}, snapshot, NOW)
    assert update["type"] == "update_property"
    assert update["property"] == "status"
    assert update["old_value"] == "pending"
    assert update["new_value"] == "approved"

    approved = InstanceView("k1", leave["id"], {**PENDING, "status": update["new_value"]})
    assert validate_action(approve, approved, {}, functions, NOW) == ["当前状态必须为「pending」"]
    zero = InstanceView("k2", leave["id"], {**PENDING, "days": 0})
    assert validate_action(approve, zero, {}, functions, NOW) == ["请假天数应大于零"]
    excess = InstanceView("k3", leave["id"], {**PENDING, "days": 6})
    assert validate_action(approve, excess, {}, functions, NOW) == [
        "校验函数「within_balance」未通过"
    ]


def test_overdue_preview_only_plans_reminder_for_linked_manager(snapshot: dict[str, Any]) -> None:
    ids = {obj["name"]: obj["id"] for obj in snapshot["object_types"]}
    (link,) = snapshot["link_types"]
    (sentinel,) = snapshot["sentinels"]
    assert sentinel["on_schedule"] and sentinel["scan_interval_seconds"] == 900
    projection = ProjectionResult()
    leaves = {
        "overdue": PENDING,
        "exactly_24h": {**PENDING, "id": "L002", "submitted_at": "2026-01-01T12:00:00Z"},
        "approved": {**PENDING, "id": "L003", "status": "approved"},
    }
    for key, values in leaves.items():
        row = {"instance_key": key, "object_type_id": ids["leave"], "properties": values}
        projection.objects.append(row)
        edge = {
            "link_key": f"link-{key}",
            "link_type_id": link["id"],
            "source_instance_key": key,
            "target_instance_key": "m2",
        }
        projection.links.append(edge)
    for key in ("m1", "m2"):
        manager = {
            "instance_key": key,
            "object_type_id": ids["manager"],
            "properties": {"account": f"manager-{key}"},
        }
        projection.objects.append(manager)

    (shadow,) = preview_sentinels(snapshot, projection, NOW)
    assert shadow["activation"] == "muted"
    assert shadow["matched"] == 1
    assert shadow["planned_actions"] == 0

    # 仅在试跑副本解除静默，检查通知计划及副作用隔离。
    active = {**snapshot, "sentinels": [{**sentinel, "muted": False}]}
    (preview,) = preview_sentinels(active, projection, NOW)
    assert preview["parameter_error_count"] == 0
    assert preview["planned_actions"] == 1
    (sample,) = preview["planned_action_samples"]
    assert sample["match"] == {"req": "overdue", "mgr": "m2"}
    assert sample["target_instance_id"] == "overdue"
    assert sample["parameters"] == {"recipient": "manager-m2"}
    (notice,) = sample["effects"]
    assert notice["type"] == "notification"
    assert notice["recipient"] == "manager-m2"
    assert notice["message"] == "请处理请假单 L001"
    assert notice["status"] == "blocked" and notice["committed"] is False
