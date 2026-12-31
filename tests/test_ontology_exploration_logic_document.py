"""生成需求文档时保留行为、规则和响应之间的业务依据。"""

from uuid import uuid4

from ontology.exploration.gates import evaluate_gates
from ontology.exploration.schemas import ExplorationState
from ontology.exploration.service import _render_document


def test_document_preserves_effects_and_sentinel_bindings() -> None:
    canvas = {
        "actors": [{"name": "manager", "kind": "role", "description": "请假单的审批人"}],
        "objects": [
            {
                "name": "leave",
                "key_attribute": "id",
                "attributes": [
                    {"name": "id", "display_name": "单号", "type_hint": "string"},
                    {"name": "submitted_at", "display_name": "提交时间", "type_hint": "datetime"},
                    {"name": "manager_id", "display_name": "审批人", "type_hint": "string"},
                    {
                        "name": "status",
                        "display_name": "状态",
                        "type_hint": "enum",
                        "enum": ["pending", "approved"],
                    },
                ],
            }
        ],
        "behaviors": [
            {
                "name": "approve",
                "display_name": "审批通过",
                "actor": "manager",
                "object": "leave",
                "from_state": "pending",
                "to_state": "approved",
                "constraints": ["仅允许审批待处理的请假单"],
                "outcome": "将 status 更新为 approved",
            },
            {
                "name": "remind",
                "display_name": "催办",
                "actor": "manager",
                "object": "leave",
                "inputs": [{"name": "recipient", "display_name": "收件人", "type_hint": "string"}],
                "outcome": "向 recipient 发送提醒",
            },
        ],
        "rules": [
            {
                "name": "overdue",
                "kind": "alert",
                "applies_to": "leave",
                "description": "从 submitted_at 开始计时",
                "statement": "状态等于 pending 且等待超过 24 小时",
            }
        ],
        "events": [
            {
                "name": "check",
                "source": "time",
                "description": "每 15 分钟检查 leave 是否满足 overdue",
                "payload": ["manager_id"],
                "consequences": ["执行 remind，recipient 取自 leave.manager_id"],
            }
        ],
        "scenarios": [
            {
                "name": "review",
                "goal": "及时审批请假单",
                "objects": ["leave"],
                "actors": ["manager"],
                "behaviors": ["approve", "remind"],
                "expected_outcome": "提醒发给对应审批人",
            }
        ],
    }
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="人事", version_id=uuid4(), version_number="0.1"
    )
    readiness = evaluate_gates(canvas)
    assert readiness["ready"]
    document = _render_document(state, canvas, [], readiness, title="请假审批", forced=False)
    for fragment in (
        "请假单的审批人",
        "审批通过（approve）",
        "pending → approved",
        "仅允许审批待处理的请假单",
        "将 status 更新为 approved",
        "催办（remind）",
        "从 submitted_at 开始计时",
        "状态等于 pending 且等待超过 24 小时",
        "每 15 分钟检查 leave 是否满足 overdue",
        "执行 remind，recipient 取自 leave.manager_id",
        "行为：approve、remind",
    ):
        assert fragment in document


def test_document_preserves_branch_kind_condition_and_metric_source() -> None:
    canvas = {
        "processes": [
            {
                "name": "review",
                "objects": ["order"],
                "steps": [{"seq": 1, "name": "提交"}, {"seq": 2, "name": "复核"}],
                "branches": [
                    {"from_step": 1, "to_step": 2, "kind": "人工复核", "condition": "金额 > 5000"}
                ],
                "metrics": [{"name": "total", "formula": "金额合计", "source_objects": ["order"]}],
            }
        ]
    }
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="采购", version_id=uuid4(), version_number="0.1"
    )
    readiness = evaluate_gates(canvas)
    assert not readiness["ready"]
    document = _render_document(state, canvas, [], readiness, title="订单审核", forced=True)
    assert "1 → 2（人工复核，金额 > 5000）" in document
    assert "来源对象：order" in document
    assert "未通过的质量门" in document


def test_rules_gate_recognizes_formulas_and_explicit_approval() -> None:
    canvas = {
        "objects": [{"name": "invoice"}],
        "behaviors": [{"name": "submit", "needs_approval": True}],
        "rules": [
            {
                "name": "tax",
                "kind": "derivation",
                "statement": "税额 = 收入 * 税率",
                "applies_to": "invoice",
            },
            {
                "name": "review",
                "kind": "approval",
                "statement": "提交时必须审批",
                "applies_to": "submit",
            },
            {"name": "unclear", "kind": "derivation", "statement": "计算适当的税费"},
        ],
    }
    rules = next(gate for gate in evaluate_gates(canvas)["gates"] if gate["key"] == "rules")
    assert [issue["name"] for issue in rules["blocking"]] == ["unclear"]
