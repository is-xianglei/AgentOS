"""已销账的阻塞问题仍须落实到指定画布字段，文档、转草稿和应用都复检。"""

import asyncio
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from database import registry as _registry  # noqa: F401
from ontology.exploration import canvas as canvas_ops
from ontology.exploration import gates, service
from ontology.exploration.models import (
    OntologyExplorationDocumentRecord,
    OntologyExplorationDraftRecord,
    OntologyExplorationQuestionRecord,
)
from ontology.exploration.schemas import ExplorationState, GateSummary
from ontology.snapshot import canonical_json, sha256_text
from session.models import SessionContextRecord


@pytest.fixture
def canvas() -> dict[str, Any]:
    attributes = [
        {"name": "order_id", "display_name": "订单号", "type_hint": "string"},
        {"name": "amount", "display_name": "金额", "type_hint": "decimal"},
        {"name": "cost", "display_name": "成本", "type_hint": "decimal", "notes": "满5万元"},
        {
            "name": "status",
            "display_name": "状态",
            "type_hint": "enum",
            "enum": ["草稿", "已确认"],
        },
    ]
    return {
        "actors": [{"name": "buyer", "kind": "role"}],
        "scenarios": [{"name": "shopping", "goal": "完成订单提交"}],
        "objects": [{"name": "Order", "key_attribute": "order_id", "attributes": attributes}],
        "rules": [
            {"name": "approval", "applies_to": "Order", "statement": "金额超过5万元需审批"},
            {"name": "other", "statement": "金额满5万元需审批"},
        ],
    }


@pytest.fixture
def resolved() -> dict[str, Any]:
    return {
        "id": str(uuid4()),
        "kind": "blocking",
        "status": "resolved",
        "question": "订单金额达到多少需要审批？",
        "target": {"kind": "rules", "name": "approval", "field": "statement"},
        "answer": "满5万",
    }


@pytest.mark.parametrize(
    ("question", "answer", "statement", "ready"),
    [
        ("金额阈值？", "满5万", "订单金额 >= 50,000 元时需审批", True),
        ("金额阈值？", "满5万", "订单金额 > 50000元时需审批", False),
        ("金额阈值？", "满5万", "订单金额 ≥ 5000 元时需审批", False),
        ("金额阈值？", "满5万", "累计下单 ≥ 50000 次时需审批", False),
        ("订单金额达到多少需审批？", "满5万", "成本 ≥ 50000 元时需审批", False),
        ("金额阈值？", "满5万", "≥50000元时需审批", True),
        ("金额阈值？", "满5万", "金额≥50000元或数量>1件时需审批", False),
        ("金额阈值？", "满5万", "金额≥50000元且数量>1件时需审批", False),
        ("订单金额达到多少需要审批？", "5万元", "金额<50000元需审批", False),
        ("订单金额达到多少需要审批？", "5万元", "金额≥50000元需审批", True),
        ("数量上限？", "12件", "数量>12件", False),
        ("数量上限？", "12件", "每单最多12件", True),
        ("订单金额在哪个区间需要审批？", "满5万元且低于10万元",
         "成本≥50000元且金额<100000元需审批", False),
        ("订单金额在哪个区间需要审批？", "满5万元且低于10万元",
         "金额≥50000元且金额<100000元需审批", True),
        ("订单金额在哪个区间需要审批？", "满5万元且低于10万元",
         "成本≥50000元且成本<100000元需审批", False),
        ("金额阈值？", "满5万元", "金额达到 5 万美元时需审批", False),
        ("金额阈值？", "大于5.5万元", "金额超过55000元需审批", True),
        ("数量上限？", "不超过12件", "每单至多12件", True),
        ("数量上限？", "不超过12件", "每单少于12件", False),
        ("数量上限？", "不超过12件", "最多12笔", False),
        ("响应时限？", "24小时内", "须在1天以内响应", True),
        ("响应时限？", "24小时内", "须在24分钟内响应", False),
        ("响应时限？", "2个工作日内", "须在2日内响应", False),
        ("响应时限？", "2个工作日内", "响应时限不超过2工作日", True),
        ("审批阈值？", "满5万元且不少于3件", "金额达到5万元且至少2件", False),
        ("审批阈值？", "待定", "金额超过5万元需审批", False),
        ("审批阈值？", "已确认", "金额超过5万元需审批", False),
        ("审批流程有几层？", "按第 2 版执行", "金额超过5万元需审批", True),
        ("审批流程什么时间生效？", "2025年12月生效", "金额超过5万元需审批", True),
        ("审批流程什么时间生效？", "2025-12-25生效", "金额超过5万元需审批", True),
        ("审批流程用哪一版？", "按第2-3版执行", "金额超过5万元需审批", True),
        ("之前的订单是怎样的？", "当时有20件或30件", "金额超过5万元需审批", True),
        ("是否需要审批？", "同意", "金额超过5万元需审批", True),
    ],
)
def test_resolved_threshold_checks_value_unit_and_boundary(
    canvas: dict[str, Any], resolved: dict[str, Any],
    question: str, answer: str, statement: str, ready: bool,
) -> None:
    canvas["rules"][0]["statement"] = statement
    resolved.update(question=question, answer=answer)

    result = GateSummary.model_validate(gates.evaluate_gates(canvas, [resolved]))

    assert result.ready is ready
    if not ready:
        assert result.current_gate == "questions"
        assert result.blocking_count == 1
        gate = next(item for item in result.gates if item.key == "questions")
        (issue,) = gate.blocking
        assert issue.code == "exploration_question_answer_unapplied"
        assert issue.id == resolved["id"]
        assert issue.field == "statement"
        assert issue.target_name == "approval"
        assert "rules.approval.statement" in issue.message


@pytest.mark.parametrize(
    ("answer", "statement", "ready"),
    [
        ("金额满5万且数量不少于3件", "数量≥3件并且订单金额≥50000元需审批", True),
        ("金额满5万且数量不少于3件", "金额≥50000元或数量≥3件需审批", False),
        ("金额满5万或数量不少于3件", "Order.amount>=50000元 OR quantity>=3件", True),
        ("金额满5万或数量不少于3件", "amount>=50000元 AND quantity>=3件", False),
        ("满5万元且不少于3件", "金额达到5万元且至少3件", True),
        ("金额满5万且成本超过3万", "成本>30000元 && amount≥50000元", True),
        ("金额满5万且成本超过3万", "成本≥50000元且金额>30000元", False),
        ("税额满5万且折扣超过3万", "折扣≥50000元且税额>30000元", False),
        ("税额满5万元", "折扣≥50000元", False),
        ("税额满5万元", "税额≥50000元", True),
        ("tax_amount满5万元", "Order.amount≥50000元", False),
        ("税额满5万元且折扣超过3万元", "折扣>30000元且税额≥50000元", True),
        ("金额满5万且数量≥3", "数量≥3元且金额≥50000元", False),
        ("金额满5万且数量≥3", "数量≥3且金额≥50000元", True),
        ("金额满5万且数量≥3件", "金额≥5万USD且数量≥3件", False),
        ("金额满5万且成本满5万", "金额≥50000元", False),
        ("金额满5万且成本满5万", "金额≥50000元且金额≥50000元", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3笔", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3件且成本>1万元", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3件或客户为会员", False),
        ("金额满5万且数量不少于3件", "金额≥5万，数量≥3件", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3件无需审批", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3件无需主管审批", False),
        ("金额满5万且数量不少于3件", "金额≥5万且数量≥3件不审批", False),
        ("金额满5万元且数量不少于3件", "金额≥50000元且数量≥3件时不进行审批", False),
        ("金额满5万元且数量不少于3件", "金额≥50000元且数量≥3件时不应审批", False),
        ("金额满5万元且数量不少于3件", "金额≥50000元且数量≥3件时不一定审批", False),
        ("金额满5万元且数量不少于3件", "金额≥50000元且数量≥3件需审批，否则免审批", True),
        ("金额满5万元且数量不少于3件", "金额≥50000元且数量≥3件免审批，否则需审批", False),
        ("金额满5万且数量不少于3件无需审批", "金额≥5万且数量≥3件免审批", True),
        ("金额满5万且数量不少于3件无需审批", "金额≥5万且数量≥3件需审批", False),
        ("金额满5万", "金额≥50000公斤时需审批", False),
        ("金额满5万", "并非金额满5万就需审批", False),
        ("金额满5万", "金额≥50000元不需要审批", False),
        ("金额不等于5万元", "金额=50000元", False),
        ("金额不等于5万元", "金额!=50000元", True),
        ("金额满5万且小于10万", "金额<100000元且金额≥50000元", True),
        ("金额满5万且小于10万", "金额≥50000元且金额≤100000元", False),
        ("金额满5万且小于10万", "金额≥50000元或金额<100000元", False),
        ("金额满5万且小于10万", "金额≥50000元且成本<100000元", False),
        ("5万元≤金额<10万元", "金额满5万且小于10万元", True),
        ("金额5万元（含）至10万元（不含）", "5万元≤金额<10万元", True),
        ("金额5万元（含）至10万元（不含）", "5万元<金额<10万元", False),
        ("金额5万元（含）至10万元（不含）", "金额≥50000元（不含）且金额<100000元（含）", False),
        ("金额5万元（含）至10万元（不含）", "金额≥50000元（含）且金额<100000元（不含）", True),
        ("金额满5万且低于10万且数量≥3件", "金额<10万且数量≥3件且金额满5万", True),
    ],
)
def test_rule_conditions_bind_fields_logic_ranges_and_approval(
    canvas: dict[str, Any], resolved: dict[str, Any],
    answer: str, statement: str, ready: bool,
) -> None:
    quantity = {"name": "quantity", "display_name": "数量", "type_hint": "integer"}
    canvas["objects"][0]["attributes"].append(quantity)
    canvas["rules"][0]["statement"] = statement
    resolved.update(question="哪些条件下需要审批？", answer=answer)

    result = gates.evaluate_gates(canvas, [resolved])

    assert result["ready"] is ready
    if not ready:
        assert result["current_gate"] == "questions"
        assert "rules.approval.statement" in gates.prompt_summary(result)


@pytest.mark.parametrize(
    ("answer", "reason"),
    [
        ("金额5万到10万元", "边界"),
        ("金额5-10万元", "边界"),
        ("每单5-10件", "边界"),
        ("金额满10万且低于5万", "边界"),
        ("金额满5万且低于5万", "边界"),
        ("金额满10万元且低于5万元且数量≥3件", "边界"),
        ("金额低于5万元且数量≥3件且金额满10万元", "边界"),
        ("金额满5万，数量不少于3件", "且"),
        ("金额满5万且数量不少于3件或成本超过2万", "且"),
        ("非（金额满5万且数量不少于3件）", "否定"),
        ("金额满5万且客户为会员", "非数值"),
    ],
)
def test_unverifiable_blocking_conditions_explain_what_to_clarify(
    canvas: dict[str, Any], resolved: dict[str, Any], answer: str, reason: str,
) -> None:
    canvas["rules"][0]["statement"] = answer
    resolved.update(question="审批条件？", answer=answer)
    result = gates.evaluate_gates(canvas, [resolved])

    assert not result["ready"]
    assert reason in gates.prompt_summary(result)
    resolved["kind"] = "advisory"
    assert gates.evaluate_gates(canvas, [resolved])["ready"]
    resolved.update(kind="blocking", target={})
    assert gates.evaluate_gates(canvas, [resolved])["ready"]


@pytest.mark.parametrize(
    ("target", "question", "answer", "ready"),
    [
        ({"kind": "rules", "id": 1}, "金额阈值？", "满5万", False),
        ({"kind": "rules", "id": "2"}, "金额阈值？", "满5万", True),
        ({"kind": "rules", "name": "missing"}, "金额阈值？", "满5万", False),
        ({"kind": "objects", "name": "Order", "field": "amount"}, "金额阈值？", "满5万", False),
        ({"kind": "objects", "name": "Order", "field": "cost"}, "金额阈值？", "满5万", True),
        ({"kind": "objects", "name": "Order"}, "主键是哪个字段？", "订单号", True),
        ({"kind": "objects", "name": "Order"}, "主键是哪个字段？", "主键为 cost", False),
        ({"kind": "objects", "name": "Order"}, "主键是哪个字段？", "cost 作为主键", False),
        ({"kind": "objects", "id": 1, "field": "key_attribute"}, "主键？", "order_id", True),
        ({"kind": "objects", "id": 1, "field": "status"}, "状态取值？", "已确认、草稿", True),
        ({"kind": "objects", "id": 1, "field": "status"}, "状态取值？", "已确认、作废", False),
        ({"kind": "objects", "id": 1, "field": "status.enum"}, "状态？", "草稿、取消", False),
        ({"kind": "objects", "id": 1, "field": "status"}, "状态？", "已确认", True),
        ({"kind": "objects", "name": "Order"}, "金额阈值？", "满5万", True),
        ({}, "金额阈值？", "满5万", True),
    ],
)
def test_evidence_is_scoped_to_an_identifiable_field(
    canvas: dict[str, Any], resolved: dict[str, Any], target: dict[str, Any],
    question: str, answer: str, ready: bool,
) -> None:
    resolved.update(target=target, question=question, answer=answer)
    result = gates.evaluate_gates(canvas, [resolved])

    assert result["ready"] is ready
    if target.get("name") == "missing":
        assert "未找到目标元素" in gates.prompt_summary(result)


@pytest.mark.parametrize(
    ("applies_to", "statement", "ready"),
    [
        ("approve_order", "订单金额 ≥ 50000 元时必须审批", True),
        ("approve_order", "订单金额 ≥ 30000 元时必须审批", False),
        ("approve_order", "订单金额 > 50000 元时必须审批", False),
        ("Order", "订单金额满5万元时必须审批", True),
        ("Order", "Order.amount >= 50,000 元", True),
        ("Order", "成本 ≥ 50000 元时必须审批", False),
        ("Order", "tax_amount >= 50000元", False),
        ("Order", "Refund.amount >= 50000元", False),
        ("Order", "订单金额 > 50000 元或成本 ≥ 50000 元时审批", False),
        ("Order", "订单金额 ≥ 50000 元或成本 ≥ 50000 元时审批", False),
        ("Order", "订单金额 ≥ 50000 元且数量 > 1 件时审批", False),
        ("Refund", "退款金额 ≥ 50000 元时审批", False),
        ("approve_refund", "退款金额 ≥ 50000 元时审批", False),
        ("", "订单金额 ≥ 50000 元时必须审批", False),
    ],
)
def test_order_amount_threshold_must_apply_to_the_order_or_its_behavior(
    canvas: dict[str, Any], resolved: dict[str, Any],
    applies_to: str, statement: str, ready: bool,
) -> None:
    canvas["objects"].append({**canvas["objects"][0], "name": "Refund"})
    canvas["behaviors"] = [
        {"name": "approve_order", "object": "Order", "actor": "buyer"},
        {"name": "approve_refund", "object": "Refund", "actor": "buyer"},
    ]
    canvas["rules"] = []
    resolved["question"] = "大额订单的金额门槛是多少？"
    resolved["answer"] = "≥50000元"
    resolved["target"] = {"kind": "objects", "name": "Order", "field": "amount"}
    assert not gates.evaluate_gates(canvas, [resolved])["ready"]
    rule = {
        "name": "large_order_approval",
        "kind": "approval",
        "applies_to": applies_to,
        "statement": statement,
    }
    canvas["rules"].append(rule)
    assert gates.evaluate_gates(canvas, [resolved])["ready"] is ready


def test_duplicate_display_names_require_an_unambiguous_field(
    canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    second = {"name": "tax_amount", "display_name": "金额", "type_hint": "decimal"}
    canvas["objects"][0]["attributes"].append(second)
    canvas["rules"][0]["statement"] = "金额≥50000元时审批"
    resolved["target"] = {"kind": "objects", "name": "Order", "field": "amount"}

    blocked = gates.evaluate_gates(canvas, [resolved])
    assert not blocked["ready"] and "技术名" in gates.prompt_summary(blocked)
    canvas["rules"][0]["statement"] = "Order.tax_amount≥50000元时审批"
    assert not gates.evaluate_gates(canvas, [resolved])["ready"]
    canvas["rules"][0]["statement"] = "Order.amount≥50000元时审批"
    assert gates.evaluate_gates(canvas, [resolved])["ready"]

    resolved.update(target={"kind": "rules", "name": "approval"}, answer="金额满5万元")
    blocked = gates.evaluate_gates(canvas, [resolved])
    assert not blocked["ready"] and "技术名" in gates.prompt_summary(blocked)
    resolved["answer"] = "amount满5万元"
    assert gates.evaluate_gates(canvas, [resolved])["ready"]


def test_related_behavior_input_must_not_replace_the_object_field(
    canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    tax = {"name": "tax_amount", "display_name": "金额", "type_hint": "decimal"}
    approval = {"name": "approve", "object": "Order", "actor": "buyer", "inputs": [tax]}
    canvas["behaviors"] = [approval]
    resolved["target"] = {"kind": "objects", "name": "Order", "field": "amount"}
    rule = canvas["rules"][0]
    rule.update(applies_to="approve", statement="金额≥50000元时需审批")
    blocked = gates.evaluate_gates(canvas, [resolved])
    assert not blocked["ready"] and "技术名" in gates.prompt_summary(blocked)
    rule["statement"] = "approve.tax_amount≥50000元时需审批"
    assert not gates.evaluate_gates(canvas, [resolved])["ready"]
    rule["statement"] = "Order.amount≥50000元时需审批"
    assert gates.evaluate_gates(canvas, [resolved])["ready"]


@pytest.mark.parametrize(
    ("target_kind", "evidence", "ready"),
    [
        ("objects", "Order.amount≥50000元", True),
        ("objects", "approve.amount≥50000元", False),
        ("objects", "amount≥50000元", False),
        ("objects", "金额≥50000元", False),
        ("behaviors", "approve.amount≥50000元", True),
        ("behaviors", "Order.amount≥50000元", False),
        ("behaviors", "≥50000元", True),
        ("behaviors", "amount≥50000元", True),
        ("behaviors", "金额≥50000元", True),
        ("rules", "approve.amount<30000元且Order.amount≥50000元", True),
        ("rules", "Order.amount<30000元且approve.amount≥50000元", False),
        ("rules", "amount<30000元且Order.amount≥50000元", False),
        ("rules", "金额<30000元且Order.amount≥50000元", False),
    ],
)
def test_identical_object_and_behavior_names_keep_their_owner(
    canvas: dict[str, Any], resolved: dict[str, Any],
    target_kind: str, evidence: str, ready: bool,
) -> None:
    amount = {"name": "amount", "display_name": "金额", "type_hint": "decimal"}
    behavior = {"name": "approve", "object": "Order", "actor": "buyer", "inputs": [amount]}
    canvas["behaviors"] = [behavior]
    canvas["rules"][0]["applies_to"] = "approve"
    if target_kind == "behaviors":
        resolved["target"] = {"kind": "behaviors", "name": "approve", "field": "inputs.amount"}
        amount["notes"] = evidence
    else:
        canvas["rules"][0]["statement"] = evidence
        if target_kind == "objects":
            resolved["target"] = {"kind": "objects", "name": "Order", "field": "amount"}
        else:
            resolved["answer"] = "Order.amount满5万元且approve.amount低于3万元"

    result = gates.evaluate_gates(canvas, [resolved])
    assert result["ready"] is ready
    if not ready:
        assert result["current_gate"] == "questions"


def test_behavior_threshold_cannot_be_satisfied_by_a_different_field(
    canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    behavior = {
        "name": "approve_order",
        "object": "Order",
        "actor": "buyer",
        "trigger": "提交订单后24小时内",
        "constraints": ["超过24小时视为超时"],
    }
    canvas["behaviors"] = [behavior]
    resolved["question"] = "审批时限多久？"
    resolved["answer"] = "24小时内"
    resolved["target"] = {"kind": "behaviors", "name": "approve_order", "field": "constraints"}
    assert not gates.evaluate_gates(canvas, [resolved])["ready"]

    behavior["constraints"] = ["审批用时不得超过1天"]
    assert gates.evaluate_gates(canvas, [resolved])["ready"]


def test_compound_decision_is_rechecked_in_ledger_after_canvas_patch(
    monkeypatch: pytest.MonkeyPatch, canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    db = AsyncMock(spec=AsyncSession)
    context_id = uuid4()
    resolved["target"] = {"kind": "objects", "name": "Order", "field": "amount"}
    resolved["answer"] = "金额满5万且成本超过3万元需审批"
    record = OntologyExplorationQuestionRecord(**{**resolved, "id": UUID(resolved["id"])})
    questions = AsyncMock(return_value=[record])
    monkeypatch.setattr(service, "_questions", questions)
    canvas["objects"][0]["attributes"][1]["notes"] = "满5万元"
    canvas["behaviors"] = [{"name": "approve", "object": "Order", "actor": "buyer"}]
    canvas["rules"][0].update(statement="成本超过3万元需审批", applies_to="approve")
    canvas["rules"][1].update(statement=resolved["answer"], applies_to="")

    readiness, (row,) = asyncio.run(service.question_ledger(db, context_id, canvas))
    assert not readiness["ready"] and row["status"] == "resolved"
    assert row["id"] == resolved["id"] and row["answer"] == resolved["answer"]
    assert "同一条规则" in row["gate_issue"] and "且" in row["gate_issue"]

    patch = {"name": "approval", "statement": "成本>30000元且Order.amount≥50000元时审批"}
    corrected = canvas_ops.merge_elements(canvas, "rules", [patch])
    readiness, (row,) = asyncio.run(service.question_ledger(db, context_id, corrected))
    assert readiness["ready"] and "gate_issue" not in row
    assert row["id"] == resolved["id"] and row["status"] == "resolved"
    assert questions.await_count == 2
    db.add.assert_not_called()
    db.flush.assert_not_awaited()


def test_separate_behavior_constraints_cannot_prove_a_compound_decision(
    canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    behavior = {
        "name": "approve", "actor": "buyer", "object": "Order",
        "constraints": ["金额满5万元", "成本满2万元"],
    }
    canvas["behaviors"] = [behavior]
    resolved["target"] = {"kind": "behaviors", "name": "approve", "field": "constraints"}
    resolved["answer"] = "金额满5万或成本满2万"
    assert not gates.evaluate_gates(canvas, [resolved])["ready"]
    behavior["constraints"] = ["金额满5万元或者成本满2万元"]
    assert gates.evaluate_gates(canvas, [resolved])["ready"]


def test_open_and_advisory_questions_keep_their_previous_behavior(
    canvas: dict[str, Any], resolved: dict[str, Any],
) -> None:
    questions = [
        {**resolved, "status": "dismissed"},
        {**resolved, "kind": "advisory"},
        {**resolved, "status": "open", "kind": "advisory"},
        {**resolved, "status": "open"},
    ]
    result = gates.evaluate_gates(canvas, questions)

    gate = next(item for item in result["gates"] if item["key"] == "questions")
    assert [issue["code"] for issue in gate["blocking"]] == ["exploration_question_open"]
    assert [issue["code"] for issue in gate["advisory"]] == ["exploration_question_open"]


@pytest.mark.parametrize("action", ["document", "draft", "apply"])
@pytest.mark.parametrize("compound", [False, True])
def test_writes_recheck_answers_before_mutating(
    monkeypatch: pytest.MonkeyPatch,
    action: str,
    compound: bool,
    canvas: dict[str, Any],
    resolved: dict[str, Any],
) -> None:
    db = AsyncMock(spec=AsyncSession)
    if compound:
        resolved["answer"] = "金额满5万且成本超过3万元"
        canvas["rules"][0]["statement"] = "金额满5万或成本超过3万元"
    user_id, workspace_id = uuid4(), uuid4()
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="采购", version_id=uuid4(), version_number="1.0",
        canvas=canvas,
    )
    context = SessionContextRecord(id=uuid4(), state=state.model_dump(mode="json"))
    record = OntologyExplorationQuestionRecord(**{**resolved, "id": UUID(resolved["id"])})
    questions = AsyncMock(return_value=[record])
    monkeypatch.setattr(service, "_questions", questions)
    fingerprint = canvas_ops.canvas_fingerprint(canvas)
    doc = OntologyExplorationDocumentRecord(
        id=uuid4(), canvas_fingerprint=fingerprint, markdown="文档",
    )
    monkeypatch.setattr(service, "_require_current_document", AsyncMock(return_value=doc))
    if action == "document":
        call = service.generate_document(db, context, user_id)
    elif action == "draft":
        call = service.generate_draft(db, context, user_id, workspace_id=workspace_id)
    else:
        draft = OntologyExplorationDraftRecord(
            id=uuid4(), status="pending", document_id=doc.id, canvas_fingerprint=fingerprint,
            document_fingerprint=sha256_text(canonical_json(doc.markdown)),
        )
        db.scalars.return_value = Mock()
        db.scalars.return_value.first.return_value = draft
        call = service.apply_draft(db, context, user_id, workspace_id, draft.id)

    with pytest.raises(AgentException) as caught:
        asyncio.run(call)

    assert caught.value.error_code == "exploration_gates_blocked"
    assert caught.value.details["blocking_count"] == 1
    if action == "document":
        assert caught.value.details["gates"][0]["blocking"][0]["id"] == resolved["id"]
    questions.assert_awaited_once_with(db, context.id)
    db.refresh.assert_awaited_once_with(context, with_for_update={"key_share": True})
    db.add.assert_not_called()
    db.execute.assert_not_awaited()
    db.flush.assert_not_awaited()


@pytest.mark.parametrize("forced", [True, False])
@pytest.mark.parametrize("compound", [False, True])
def test_document_records_unapplied_answers_only_when_forced(
    monkeypatch: pytest.MonkeyPatch,
    canvas: dict[str, Any],
    resolved: dict[str, Any],
    forced: bool,
    compound: bool,
) -> None:
    db = AsyncMock(spec=AsyncSession)
    db.scalar.return_value = 0

    def assign_document_id(document: OntologyExplorationDocumentRecord) -> None:
        document.id = uuid4()

    db.add.side_effect = assign_document_id
    if compound:
        resolved["answer"] = "金额满5万且成本超过3万元"
        connector = "或" if forced else "且"
        canvas["rules"][0]["statement"] = f"金额满5万元{connector}成本超过3万元需审批"
    elif not forced:
        canvas["rules"][0]["statement"] = "订单金额 ≥ 50000 元时必须审批"
    state = ExplorationState(
        ontology_id=uuid4(), ontology_name="采购", version_id=uuid4(), version_number="1.0",
        canvas=canvas,
    )
    context = SessionContextRecord(id=uuid4(), state=state.model_dump(mode="json"))
    record = OntologyExplorationQuestionRecord(**{**resolved, "id": UUID(resolved["id"])})
    questions = AsyncMock(return_value=[record])
    monkeypatch.setattr(service, "_questions", questions)

    document = asyncio.run(service.generate_document(db, context, uuid4(), force=forced))

    questions.assert_awaited_once_with(db, context.id)
    assert document.forced is forced
    assert resolved["question"] in document.markdown
    if forced:
        assert document.failed_gates[0]["blocking"][0]["id"] == resolved["id"]
        assert "rules.approval.statement" in document.markdown
        assert "满5万" in document.markdown
    else:
        assert document.failed_gates == []
        assert "未通过的质量门" not in document.markdown
