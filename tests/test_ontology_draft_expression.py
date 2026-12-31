from datetime import UTC, datetime

import pytest

from ontology.expression import ExpressionError, evaluate, validate_draft_expression

FIELDS = {
    "": {"amount"},
    "object": {"status", "amount", "submitted_at", "名称"},
    "params": {"quantity", "amount"},
    "objects": {"amount"},
}


@pytest.mark.parametrize(
    "source",
    [
        "amount > 0",
        "object.amount >= params.amount && params.quantity > 0",
        "object.status === '待审批' and hours_since(object.submitted_at) >= 24",
        'contains(object.名称, "部门（总部）")',
        "not (object.status == '已审批' or object.status == '已撤销')",
        "if(params.quantity > 0, amount > 0, false)",
        "sum(objects.amount) > max(0, params.amount, 1)",
    ],
)
def test_draft_condition_accepts_field_predicates(source: str) -> None:
    validate_draft_expression(source, FIELDS, condition=True)


@pytest.mark.parametrize(
    "source",
    [
        "round(object.amount * params.quantity / 1.13, 2)",
        "if(object.status == '已审批', '可执行', '等待')",
        "coalesce(object.名称, '空值')",
        "now()",
        "amount",
        "false",
        "1 + 2 * 3",
    ],
)
def test_draft_value_can_be_a_function_field_or_constant(source: str) -> None:
    validate_draft_expression(source, FIELDS)


@pytest.mark.parametrize(
    "source",
    [
        "",
        " ",
        "object",
        "object.amount.bad",
        "object[params.amount]",
        "object.unknown",
        "record.status",
        "quantity",
        "params.quantity +",
        "params.quantity / (2 - 2)",
        "object.amount % 0",
        "object.status = '在职'",
        "unknown_function(params.amount)",
        "contains(object.名称)",
        "if(params.quantity > 1)",
        "now(params.amount)",
        "round(object.amount, 2, 3)",
        "params.amount > 0; drop",
        "(" * 550 + "amount" + ")" * 550,
        "x" * 2001,
    ],
)
def test_draft_validation_checks_names_syntax_and_signatures(source: str) -> None:
    with pytest.raises(ExpressionError):
        validate_draft_expression(source, FIELDS)


@pytest.mark.parametrize(
    "source",
    [
        "true",
        "false",
        "1 == 1",
        "contains('已审批', '审批')",
        "object.amount",
        "sum(objects.amount)",
        "amount * 2",
        "object.status == object.status",
        "round(amount, 2) != round((amount), 2)",
        "object.status == '在职' || 1 == 1",
        "false && params.amount > 5",
        "contains(object.名称, '')",
        "if(params.quantity > 0, true, true)",
    ],
)
def test_draft_condition_rejects_placeholders_and_non_boolean_values(source: str) -> None:
    with pytest.raises(ExpressionError):
        validate_draft_expression(source, FIELDS, condition=True)


def test_runtime_keeps_existing_value_and_member_semantics() -> None:
    scope = {
        "object": {"status": "在职", "items": [{"quantity": 2}, {"quantity": 3}]},
        "params": {"amount": "10"},
    }
    now = datetime(2026, 1, 2, tzinfo=UTC)
    assert evaluate("object.items[1].quantity", scope) == 3
    assert evaluate("object.missing", scope) is None
    assert evaluate("object.status + '员工'", scope) == "在职员工"
    assert evaluate("sum(object.items.quantity) * -2 + 18 / 3 % 4 - 1", scope) == -9
    assert evaluate("params.amount >= '9' && !false || false", scope) is True
    assert evaluate("days_since('2026-01-01')", scope, now) == 1
    with pytest.raises(ExpressionError, match="除数为 0"):
        evaluate("1 / 0", scope)
