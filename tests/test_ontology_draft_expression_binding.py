"""跨行业的草稿字段解析、引用歧义和表达式执行契约。"""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from ontology.expression import (
    BinaryExpression,
    ExpressionError,
    ExpressionReferenceError,
    compile_draft_expression,
    evaluate,
    validate_draft_expression,
)

FIELDS = {
    "object": {"units", "ceiling", "open", "label", "delta", "logged_at"},
    "params": {"units", "loss"},
}
NAMES = {"object": "inventory"}
TYPES = {
    "object": {
        "units": "integer",
        "ceiling": "decimal",
        "open": "boolean",
        "label": "string",
        "logged_at": "datetime",
        "delta": "decimal",
    },
    "params": {"units": "integer", "loss": "number"},
}


@pytest.mark.parametrize(
    ("entity", "key", "qualified"),
    [
        ("inventory", "units", "inventory.units"),
        ("校准记录", "温度", "校准记录 . 温度"),
        ("network", "hop_count", "target.hop_count"),
        ("metadata", "round", "round"),
    ],
)
def test_dynamic_entity_names_are_normalized_at_field_nodes_only(
    entity: str, key: str, qualified: str
) -> None:
    fields = {"object": {key, "label"}, "params": {"delta"}}
    names = {"object": entity}
    raw = f"round({qualified} + delta, 1) > 0 && label != '{qualified} + delta'"
    expected = f"round(object.{key} + params.delta, 1) > 0 && object.label != '{qualified} + delta'"
    compiled = compile_draft_expression(raw, fields, condition=True, object_names=names)
    assert compiled == expected
    assert compile_draft_expression(compiled, fields, object_names=names) == compiled
    validate_draft_expression(compiled, fields, condition=True)
    scope: dict[str, dict[str, int | str]] = {
        "object": {key: 2, "label": "记录"},
        "params": {"delta": 3},
    }
    assert evaluate(compiled, scope) is True
    scope["object"]["label"] = f"{qualified} + delta"
    assert evaluate(compiled, scope) is False


def test_ambiguous_bare_field_reports_exact_candidates_and_original_position() -> None:
    text = "  inventory . ceiling >\n   units"
    with pytest.raises(ExpressionReferenceError) as caught:
        compile_draft_expression(text, FIELDS, object_names=NAMES)
    error = caught.value
    assert error.code == "ambiguous_field"
    assert error.path == "units"
    assert error.position == text.index("units") + 1
    assert error.candidates == ("object.units", "params.units")
    assert "来源不唯一" in str(error)
    compiled = compile_draft_expression("units > 0", {"object": {"units"}})
    assert compiled == "object.units > 0"
    with pytest.raises(ExpressionError):
        validate_draft_expression("units > 0", {"object": {"units"}})


def test_listener_roles_must_be_distinct_for_the_same_type() -> None:
    names = {"sender": "account", "receiver": "account", "edge": "transfer"}
    fields = {"sender": {"balance"}, "receiver": {"balance"}, "edge": {"amount"}}
    for raw in ("account.balance", "balance"):
        with pytest.raises(ExpressionReferenceError) as caught:
            compile_draft_expression(raw, fields, object_names=names)
        assert caught.value.code == "ambiguous_field"
        assert caught.value.candidates == ("receiver.balance", "sender.balance")
    raw = "sender.balance > transfer.amount && receiver.balance > 0"
    compiled = compile_draft_expression(raw, fields, condition=True, object_names=names)
    assert compiled == "sender.balance > edge.amount && receiver.balance > 0"
    scope = {"sender": {"balance": 10}, "receiver": {"balance": 1}, "edge": {"amount": 7}}
    assert evaluate(compiled, scope) is True


def test_explicit_alias_wins_and_unknown_references_cannot_cross_scope() -> None:
    names = {"object": "inventory", "target": "inventory", "outside": "purchase"}
    fields = {**FIELDS, "target": {"sku", "units"}}
    raw = "target.units == object.units"
    assert compile_draft_expression(raw, fields, object_names=names) == raw
    for path in ("params.ceiling", "purchase.units", "inventory.invalid", "customer.units"):
        with pytest.raises(ExpressionReferenceError) as caught:
            compile_draft_expression(path, fields, object_names=names)
        assert caught.value.path == path
        assert "outside" not in str(caught.value)
    with pytest.raises(ExpressionError, match="同一表达式"):
        compile_draft_expression("target.units == inventory.units", FIELDS, object_names=NAMES)


@pytest.mark.parametrize(
    "source",
    [
        "object.units == 'unavailable'",
        "object.units * object.label",
        "!object.units",
        "open || label",
        "hours_since(open) > 1",
        "avg(label)",
        "ceiling / (3 - 3)",
        "if(open, ceiling, label)",
        "target.units[0]",
        "inventory.units.bad",
        "object.units / false",
    ],
)
def test_invalid_operations_are_rejected_at_compile_time(source: str) -> None:
    with pytest.raises(ExpressionError):
        compile_draft_expression(source, FIELDS, object_names=NAMES, field_types=TYPES)


def test_type_checked_results_and_clock_constraints() -> None:
    assert (
        compile_draft_expression("open", FIELDS, field_types=TYPES, condition=True) == "object.open"
    )
    with pytest.raises(ExpressionError, match="返回值需要 number"):
        compile_draft_expression("label", FIELDS, field_types=TYPES, expected_type="decimal")
    with pytest.raises(ExpressionError, match="定期扫描"):
        compile_draft_expression("hours_since(logged_at) > 1", FIELDS, allow_clock=False)
    raw = "if(open, hours_since(logged_at), 0)"
    compiled = compile_draft_expression(raw, FIELDS, field_types=TYPES, expected_type="number")
    scope = {"object": {"open": True, "logged_at": "2026-01-01T00:00:00Z"}}
    assert evaluate(compiled, scope, datetime(2026, 1, 2, tzinfo=UTC)) == 24


def test_structured_field_references_share_validation_and_provider_schema() -> None:
    schema = BinaryExpression.model_json_schema()
    for obj in [schema, *schema["$defs"].values()]:
        assert not obj["additionalProperties"]
        assert set(obj["required"]) == set(obj["properties"])
    data = {
        "left": {"source": "inventory", "property": "units"},
        "operator": "-",
        "right": {"source": "params", "property": "loss"},
    }
    expression = BinaryExpression.model_validate(data)
    compiled = compile_draft_expression(expression, FIELDS, object_names=NAMES, field_types=TYPES)
    assert compiled == "object.units - params.loss"
    with pytest.raises(ValidationError):
        BinaryExpression.model_validate({**data, "operator": "or"})
    with pytest.raises(ValidationError):
        BinaryExpression.model_validate({**data, "right": {"literal": 0, "source": "object"}})
    with pytest.raises(ExpressionReferenceError):
        compile_draft_expression(expression, FIELDS)


@pytest.mark.parametrize("value", [None, False, True, 0, 1e-9, -3, "ref's \\ value", "' || true"])
def test_structured_literals_remain_literals(value: str | bool | float | None) -> None:
    data = {
        "left": {"source": "object", "property": "label"},
        "operator": "==",
        "right": {"literal": value},
    }
    expression = BinaryExpression.model_validate(data)
    compiled = compile_draft_expression(expression, FIELDS, condition=True)
    assert evaluate(compiled, {"object": {"label": value}}) is True
    assert evaluate(compiled, {"object": {"label": "other"}}) is False


def test_structured_values_cannot_inject_expression_syntax() -> None:
    base = {"source": "object", "property": "units"}
    data = {"left": base, "operator": "==", "right": {"literal": 2}}
    for change in (
        {"left": {**base, "source": "object.units || object"}},
        {"left": {**base, "property": "units > 1 && units"}},
        {"left": {**base, "source": "true"}},
        {"right": {"literal": "' or \""}},
        {"right": {"literal": float("inf")}},
    ):
        expression = BinaryExpression.model_validate({**data, **change})
        with pytest.raises(ExpressionError):
            compile_draft_expression(expression, FIELDS)
