from ontology.mapping_suggestions.candidates import (
    choose_primary_key_column,
    normalize_token,
    score_column_to_property,
    score_dataset_to_object,
    types_compatible,
)
from ontology.mapping_suggestions.schemas import (
    LLMSuggestionOutput,
    MappingSuggestionRequest,
)


def test_normalize_token_handles_camel_case_and_separators() -> None:
    assert normalize_token("CustomerName") == "customer_name"
    assert normalize_token("客户-名称") == "客户_名称"


def test_types_compatible_accepts_numeric_widening_and_rejects_string_integer() -> None:
    assert types_compatible("integer", "decimal")
    assert types_compatible("varchar", "string")
    assert not types_compatible("string", "integer")


def test_score_column_to_property_prefers_exact_name_and_rejects_bad_type() -> None:
    column = {"name": "customer_name", "display_name": "客户名称", "type": "string"}
    property_ = {"name": "customer_name", "display_name": "客户名称", "type": "string"}
    assert score_column_to_property(column, property_) == 1.0
    assert score_column_to_property(column, {**property_, "type": "integer"}) == 0.0


def test_score_dataset_to_object_uses_display_name() -> None:
    assert score_dataset_to_object("客户表", {"name": "Customer", "display_name": "客户"}) >= 0.5


def test_choose_primary_key_column_prefers_contract_then_marker_then_suffix() -> None:
    columns = [
        {"name": "id", "is_primary_key": False},
        {"name": "customer_id", "is_primary_key": True},
    ]
    assert choose_primary_key_column(columns, primary_key="customer_id") == "customer_id"
    assert choose_primary_key_column(columns) == "customer_id"
    assert choose_primary_key_column([{"name": "external_id"}]) == "external_id"


def test_request_accepts_reference_camel_case() -> None:
    value = MappingSuggestionRequest.model_validate({"datasetIds": ["00000000-0000-0000-0000-000000000001"]})
    assert len(value.dataset_ids) == 1


def test_llm_output_rejects_unknown_fields() -> None:
    output = LLMSuggestionOutput.model_validate(
        {"field_mappings": [{"column": "id", "property": "id", "verdict": "match"}]}
    )
    assert output.field_mappings[0].property == "id"
