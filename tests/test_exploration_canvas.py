"""业务画布的纯函数测试：增量合并、子项语义、CAS、投影与快照反向投影。"""

from __future__ import annotations

import pytest

from core.errors import AgentException
from ontology.exploration import canvas as canvas_ops


def test_empty_canvas_has_seven_collections():
    canvas = canvas_ops.empty_canvas()
    assert canvas["revision"] == 0
    assert set(canvas) == {"revision", *canvas_ops.CANVAS_KINDS}
    assert all(canvas[kind] == [] for kind in canvas_ops.CANVAS_KINDS)


def test_upsert_object_assigns_ids_and_defaults():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [
            {
                "name": "order",
                "display_name": "订单",
                "attributes": [
                    {"name": "order_no", "type_hint": "string", "required": True},
                ],
            }
        ],
    )
    assert canvas["revision"] == 1
    order = canvas["objects"][0]
    assert order["id"] == 1
    assert order["attributes"][0]["id"] == 1
    assert order["attributes"][0]["required"] is True
    assert order["relations"] == []


def test_upsert_existing_by_name_only_merges_provided_fields():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [{"name": "order", "attributes": [{"name": "amount", "type_hint": "decimal"}]}],
    )
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [{"name": "order", "display_name": "订单", "key_attribute": "amount"}],
    )
    order = canvas["objects"][0]
    assert canvas["revision"] == 2
    assert order["display_name"] == "订单"
    assert order["key_attribute"] == "amount"
    assert [item["name"] for item in order["attributes"]] == ["amount"]


def test_subitems_merge_by_id_and_delete_with_flag():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [
            {
                "name": "order",
                "attributes": [
                    {"name": "order_no"},
                    {"name": "amount"},
                ],
            }
        ],
    )
    order = canvas["objects"][0]
    first_id = order["attributes"][0]["id"]
    canvas = canvas_ops.merge_elements(
        canvas,
        "objects",
        [
            {
                "name": "order",
                "attributes": [
                    {"id": first_id, "required": True},
                    {"id": first_id + 1, "_delete": True},
                ],
            }
        ],
    )
    order = canvas["objects"][0]
    assert len(order["attributes"]) == 1
    assert order["attributes"][0]["name"] == "order_no"
    assert order["attributes"][0]["required"] is True


def test_explicit_empty_array_clears_subitems():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [{"name": "order", "attributes": [{"name": "order_no"}]}],
    )
    canvas = canvas_ops.merge_elements(canvas, "objects", [{"name": "order", "attributes": []}])
    assert canvas["objects"][0]["attributes"] == []


def test_duplicate_names_are_rejected_case_insensitively():
    with pytest.raises(AgentException) as exc:
        canvas_ops.merge_elements(
            canvas_ops.empty_canvas(),
            "objects",
            [{"name": "Order"}, {"name": "order"}],
        )
    assert exc.value.code == "exploration_canvas_invalid"


def test_stale_canvas_revision_is_a_conflict():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(), "objects", [{"name": "order"}]
    )
    with pytest.raises(AgentException) as exc:
        canvas_ops.merge_elements(
            canvas, "objects", [{"name": "customer"}], expected_revision=99
        )
    assert exc.value.code == "exploration_canvas_conflict"
    assert exc.value.details["canvas_version"] == 1


def test_remove_elements_by_id_or_name():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [{"name": "order"}, {"name": "customer"}],
    )
    canvas, removed = canvas_ops.remove_elements(canvas, "objects", ["order"])
    assert removed == [1]
    assert [item["name"] for item in canvas["objects"]] == ["customer"]
    assert canvas["revision"] == 2


def test_projection_fields_and_nested_pagination():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(),
        "objects",
        [
            {
                "name": "order",
                "display_name": "订单",
                "attributes": [{"name": "order_no"}, {"name": "amount"}],
            }
        ],
    )
    projected = canvas_ops.project_elements(
        canvas, kind="objects", fields=["id", "name"], offset=0, limit=1
    )
    assert projected["items"][0]["name"] == "order"
    assert "display_name" not in projected["items"][0]

    nested = canvas_ops.project_elements(
        canvas, kind="objects", nested_field="attributes", offset=1, limit=1
    )
    assert nested["total"] == 2
    assert nested["items"][0]["name"] == "amount"
    assert nested["items"][0]["element_name"] == "order"


def test_canvas_from_snapshot_projects_objects_links_and_actions():
    snapshot = {
        "object_types": [
            {
                "id": "1",
                "name": "order",
                "display_name": "订单",
                "primary_key": "order_no",
                "properties": [{"name": "order_no", "type": "string", "required": True}],
            },
            {
                "id": "2",
                "name": "customer",
                "display_name": "客户",
                "primary_key": "customer_id",
                "properties": [{"name": "customer_id", "type": "string"}],
            },
        ],
        "link_types": [
            {
                "id": "3",
                "name": "order_customer",
                "display_name": "归属于",
                "source_object_type_id": "1",
                "target_object_type_id": "2",
                "cardinality": "many-to-one",
            }
        ],
        "actions": [
            {
                "id": "4",
                "name": "approve_order",
                "display_name": "审核订单",
                "object_type_id": "1",
                "requires_approval": True,
                "parameters": [{"name": "reason"}],
            }
        ],
    }
    canvas = canvas_ops.canvas_from_snapshot(snapshot)
    order = next(item for item in canvas["objects"] if item["name"] == "order")
    assert order["key_attribute"] == "order_no"
    assert order["relations"][0]["target"] == "customer"
    assert order["relations"][0]["cardinality"] == "many-to-one"
    behavior = canvas["behaviors"][0]
    assert behavior["object"] == "order"
    assert behavior["needs_approval"] is True
    assert behavior["inputs"] == ["reason"]


def test_fingerprint_ignores_revision_but_not_content():
    canvas = canvas_ops.merge_elements(
        canvas_ops.empty_canvas(), "objects", [{"name": "order"}]
    )
    assert canvas_ops.canvas_fingerprint(canvas) == canvas_ops.canvas_fingerprint(
        {**canvas, "revision": 99}
    )
    changed = canvas_ops.merge_elements(
        canvas, "objects", [{"name": "order", "display_name": "订单"}]
    )
    assert canvas_ops.canvas_fingerprint(canvas) != canvas_ops.canvas_fingerprint(changed)
