"""实例包校验和业务键重建的纯逻辑回归，实际写库由本体往返集成测试覆盖。"""

from typing import Any
from uuid import uuid7

import pytest
from pydantic import JsonValue, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from core.errors import AgentException
from ontology import snapshot as snap
from ontology_runtime.portable_instances import remap_instances
from ontology_runtime.schemas import PortableInstances, PortableLinkInstance, PortableObjectInstance
from ontology_runtime.service import OntologyRuntimeService


@pytest.fixture
def snapshot() -> dict[str, Any]:
    return {
        "object_types": [
            {
                "id": "order",
                "primary_key": "code",
                "properties": [
                    {"name": "code"},
                    {"name": "memo"},
                    {"name": "buyer", "type": "reference", "reference_type": "customer"},
                ],
            },
            {"id": "customer", "primary_key": "uid", "properties": [{"name": "uid"}]},
        ],
        "link_types": [
            {"id": "buys", "source_object_type_id": "customer", "target_object_type_id": "order"},
        ],
    }


@pytest.fixture
def instances() -> PortableInstances:
    values: dict[str, JsonValue] = {"code": "700", "memo": "c", "buyer": "c"}
    order = PortableObjectInstance(
        instance_key="o",
        object_type_id="order",
        primary_key_value="700",
        properties=values,
        computed={"discount": None},
        external_id="data:700",
        source="pipeline",
    )
    customer = PortableObjectInstance(
        instance_key="c",
        object_type_id="customer",
        primary_key_value='{"region":"01","uid":"42"}',
        composite_key=True,
        properties={"uid": 42, "detail": [True, 1, None]},
        source="action",
    )
    link = PortableLinkInstance(
        link_key="l",
        link_type_id="buys",
        source_instance_key="c",
        target_instance_key="o",
        properties={"price": 0.5},
    )
    return PortableInstances(objects=[order, customer], links=[link])


def test_remap_instances(snapshot: dict[str, Any], instances: PortableInstances) -> None:
    second = instances.links[0].model_copy(update={"link_key": "l2", "properties": {"price": 1}})
    instances.links.append(second)
    OntologyRuntimeService(AsyncSession()).validate_instances(snapshot, instances)
    ontology_id = uuid7()
    id_map = {"order": "order2", "customer": "customer2", "buys": "buys2", "data": "data2"}
    rewritten = snap.remap_references(snapshot, id_map)
    rewritten["mappings"] = [{"curated_dataset_id": "data2"}]
    objects, links = remap_instances(ontology_id, rewritten, instances, id_map)
    order_key = snap.instance_key(ontology_id, "order2", "code:700")
    identity = snap.primary_key_identity({"region": "01", "uid": 42})
    customer_key = snap.instance_key(ontology_id, "customer2", identity)
    assert objects[0]["instance_key"] == order_key
    assert objects[0]["properties"] == {"code": "700", "memo": "c", "buyer": customer_key}
    assert objects[0]["external_id"] == "data2:700"
    assert objects[0]["computed"] == {"discount": None}
    assert objects[1]["source"] == "action"
    assert objects[1]["instance_key"] == customer_key
    assert objects[1]["properties"] == instances.objects[1].properties
    assert len({link["link_key"] for link in links}) == 2
    assert links[0]["link_key"] == snap.link_key(ontology_id, "buys2", customer_key, order_key)
    assert [link["properties"]["price"] for link in links] == [0.5, 1]
    assert all(link["source_instance_key"] == customer_key for link in links)
    assert all(link["target_instance_key"] == order_key for link in links)
    assert instances.objects[0].properties["buyer"] == "c"


def test_invalid_instance_references(
    snapshot: dict[str, Any], instances: PortableInstances
) -> None:
    instances.objects.append(instances.objects[0])
    instances.objects[1].primary_key_value = "invalid"
    instances.links.append(instances.links[0].model_copy(update={"link_type_id": "unknown"}))
    instances.links[0].source_instance_key = "missing"
    instances.links[0].target_instance_key = "c"
    with pytest.raises(AgentException) as error:
        OntologyRuntimeService(AsyncSession()).validate_instances(snapshot, instances)
    assert error.value.status_code == 422
    assert error.value.error_code == "ontology_import_validation_failed"
    assert {item["path"] for item in error.value.details["errors"]} == {
        "instances.objects[1].primary_key_value",
        "instances.objects[2].instance_key",
        "instances.objects[2].primary_key_value",
        "instances.links[0].source_instance_key",
        "instances.links[0].target_instance_key",
        "instances.links[1].link_type_id",
        "instances.links[1].link_key",
    }


def test_unknown_object_and_empty_instance_set(
    snapshot: dict[str, Any], instances: PortableInstances
) -> None:
    runtime = OntologyRuntimeService(AsyncSession())
    runtime.validate_instances(snapshot, PortableInstances(objects=[], links=[]))
    instances.objects[0].object_type_id = "unknown"
    with pytest.raises(AgentException) as error:
        runtime.validate_instances(snapshot, instances)
    paths = {item["path"] for item in error.value.details["errors"]}
    assert "instances.objects[0].object_type_id" in paths
    assert "instances.links[0].target_instance_key" in paths


def test_instance_contract(instances: PortableInstances) -> None:
    assert PortableInstances.model_validate_json(instances.model_dump_json()) == instances
    with pytest.raises(ValidationError):
        PortableInstances.model_validate({"objects": []})
    raw = instances.model_dump()
    raw["objects"][0]["source_dataset_version_id"] = str(uuid7())
    with pytest.raises(ValidationError):
        PortableInstances.model_validate(raw)
