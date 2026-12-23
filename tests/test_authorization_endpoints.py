from authorization.catalog import Permission
from authorization.endpoints import required_permission


def test_mapping_suggestions_endpoint_requires_ontology_read() -> None:
    assert required_permission("ontology.mapping_suggestions.api", "mapping_suggestions") == Permission.ONTOLOGY_READ


def test_sentinel_status_and_replay_permissions() -> None:
    module = "ontology_runtime.api"
    assert required_permission(module, "sentinel_cdc_status") == Permission.ONTOLOGY_READ
    assert required_permission(module, "replay_sentinel_event") == Permission.ONTOLOGY_EXECUTE
    assert required_permission(module, "run_sentinels") == Permission.ONTOLOGY_EXECUTE
    assert required_permission("ontology.api", "dynamic_sentinels") == Permission.ONTOLOGY_READ
    for name in ("upsert_dynamic_sentinel", "update_dynamic_sentinel"):
        assert required_permission("ontology.api", name) == Permission.ONTOLOGY_WRITE
    for name in ("set_dynamic_sentinel_state", "delete_dynamic_sentinel"):
        assert required_permission("ontology.api", name) == Permission.ONTOLOGY_MANAGE
    assert required_permission("ontology.api", "trial_dynamic_sentinel") == Permission.ONTOLOGY_EXECUTE
