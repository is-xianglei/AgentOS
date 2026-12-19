from authorization.catalog import Permission
from authorization.endpoints import required_permission


def test_mapping_suggestions_endpoint_requires_ontology_read() -> None:
    assert required_permission("ontology.mapping_suggestions.api", "mapping_suggestions") == Permission.ONTOLOGY_READ
