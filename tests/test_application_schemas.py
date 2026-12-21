from uuid import uuid4

import pytest
from pydantic import ValidationError

from application.schemas import ApplicationCreateRequest


def test_application_description_accepts_100_characters() -> None:
    description = "应" * 100
    request = ApplicationCreateRequest(
        name="测试应用",
        description=description,
        ontology_release_ids=[uuid4()],
    )

    assert request.description == description


def test_application_description_rejects_more_than_100_characters() -> None:
    with pytest.raises(ValidationError):
        ApplicationCreateRequest(
            name="测试应用",
            description="应" * 101,
            ontology_release_ids=[uuid4()],
        )
