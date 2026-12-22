import asyncio
from types import SimpleNamespace
from uuid import UUID, uuid4

from user.service import UserService


def test_list_user_briefs_by_ids_returns_display_name_and_profile_fields() -> None:
    named_user_id = uuid4()
    fallback_user_id = uuid4()
    requested_ids = [named_user_id, fallback_user_id]
    users = [
        SimpleNamespace(
            id=named_user_id,
            full_name="应用负责人",
            username="developer",
            email="developer@example.test",
            avatar_url="https://example.test/avatar.png",
        ),
        SimpleNamespace(
            id=fallback_user_id,
            full_name=None,
            username="backup-developer",
            email="backup@example.test",
            avatar_url=None,
        ),
    ]

    class FakeUserRepository:
        async def list_by_ids(self, user_ids: list[UUID]) -> list[SimpleNamespace]:
            assert user_ids == requested_ids
            return users

    service = UserService(None)
    service.repo = FakeUserRepository()

    briefs = asyncio.run(service.list_user_briefs_by_ids(requested_ids))

    assert [brief.name for brief in briefs] == ["应用负责人", "backup-developer"]
    assert briefs[0].id == named_user_id
    assert briefs[0].email == "developer@example.test"
    assert briefs[0].avatar_url == "https://example.test/avatar.png"
    assert briefs[1].id == fallback_user_id
    assert briefs[1].avatar_url is None
