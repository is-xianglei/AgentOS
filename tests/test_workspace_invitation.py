import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import create_async_engine

from auth import service as auth_scripts
from auth.service import AuthService
from authorization.catalog import Permission
from authorization.endpoints import required_permission
from core.config import settings
from core.errors import AgentException
from database.engine import connect_args
from database.integrity import unique_conflicts
from workspace.models import WorkspaceJoinRequestRecord
from workspace.repository import WorkspaceInvitationRepository
from workspace.service import InvitationTarget, WorkspaceService


@pytest.fixture(scope="module")
def postgres_test_url() -> URL:
    if not settings.test_database_url:
        pytest.skip("AGENTOS_TEST_DATABASE_URL 未配置")
    url = make_url(settings.test_database_url)
    if url.database == make_url(settings.database_url).database:
        pytest.fail("AGENTOS_TEST_DATABASE_URL 必须使用独立测试库")
    return url


def test_invitation_creation_stores_token_digest_and_token() -> None:
    service = WorkspaceService(object())
    service.authz.require = AsyncMock()
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    created_at = datetime.now(UTC)
    invitation_link_id = uuid4()
    stored_values: list[tuple[object, ...]] = []

    async def create_link(*values):
        stored_values.append(values)
        return SimpleNamespace(id=invitation_link_id, token=values[3], expires_at=values[4], created_at=created_at)

    service.invitation_repo.create_link = create_link
    expires_at = datetime.now(UTC) + timedelta(days=14)

    result = asyncio.run(service.create_invitation_link(uuid4(), uuid4(), expires_at))

    assert result.id == invitation_link_id
    assert result.token
    assert stored_values[0][2] == hashlib.sha256(result.token.encode()).hexdigest()
    assert stored_values[0][3] == result.token


def test_invitation_creation_persists_token_for_management_listing() -> None:
    service = WorkspaceService(object())
    service.authz.require = AsyncMock()
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    invitation_link_id = uuid4()
    created_at = datetime.now(UTC)
    captured: dict[str, object] = {}

    async def create_link(*values):
        captured["token"] = values[3]
        return SimpleNamespace(
            id=invitation_link_id,
            token=values[3],
            expires_at=values[4],
            created_at=created_at,
        )

    service.invitation_repo.create_link = create_link
    expires_at = datetime.now(UTC) + timedelta(days=14)

    result = asyncio.run(service.create_invitation_link(uuid4(), uuid4(), expires_at))

    assert captured["token"] == result.token


def test_delete_invitation_link_soft_deletes_record() -> None:
    service = WorkspaceService(object())
    workspace_id, actor_id, link_id = uuid4(), uuid4(), uuid4()
    link = SimpleNamespace(
        id=link_id,
        workspace_id=workspace_id,
        created_by_user_id=actor_id,
        token="token-value",
        expires_at=datetime.now(UTC) + timedelta(days=14),
        revoked_at=None,
        created_at=datetime.now(UTC),
        is_deleted=False,
        deleted_at=None,
    )
    service.authz.require = AsyncMock()
    service.invitation_repo.link_by_id = AsyncMock(return_value=link)
    service.invitation_repo.delete_link = AsyncMock()

    result = asyncio.run(service.delete_invitation_link(workspace_id, link_id, actor_id))

    service.invitation_repo.delete_link.assert_awaited_once_with(link)
    assert result is None


def test_invitation_repository_delete_marks_record_deleted() -> None:
    class FakeDatabase:
        flushed = False

        async def flush(self) -> None:
            self.flushed = True

    db = FakeDatabase()
    repository = WorkspaceInvitationRepository(db)
    link = SimpleNamespace(is_deleted=False, deleted_at=None)

    asyncio.run(repository.delete_link(link))

    assert link.is_deleted is True
    assert link.deleted_at is not None
    assert db.flushed is True


def test_invitation_listing_returns_token_for_copying() -> None:
    service = WorkspaceService(object())
    workspace_id, actor_id, link_id = uuid4(), uuid4(), uuid4()
    link = SimpleNamespace(
        id=link_id,
        workspace_id=workspace_id,
        created_by_user_id=actor_id,
        token="token-value",
        expires_at=datetime.now(UTC) + timedelta(days=14),
        revoked_at=None,
        created_at=datetime.now(UTC),
    )
    service.authz.require = AsyncMock()
    service.invitation_repo.list_links = AsyncMock(return_value=[link])
    service.invitation_repo.applicant_counts = AsyncMock(return_value={link_id: 1})
    service.invitation_repo.count_links = AsyncMock(return_value=1)

    result = asyncio.run(
        service.list_invitation_links(workspace_id, actor_id, limit=50, offset=0)
    )

    assert result.items[0].token == "token-value"


def test_invitation_creation_rejects_expiry_outside_allowed_range() -> None:
    service = WorkspaceService(object())
    service.authz.require = AsyncMock()
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    service.invitation_repo.create_link = AsyncMock()

    with pytest.raises(AgentException) as raised:
        asyncio.run(
            service.create_invitation_link(
                uuid4(),
                uuid4(),
                datetime.now(UTC) + timedelta(days=6),
            )
        )

    assert raised.value.error_code == "INVITATION_EXPIRY_OUT_OF_RANGE"
    service.invitation_repo.create_link.assert_not_awaited()


@pytest.mark.parametrize("joined_at", [None, datetime(2026, 12, 20, tzinfo=UTC)])
def test_registration_invitation_rejects_existing_member(joined_at: datetime | None) -> None:
    service = WorkspaceService(object())
    workspace_id, actor_id, recipient_id = uuid4(), uuid4(), uuid4()
    email = "member@example.com"
    service.authz.require = AsyncMock()
    service._require_available_workspace = AsyncMock()
    service.user_service.get_user_by_email = AsyncMock(return_value=SimpleNamespace(id=recipient_id))
    service.member_repo.get_by_workspace_and_user = AsyncMock(
        return_value=SimpleNamespace(joined_at=joined_at)
    )
    service.invitation_repo.create_link = AsyncMock()

    with pytest.raises(AgentException) as raised:
        asyncio.run(
            service.create_invitation_link(
                workspace_id,
                actor_id,
                datetime.now(UTC) + timedelta(days=14),
                recipient_email=email,
            )
        )

    assert raised.value.error_code == "WORKSPACE_MEMBER_EXISTS"
    service.authz.require.assert_awaited_once_with(workspace_id, actor_id, Permission.MEMBER_INVITE)
    service.user_service.get_user_by_email.assert_awaited_once_with(email)
    service.member_repo.get_by_workspace_and_user.assert_awaited_once_with(workspace_id, recipient_id)
    service.invitation_repo.create_link.assert_not_awaited()


def test_invitation_preview_does_not_expose_workspace_id() -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    link_id = uuid4()
    service.resolve_invitation_token = AsyncMock(
        return_value=InvitationTarget(workspace_id, link_id)
    )
    service._require_available_workspace = AsyncMock(
        return_value=SimpleNamespace(id=workspace_id, display_name="开发团队")
    )
    service.invitation_repo.link_by_id = AsyncMock(
        return_value=SimpleNamespace(expires_at=datetime.now(UTC) + timedelta(days=5))
    )

    result = asyncio.run(service.preview_invitation("t" * 43))

    assert result.workspace_name == "开发团队"
    assert not hasattr(result, "workspace_id")


def test_invitation_token_lookup_hashes_token_and_locks_link() -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    link_id = uuid4()
    token = "i" * 43
    link = SimpleNamespace(
        id=link_id,
        workspace_id=workspace_id,
        revoked_at=None,
        expires_at=datetime.now(UTC) + timedelta(days=7),
    )
    service.invitation_repo.link_by_token_hash = AsyncMock(return_value=link)
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=workspace_id))

    target = asyncio.run(service.resolve_invitation_token(token))

    service.invitation_repo.link_by_token_hash.assert_awaited_once_with(
        hashlib.sha256(token.encode()).hexdigest(),
        for_update=True,
    )
    assert target == InvitationTarget(workspace_id, link_id)


@pytest.mark.parametrize(
    ("revoked_at", "expires_at", "error_code"),
    [
        (datetime.now(UTC), datetime.now(UTC) + timedelta(days=7), "INVITATION_LINK_REVOKED"),
        (None, datetime.now(UTC) - timedelta(seconds=1), "INVITATION_LINK_EXPIRED"),
    ],
)
def test_invitation_token_rejects_revoked_or_expired_link(
    revoked_at: datetime | None,
    expires_at: datetime,
    error_code: str,
) -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    service.invitation_repo.link_by_token_hash = AsyncMock(
        return_value=SimpleNamespace(
            id=uuid4(),
            workspace_id=workspace_id,
            revoked_at=revoked_at,
            expires_at=expires_at,
        )
    )
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=workspace_id))

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.resolve_invitation_token("x" * 43))

    assert raised.value.error_code == error_code


def test_join_request_creation_rejects_existing_pending_request() -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    user_id = uuid4()
    service._require_available_workspace = AsyncMock(return_value=SimpleNamespace(id=workspace_id))
    service.member_repo.get_by_workspace_and_user = AsyncMock(return_value=None)
    service.invitation_repo.pending_request = AsyncMock(return_value=SimpleNamespace(id=uuid4()))
    service.invitation_repo.create_join_request = AsyncMock()

    with pytest.raises(AgentException) as raised:
        asyncio.run(service.create_join_request(InvitationTarget(workspace_id, uuid4()), user_id))

    assert raised.value.error_code == "WORKSPACE_JOIN_REQUEST_PENDING"
    service.invitation_repo.create_join_request.assert_not_awaited()


def test_approval_creates_joined_member_and_updates_request_in_order() -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    request_id = uuid4()
    user_id = uuid4()
    reviewer_id = uuid4()
    request = SimpleNamespace(
        id=request_id,
        workspace_id=workspace_id,
        user_id=user_id,
        invitation_link_id=None,
        status="pending",
        created_at=datetime.now(UTC),
        reviewed_by_user_id=None,
        reviewed_at=None,
        review_note=None,
    )
    sequence: list[str] = []
    service.lock_for_authorization = AsyncMock(side_effect=lambda _: sequence.append("workspace"))
    service.authz.require = AsyncMock(side_effect=lambda *_: sequence.append("permission"))
    service.invitation_repo.join_request = AsyncMock(
        side_effect=lambda *_args, **_kwargs: sequence.append("request") or request
    )
    service.user_service.get_user = AsyncMock(
        return_value=SimpleNamespace(
            id=user_id,
            username="new_user",
            email="new@example.com",
            full_name="新用户",
            suspended=False,
        )
    )
    service.member_repo.get_by_workspace_and_user = AsyncMock(return_value=None)

    async def create_member(**values):
        sequence.append("member")
        assert values["joined_at"] is not None

    async def update_request(value):
        sequence.append("update")
        assert value.status == "approved"
        return value

    service.member_repo.create = create_member
    service.invitation_repo.update_join_request = update_request

    result = asyncio.run(
        service.review_join_request(
            workspace_id,
            request_id,
            reviewer_id,
            approved=True,
            review_note=None,
        )
    )

    assert result.status == "approved"
    assert sequence == ["workspace", "permission", "request", "member", "update"]


def test_rejection_does_not_create_a_member() -> None:
    service = WorkspaceService(object())
    workspace_id = uuid4()
    user_id = uuid4()
    request = SimpleNamespace(
        id=uuid4(),
        workspace_id=workspace_id,
        user_id=user_id,
        invitation_link_id=None,
        status="pending",
        created_at=datetime.now(UTC),
        reviewed_by_user_id=None,
        reviewed_at=None,
        review_note=None,
    )
    service.lock_for_authorization = AsyncMock()
    service.authz.require = AsyncMock()
    service.invitation_repo.join_request = AsyncMock(return_value=request)
    service.user_service.get_user = AsyncMock(
        return_value=SimpleNamespace(
            id=user_id,
            username="new_user",
            email="new@example.com",
            full_name=None,
            suspended=False,
        )
    )
    service.member_repo.create = AsyncMock()
    service.invitation_repo.update_join_request = AsyncMock(return_value=request)

    result = asyncio.run(
        service.review_join_request(
            workspace_id,
            request.id,
            uuid4(),
            approved=False,
            review_note="不符合要求",
        )
    )

    assert result.status == "rejected"
    service.member_repo.create.assert_not_awaited()


def test_non_first_registration_requires_an_invitation_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = AuthService(object())
    service.repo.create = AsyncMock()
    service_module_user_service = SimpleNamespace(lock_and_check_first_user=AsyncMock(return_value=False))
    monkeypatch.setattr(auth_scripts, "UserService", lambda _db: service_module_user_service)

    with pytest.raises(AgentException) as raised:
        asyncio.run(
            service.register(
                email="new@example.com",
                username="new_user",
                password="secret123",
            )
        )

    assert raised.value.error_code == "INVITATION_TOKEN_REQUIRED"
    service.repo.create.assert_not_awaited()


def test_first_registration_can_initialize_without_invitation_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = AuthService(object())
    user = SimpleNamespace(id=uuid4())
    workspace = SimpleNamespace(id=uuid4())
    user_service = SimpleNamespace(lock_and_check_first_user=AsyncMock(return_value=True))
    monkeypatch.setattr(auth_scripts, "UserService", lambda _db: user_service)
    monkeypatch.setattr(
        auth_scripts.WorkspaceService,
        "create_personal_workspace",
        AsyncMock(return_value=workspace),
    )
    service.repo.create = AsyncMock(return_value=user)
    service._hash_password = lambda _password: "hashed"

    account = asyncio.run(
        service.register(
            email="first@example.com",
            username="first_user",
            password="secret123",
        )
    )

    assert account.user is user
    assert account.workspace_id == workspace.id
    service.repo.create.assert_awaited_once()


def test_registration_creates_join_request_with_new_user_in_same_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service = AuthService(object())
    user_id = uuid4()
    target = InvitationTarget(uuid4(), uuid4())
    user = SimpleNamespace(id=user_id)
    user_service = SimpleNamespace(lock_and_check_first_user=AsyncMock(return_value=False))
    monkeypatch.setattr(auth_scripts, "UserService", lambda _db: user_service)
    monkeypatch.setattr(
        auth_scripts.WorkspaceService,
        "resolve_invitation_token",
        AsyncMock(return_value=target),
    )
    create_join_request = AsyncMock()
    monkeypatch.setattr(
        "workspace.service.create_join_request",
        create_join_request,
    )
    service.repo.create = AsyncMock(return_value=user)
    service._hash_password = lambda _password: "hashed"

    account = asyncio.run(
        service.register(
            email="new@example.com",
            username="new_user",
            password="secret123",
            invitation_token="i" * 43,
        )
    )

    assert account.user is user
    assert account.workspace_id is None
    create_join_request.assert_awaited_once_with(service.db, target, user_id)


def test_invitation_and_review_endpoints_have_expected_permissions() -> None:
    assert required_permission("workspace.api", "create_invitation_link") is Permission.MEMBER_INVITE
    assert required_permission("workspace.api", "list_invitation_links") is Permission.MEMBER_INVITE
    assert required_permission("workspace.api", "delete_invitation_link") is Permission.MEMBER_INVITE
    assert required_permission("workspace.api", "approve_join_request") is Permission.MEMBER_REVIEW
    assert required_permission("workspace.api", "reject_join_request") is Permission.MEMBER_REVIEW


def test_pending_join_request_index_is_partial_and_unique() -> None:
    indexes = {index.name: index for index in WorkspaceJoinRequestRecord.__table__.indexes}
    pending_index = indexes["uq_workspace_join_requests_pending_user"]

    assert pending_index.unique is True
    assert str(pending_index.dialect_options["postgresql"]["where"])
    assert "status = 'pending'" in str(pending_index.dialect_options["postgresql"]["where"])


def test_pending_join_request_index_enforces_conflicts_on_postgresql(
    postgres_test_url: URL,
) -> None:
    async def verify() -> None:
        engine = create_async_engine(postgres_test_url, connect_args=connect_args(settings))
        workspace_id = uuid4()
        user_id = uuid4()
        index_name = "uq_test_workspace_join_requests_pending_user"
        conflict = AgentException.message(
            "已有一条待审核的工作区申请",
            status_code=409,
            error_code="WORKSPACE_JOIN_REQUEST_PENDING",
        )
        try:
            async with engine.connect() as connection:
                async with connection.begin():
                    await connection.execute(
                        text(
                            "CREATE TEMP TABLE test_workspace_join_requests ("
                            "id uuid PRIMARY KEY, workspace_id uuid NOT NULL, "
                            "user_id uuid NOT NULL, status text NOT NULL, "
                            "is_deleted boolean NOT NULL DEFAULT false)"
                        )
                    )
                    await connection.execute(
                        text(
                            f"CREATE UNIQUE INDEX {index_name} "
                            "ON test_workspace_join_requests (workspace_id, user_id) "
                            "WHERE status = 'pending' AND NOT is_deleted"
                        )
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO test_workspace_join_requests "
                            "(id, workspace_id, user_id, status) "
                            "VALUES (:id, :workspace_id, :user_id, 'pending')"
                        ),
                        {
                            "id": uuid4(),
                            "workspace_id": workspace_id,
                            "user_id": user_id,
                        },
                    )
                    with pytest.raises(AgentException) as raised:
                        with unique_conflicts({index_name: conflict}):
                            async with connection.begin_nested():
                                await connection.execute(
                                    text(
                                        "INSERT INTO test_workspace_join_requests "
                                        "(id, workspace_id, user_id, status) "
                                        "VALUES (:id, :workspace_id, :user_id, 'pending')"
                                    ),
                                    {
                                        "id": uuid4(),
                                        "workspace_id": workspace_id,
                                        "user_id": user_id,
                                    },
                                )
                    assert raised.value.error_code == "WORKSPACE_JOIN_REQUEST_PENDING"

                    await connection.execute(
                        text(
                            "INSERT INTO test_workspace_join_requests "
                            "(id, workspace_id, user_id, status) "
                            "VALUES (:id, :workspace_id, :user_id, 'rejected')"
                        ),
                        {
                            "id": uuid4(),
                            "workspace_id": workspace_id,
                            "user_id": user_id,
                        },
                    )
                    await connection.execute(
                        text(
                            "INSERT INTO test_workspace_join_requests "
                            "(id, workspace_id, user_id, status, is_deleted) "
                            "VALUES (:id, :workspace_id, :user_id, 'pending', true)"
                        ),
                        {
                            "id": uuid4(),
                            "workspace_id": workspace_id,
                            "user_id": user_id,
                        },
                    )
        finally:
            await engine.dispose()

    asyncio.run(verify())
