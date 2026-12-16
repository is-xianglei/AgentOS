"""应用预览 ZIP 校验、授权和文件读取测试。"""

import hashlib
import io
import zipfile
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from api.deps import get_current_active_user, get_current_workspace_id, get_db
from application import preview, preview_api
from core.error_handlers import agent_error_handler
from core.errors import AgentException
from core.logging import _redact_application_preview_ticket, _redact_sensitive_access_target

pytestmark = pytest.mark.anyio

TEST_JWT_SECRET = "application-preview-tests-secret-key"
WORKSPACE_ID = uuid7()
USER_ID = uuid7()
APPLICATION_ID = uuid7()
BUILD_ID = uuid7()
ARTIFACT_ID = uuid7()


def preview_zip(*entries: tuple[str, str]) -> bytes:
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries:
            archive.writestr(name, content)
    return data.getvalue()


async def test_validate_preview_archive_returns_sha256() -> None:
    data = preview_zip(("index.html", "<main>ready</main>"), ("assets/app.js", "export {};"))

    digest = await preview.validate_preview_archive(data)

    assert digest == hashlib.sha256(data).hexdigest()


@pytest.mark.parametrize(
    "entries",
    [
        (("index.html", "ok"), ("../secret", "bad")),
        (("index.html", "ok"), ("assets\\secret.js", "bad")),
        (("index.html", "ok"), ("node_modules/pkg.js", "bad")),
        (("assets", "file"), ("assets/index.html", "child")),
    ],
)
async def test_validate_preview_archive_rejects_unsafe_paths(
    entries: tuple[tuple[str, str], ...],
) -> None:
    data = preview_zip(*entries)

    with pytest.raises(AgentException) as error:
        await preview.validate_preview_archive(data)

    assert error.value.status_code == 422


async def test_validate_preview_archive_requires_root_entrypoint() -> None:
    with pytest.raises(AgentException) as error:
        await preview.validate_preview_archive(preview_zip(("nested/index.html", "page")))

    assert error.value.status_code == 422


async def test_validate_preview_archive_rejects_symlinks_and_unsupported_compression() -> None:
    symlink_data = io.BytesIO()
    with zipfile.ZipFile(symlink_data, "w") as archive:
        link = zipfile.ZipInfo("assets/link")
        link.create_system = 3
        link.external_attr = (0o120777 << 16)
        archive.writestr("index.html", "page")
        archive.writestr(link, "../../outside")

    unsupported_data = io.BytesIO()
    with zipfile.ZipFile(unsupported_data, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr("index.html", "page")
        entry = zipfile.ZipInfo("assets/app.js")
        entry.compress_type = zipfile.ZIP_BZIP2
        archive.writestr(entry, "export {};")

    for data in (symlink_data.getvalue(), unsupported_data.getvalue()):
        with pytest.raises(AgentException) as error:
            await preview.validate_preview_archive(data)
        assert error.value.status_code == 422


async def test_authorize_preview_access_requires_owned_application_and_successful_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeRepository:
        def __init__(self, db) -> None:
            pass

        async def get_development_target(self, workspace_id, user_id, application_id):
            return object()

        async def get_build(self, application_id, build_id):
            return SimpleNamespace(status="failed", output_artifact_id=None)

        async def get_artifact(self, application_id, artifact_id, *, kind):
            raise AssertionError("失败构建不能读取制品")

    monkeypatch.setattr(preview, "ApplicationRepository", FakeRepository)

    with pytest.raises(AgentException) as error:
        await preview.authorize_preview_access(object(), WORKSPACE_ID, USER_ID, APPLICATION_ID, BUILD_ID)

    assert error.value.error_code == "application_preview_not_ready"


async def test_authorize_preview_access_returns_immutable_artifact_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = SimpleNamespace(
        id=ARTIFACT_ID,
        storage_key=f"application/workspace/{WORKSPACE_ID}/preview/{APPLICATION_ID}/{'a' * 64}.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )

    class FakeRepository:
        def __init__(self, db) -> None:
            pass

        async def get_development_target(self, workspace_id, user_id, application_id):
            assert (workspace_id, user_id, application_id) == (WORKSPACE_ID, USER_ID, APPLICATION_ID)
            return object()

        async def get_build(self, application_id, build_id):
            return SimpleNamespace(status="succeeded", output_artifact_id=ARTIFACT_ID)

        async def get_artifact(self, application_id, artifact_id, *, kind):
            assert (application_id, artifact_id, kind) == (APPLICATION_ID, ARTIFACT_ID, "frontend")
            return artifact

    monkeypatch.setattr(preview, "ApplicationRepository", FakeRepository)

    result = await preview.authorize_preview_access(object(), WORKSPACE_ID, USER_ID, APPLICATION_ID, BUILD_ID)

    assert result == preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key=f"application/workspace/{WORKSPACE_ID}/preview/{APPLICATION_ID}/{'a' * 64}.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )


async def test_read_preview_member_returns_only_valid_archive_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = preview_zip(("index.html", "<main>ready</main>"), ("assets/app.js", "export {};"))
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=len(data),
        content_hash=hashlib.sha256(data).hexdigest(),
        entrypoint="index.html",
    )

    async def get_object(key: str) -> bytes:
        assert key == "preview.zip"
        return data

    monkeypatch.setattr(preview.object_storage, "get_object", get_object)

    result = await preview.read_preview_member(artifact, "assets/app.js")

    assert result.content == b"export {};"
    assert result.content_type in {"text/javascript", "application/javascript"}


async def test_read_preview_member_rejects_non_member_and_traversal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = preview_zip(("index.html", "page"))
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=len(data),
        content_hash=hashlib.sha256(data).hexdigest(),
        entrypoint="index.html",
    )

    async def get_object(key: str) -> bytes:
        return data

    monkeypatch.setattr(preview.object_storage, "get_object", get_object)

    for path, status_code in (("missing.js", 404), ("../outside", 400)):
        with pytest.raises(AgentException) as error:
            await preview.read_preview_member(artifact, path)
        assert error.value.status_code == status_code


async def test_read_preview_member_can_fallback_to_entrypoint_for_spa_routes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = preview_zip(("index.html", "<main>spa</main>"), ("assets/app.js", "export {};"))
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=len(data),
        content_hash=hashlib.sha256(data).hexdigest(),
        entrypoint="index.html",
    )
    monkeypatch.setattr(preview.object_storage, "get_object", AsyncMock(return_value=data))

    result = await preview.read_preview_member(
        artifact,
        "reports/monthly",
        fallback_to_entrypoint=True,
    )

    assert result.content == b"<main>spa</main>"
    assert result.content_type == "text/html"
    assert result.used_entrypoint_fallback is True


async def test_read_preview_member_does_not_fallback_missing_static_assets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = preview_zip(("index.html", "<main>spa</main>"))
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=len(data),
        content_hash=hashlib.sha256(data).hexdigest(),
        entrypoint="index.html",
    )
    monkeypatch.setattr(preview.object_storage, "get_object", AsyncMock(return_value=data))

    with pytest.raises(AgentException) as error:
        await preview.read_preview_member(
            artifact,
            "assets/missing.js",
            fallback_to_entrypoint=False,
        )

    assert error.value.status_code == 404


async def test_read_preview_member_rejects_modified_artifact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    data = preview_zip(("index.html", "page"))
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=len(data),
        content_hash="0" * 64,
        entrypoint="index.html",
    )

    async def get_object(key: str) -> bytes:
        return data

    monkeypatch.setattr(preview.object_storage, "get_object", get_object)

    with pytest.raises(AgentException) as error:
        await preview.read_preview_member(artifact, "index.html")

    assert error.value.status_code == 503


async def test_preview_ticket_is_build_and_artifact_scoped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )

    ticket, expires_at = preview.issue_preview_ticket(artifact, USER_ID)

    assert expires_at > datetime.now(UTC)
    assert preview.read_preview_ticket(ticket) == preview.PreviewTicket(
        user_id=USER_ID,
        workspace_id=WORKSPACE_ID,
        application_id=APPLICATION_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        expires_at=expires_at,
    )


async def test_preview_ticket_rejects_tampering_and_expiration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    ticket, _ = preview.issue_preview_ticket(artifact, USER_ID)
    expired = preview.jwt.encode(
        {
            "iss": preview._PREVIEW_TICKET_ISSUER,
            "aud": preview._PREVIEW_TICKET_AUDIENCE,
            "typ": "application_preview",
            "sub": str(USER_ID),
            "workspace_id": str(WORKSPACE_ID),
            "application_id": str(APPLICATION_ID),
            "build_id": str(BUILD_ID),
            "artifact_id": str(ARTIFACT_ID),
            "iat": 1,
            "exp": 2,
        },
        preview.settings.jwt_secret_key,
        algorithm=preview.settings.jwt_algorithm,
    )

    signed_content, _, signature = ticket.rpartition(".")
    replacement = "a" if signature[0] != "a" else "b"
    tampered = f"{signed_content}.{replacement}{signature[1:]}"
    for invalid_ticket in (tampered, expired):
        with pytest.raises(AgentException) as error:
            preview.read_preview_ticket(invalid_ticket)
        assert error.value.status_code == 404


async def test_preview_ticket_rejects_invalid_claim_types(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    invalid_claims = {
        "iss": preview._PREVIEW_TICKET_ISSUER,
        "aud": preview._PREVIEW_TICKET_AUDIENCE,
        "typ": "application_preview",
        "sub": str(USER_ID),
        "workspace_id": 2,
        "application_id": str(APPLICATION_ID),
        "build_id": str(BUILD_ID),
        "artifact_id": str(ARTIFACT_ID),
        "iat": int(datetime.now(UTC).timestamp()),
        "exp": int(datetime.now(UTC).timestamp()) + 60,
    }
    ticket = preview.jwt.encode(
        invalid_claims,
        preview.settings.jwt_secret_key,
        algorithm=preview.settings.jwt_algorithm,
    )

    with pytest.raises(AgentException) as error:
        preview.read_preview_ticket(ticket)

    assert error.value.status_code == 404


async def test_resolve_preview_ticket_rechecks_user_membership_and_developer_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    ticket, _ = preview.issue_preview_ticket(artifact, USER_ID)
    authenticate = AsyncMock()
    check_permission = AsyncMock()
    authorize = AsyncMock(return_value=artifact)
    monkeypatch.setattr("auth.service.authenticate", authenticate)
    monkeypatch.setattr(preview.AuthorizationService, "require", check_permission)
    monkeypatch.setattr(preview, "authorize_preview_access", authorize)
    db = object()

    resolved = await preview.resolve_preview_ticket(db, ticket)

    assert resolved == artifact
    authenticate.assert_awaited_once_with(db, USER_ID)
    check_permission.assert_awaited_once_with(WORKSPACE_ID, USER_ID, preview.Permission.APPLICATION_READ)
    authorize.assert_awaited_once_with(db, WORKSPACE_ID, USER_ID, APPLICATION_ID, BUILD_ID)


async def test_resolve_preview_ticket_rejects_revoked_permission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    ticket, _ = preview.issue_preview_ticket(artifact, USER_ID)
    monkeypatch.setattr("auth.service.authenticate", AsyncMock())
    monkeypatch.setattr(
        preview.AuthorizationService,
        "require",
        AsyncMock(side_effect=AgentException.message("权限已撤销", status_code=403)),
    )
    authorize = AsyncMock()
    monkeypatch.setattr(preview, "authorize_preview_access", authorize)

    with pytest.raises(AgentException) as error:
        await preview.resolve_preview_ticket(object(), ticket)

    assert error.value.status_code == 404
    assert error.value.error_code == "application_preview_ticket_invalid"
    authorize.assert_not_awaited()


async def test_preview_url_returns_same_origin_path_and_short_lived_ticket(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(preview.settings, "jwt_secret_key", TEST_JWT_SECRET)
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    monkeypatch.setattr(preview, "authorize_preview_access", AsyncMock(return_value=artifact))
    app = FastAPI()
    app.add_exception_handler(AgentException, agent_error_handler)
    app.include_router(preview_api.router, prefix="/api/applications")

    async def database():
        yield object()

    async def current_user():
        return SimpleNamespace(id=USER_ID)

    async def workspace_id():
        return WORKSPACE_ID

    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_current_active_user] = current_user
    app.dependency_overrides[get_current_workspace_id] = workspace_id
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(
            f"/api/applications/{APPLICATION_ID}/builds/{BUILD_ID}/preview-url",
            headers={"Authorization": "Bearer ignored-by-test"},
        )

    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["referrer-policy"] == "no-referrer"
    data = response.json()["data"]
    assert data["preview_url"].startswith("/api/applications/preview/")
    assert data["preview_url"].endswith("/index.html")
    assert datetime.fromisoformat(data["expires_at"]) > datetime.now(UTC)
    assert "preview.zip" not in response.text


async def test_preview_url_rejects_unfinished_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        preview,
        "authorize_preview_access",
        AsyncMock(
            side_effect=AgentException.message(
                "应用构建尚未生成可预览制品",
                status_code=409,
                error_code="application_preview_not_ready",
            )
        ),
    )
    app = FastAPI()
    app.add_exception_handler(AgentException, agent_error_handler)
    app.include_router(preview_api.router, prefix="/api/applications")

    async def database():
        yield object()

    async def current_user():
        return SimpleNamespace(id=USER_ID)

    async def workspace_id():
        return WORKSPACE_ID

    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_current_active_user] = current_user
    app.dependency_overrides[get_current_workspace_id] = workspace_id
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(f"/api/applications/{APPLICATION_ID}/builds/{BUILD_ID}/preview-url")

    assert response.status_code == 409
    assert response.json()["error"]["error_code"] == "application_preview_not_ready"


async def test_preview_ticket_logs_are_redacted() -> None:
    ticket = "eyJhbGciOiJIUzI1NiJ9.secret.signature"
    path = f"/api/applications/preview/{ticket}/assets/app.js"

    assert _redact_application_preview_ticket(path) == (
        "/api/applications/preview/[redacted]/assets/app.js"
    )
    record = SimpleNamespace(args=("127.0.0.1", "GET", path, "1.1", 200))
    _redact_sensitive_access_target(record)
    assert ticket not in record.args[2]
    assert record.args[2].endswith("/assets/app.js")

    user_list_record = SimpleNamespace(
        args=("127.0.0.1", "GET", "/api/users?phone=13800138000", "1.1", 200)
    )
    _redact_sensitive_access_target(user_list_record)
    assert user_list_record.args[2] == "/api/users"


async def test_preview_file_route_serves_build_files_with_isolation_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    monkeypatch.setattr(
        preview,
        "resolve_preview_ticket",
        AsyncMock(return_value=artifact),
    )
    monkeypatch.setattr(
        preview,
        "read_preview_member",
        AsyncMock(return_value=preview.PreviewFile(b"export {};", "text/javascript")),
    )
    app = FastAPI()
    app.add_exception_handler(AgentException, agent_error_handler)
    app.include_router(preview_api.router, prefix="/api/applications")

    async def database():
        yield object()

    async def current_user():
        return SimpleNamespace(id=USER_ID)

    async def workspace_id():
        return WORKSPACE_ID

    app.dependency_overrides[get_db] = database
    app.dependency_overrides[get_current_active_user] = current_user
    app.dependency_overrides[get_current_workspace_id] = workspace_id
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/api/applications/preview/signed-ticket/assets/app.js")

    assert response.status_code == 200
    assert response.content == b"export {};"
    assert response.headers["content-security-policy"] == "sandbox allow-scripts"
    assert response.headers["access-control-allow-origin"] == "*"
    assert "access-control-allow-credentials" not in response.headers
    assert response.headers["cross-origin-resource-policy"] == "cross-origin"
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["cache-control"] == "private, no-store"
    preview.resolve_preview_ticket.assert_awaited_once()
    assert preview.resolve_preview_ticket.await_args.args[1] == "signed-ticket"


async def test_preview_file_route_enables_fallback_for_html_navigation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifact = preview.PreviewArtifact(
        application_id=APPLICATION_ID,
        workspace_id=WORKSPACE_ID,
        build_id=BUILD_ID,
        artifact_id=ARTIFACT_ID,
        storage_key="preview.zip",
        size_bytes=120,
        content_hash="a" * 64,
        entrypoint="index.html",
    )
    monkeypatch.setattr(
        preview,
        "resolve_preview_ticket",
        AsyncMock(return_value=artifact),
    )
    read_preview_member = AsyncMock(
        return_value=preview.PreviewFile(
            b"<html><head></head><body><main>spa</main></body></html>",
            "text/html",
            used_entrypoint_fallback=True,
        )
    )
    monkeypatch.setattr(preview, "read_preview_member", read_preview_member)
    app = FastAPI()
    app.add_exception_handler(AgentException, agent_error_handler)
    app.include_router(preview_api.router, prefix="/api/applications")

    async def database():
        yield object()

    app.dependency_overrides[get_db] = database
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get(
            "/api/applications/preview/signed-ticket/reports/monthly",
            headers={"Accept": "text/html"},
        )

    assert response.status_code == 200
    assert b'<base href="/api/applications/preview/signed-ticket/">' in response.content
    assert b"<main>spa</main>" in response.content
    assert read_preview_member.await_args.kwargs["fallback_to_entrypoint"] is True
