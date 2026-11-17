"""auth/actions.py 的令牌签发与校验：签名、类型、有效期与工作区 claim 的判定与报错文案。"""

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import jwt
import pytest

from auth.actions import (
    RefreshClaims,
    access_token_workspace_id,
    issue_tokens,
    read_access_token,
    read_refresh_token,
)
from core.config import settings
from core.errors import AgentException

# 测试专用假值，不对应任何真实密钥。
FAKE_JWT_SECRET = "test-only-fake-jwt-secret-for-auth-tokens"
USER = SimpleNamespace(id=7, email="tokens@example.test", username="tokens_user")


@pytest.fixture(autouse=True)
def _fake_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "jwt_secret_key", FAKE_JWT_SECRET)


def _sign(payload: dict[str, object]) -> str:
    return jwt.encode(payload, FAKE_JWT_SECRET, algorithm=settings.jwt_algorithm)


def test_issued_tokens_round_trip_with_workspace() -> None:
    tokens = issue_tokens(USER, 42)

    assert read_access_token(tokens.access_token) == USER.id
    assert access_token_workspace_id(tokens.access_token) == 42
    claims = read_refresh_token(tokens.refresh_token)
    assert claims == RefreshClaims(user_id=USER.id, workspace_id=42)


def test_tokens_without_workspace_have_no_workspace_claim() -> None:
    tokens = issue_tokens(USER, None)

    claims = read_refresh_token(tokens.refresh_token)
    assert claims == RefreshClaims(user_id=USER.id, workspace_id=None)
    with pytest.raises(AgentException) as exc_info:
        access_token_workspace_id(tokens.access_token)
    assert (exc_info.value.message, exc_info.value.status_code) == ("Token 中缺少有效的工作区", 401)


def test_token_types_are_not_interchangeable() -> None:
    tokens = issue_tokens(USER, 42)

    with pytest.raises(AgentException, match="无效的 Token 类型"):
        read_access_token(tokens.refresh_token)
    with pytest.raises(AgentException, match="无效的 Token 类型"):
        read_refresh_token(tokens.access_token)


def test_expired_and_forged_tokens_keep_their_messages() -> None:
    past = datetime.now(UTC) - timedelta(minutes=1)
    expired_access = _sign({"sub": "7", "type": "access", "exp": past, "workspace_id": 42})
    expired_refresh = _sign({"sub": "7", "type": "refresh", "exp": past})
    forged = jwt.encode({"sub": "7", "type": "access"}, "another-fake-secret", algorithm="HS256")

    cases = [
        (read_access_token, expired_access, "Token 已过期", 500),
        (read_access_token, forged, "无效的 Token", 500),
        (read_refresh_token, expired_refresh, "Refresh Token 已过期", 500),
        (read_refresh_token, forged, "无效的 Refresh Token", 500),
        (access_token_workspace_id, expired_access, "Token 无效或已过期", 401),
        (access_token_workspace_id, forged, "Token 无效或已过期", 401),
    ]
    for read, token, message, status_code in cases:
        with pytest.raises(AgentException) as exc_info:
            read(token)
        assert (exc_info.value.message, exc_info.value.status_code) == (message, status_code)


def test_boolean_workspace_claim_is_not_a_workspace_id() -> None:
    access = _sign({"sub": "7", "type": "access", "workspace_id": True})
    refresh = _sign({"sub": "7", "type": "refresh", "workspace_id": True})

    with pytest.raises(AgentException, match="Token 中缺少有效的工作区"):
        access_token_workspace_id(access)
    assert read_refresh_token(refresh).workspace_id is None
