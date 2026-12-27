"""验证模型接入、探测与访问边界。所有上游请求均使用本地替身。"""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import httpx
import pytest
from cryptography.fernet import Fernet
from pydantic import SecretStr, ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from agent.service import AgentDefinitionService, AgentRuntimeConfig
from authorization.catalog import PERMISSION_CATALOG, Permission
from authorization.endpoints import required_permission
from authorization.service import AuthorizationService
from core.config import settings
from core.errors import AgentException
from harness.app.ports import Effort, ModelStatusError
from model_service import actions
from model_service.schemas import (
    ModelBatchRequest,
    ModelConnectionRequest,
    ModelTestResponse,
    ReasoningProbeRequest,
)
from model_service.service import ModelService, ProviderEndpoint
from session.models import SessionMessage, SessionRecord
from session.service import SessionService


def _mock_http(monkeypatch: pytest.MonkeyPatch, client: httpx.AsyncClient) -> None:
    http = SimpleNamespace(
        AsyncClient=lambda **kwargs: client,
        HTTPError=httpx.HTTPError,
        HTTPStatusError=httpx.HTTPStatusError,
        InvalidURL=httpx.InvalidURL,
        URL=httpx.URL,
    )
    monkeypatch.setattr(actions, "httpx", http)


@pytest.fixture
def connection(monkeypatch: pytest.MonkeyPatch) -> ModelConnectionRequest:
    monkeypatch.setattr(settings, "model_encryption_key", SecretStr(Fernet.generate_key().decode()))
    return ModelConnectionRequest(
        provider="openai",
        base_url="https://example.invalid/v1/",
        api_key=SecretStr("test-value"),
    )


def test_admin_only_management(monkeypatch: pytest.MonkeyPatch) -> None:
    assert required_permission("model_service.api", "capabilities") is None
    assert required_permission("model_service.api", "setup_status") is None
    for name in ("detect_models", "detect_reasoning", "batch_create_providers", "providers"):
        assert required_permission("model_service.api", name) == Permission.MODEL_MANAGE
    assert not next(item[-1] for item in PERMISSION_CATALOG if item[0] == Permission.MODEL_MANAGE)
    auth = AuthorizationService(AsyncSession())
    member, workspace = uuid7(), uuid7()
    stale_grant = [(uuid7(), "model.manage")]
    monkeypatch.setattr(auth.repo, "grants", AsyncMock(return_value=stale_grant))
    monkeypatch.setattr(auth.repo, "admin_member_ids", AsyncMock(return_value=[]))
    assert not asyncio.run(auth.allows_member(workspace, member, Permission.MODEL_MANAGE))
    monkeypatch.setattr(auth.repo, "admin_member_ids", AsyncMock(return_value=[member]))
    assert asyncio.run(auth.allows_member(workspace, member, Permission.MODEL_MANAGE))


@pytest.mark.parametrize("native", [False, True])
def test_discovery_whitelists_metadata(
    monkeypatch: pytest.MonkeyPatch, connection: ModelConnectionRequest, native: bool,
) -> None:
    if native:
        connection.provider = "anthropic"
        connection.base_url = "https://example.invalid"

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/models"
        if native:
            assert "x-api-key" in request.headers and "authorization" not in request.headers
        else:
            assert "authorization" in request.headers
        if request.url.params:
            assert request.url.params["after_id" if native else "after"] == "first"
            return httpx.Response(200, json={"models": ["first", {"name": "second"}]})
        row = {
            "id": "first",
            "private": "internal",
            "context_length": 4096,
            "supported_reasoning_efforts": ["invalid", "high", "low"],
            "default_reasoning_effort": "high",
        }
        body = {"data": [row, {}, 1], "has_more": True, "last_id": "first"}
        return httpx.Response(200, json=body)

    client = httpx.AsyncClient(transport=httpx.MockTransport(respond))
    _mock_http(monkeypatch, client)
    models = asyncio.run(actions.detect_models(AsyncSession(), uuid7(), connection))
    assert [item.model_name for item in models] == ["first", "second"]
    assert models[0].context_length == 4096
    assert models[0].reasoning["default"] == "high"
    assert [row["key"] for row in models[0].reasoning["levels"]] == ["low", "high"]
    assert "internal" not in models[0].model_dump_json()
    assert models[1].reasoning["source"] == "unknown"


def test_probe_sanitizes_upstream_error(
    monkeypatch: pytest.MonkeyPatch, connection: ModelConnectionRequest,
) -> None:
    transport = httpx.MockTransport(lambda req: httpx.Response(401, text="upstream-private"))
    client = httpx.AsyncClient(transport=transport)
    _mock_http(monkeypatch, client)
    with pytest.raises(AgentException) as err:
        asyncio.run(actions.detect_models(AsyncSession(), uuid7(), connection))
    assert err.value.details == {"upstream_status": 401}
    assert "upstream-private" not in str(err.value)


def test_active_probe_only_on_request(
    monkeypatch: pytest.MonkeyPatch, connection: ModelConnectionRequest,
) -> None:
    probe = ReasoningProbeRequest(**connection.model_dump(), model_name="test")
    metadata = {"test": {"supports_reasoning_effort": False}}
    monkeypatch.setattr(actions, "_model_metadata", AsyncMock(return_value=metadata))
    rejected = ModelStatusError("private", sdk_error_type="BadRequestError", status_code=400)
    active = AsyncMock(side_effect=[None, rejected, None, TimeoutError()])
    monkeypatch.setattr(actions, "_probe_chat", active)
    db = AsyncSession()
    passive = asyncio.run(actions.detect_reasoning(db, uuid7(), probe))
    assert passive["source"] == "unsupported"
    active.assert_not_awaited()
    probe.active = True
    result = asyncio.run(actions.detect_reasoning(db, uuid7(), probe))
    assert [call.args[1] for call in active.await_args_list] == [
        Effort.LOW, Effort.MEDIUM, Effort.HIGH, Effort.XHIGH,
    ]
    assert [row["key"] for row in result["levels"]] == ["low", "high"]
    assert result["statuses"]["medium"] == "rejected"
    assert result["statuses"]["max"] == "unknown"
    assert not result["complete"]


def test_redirecting_saved_key_is_blocked(
    monkeypatch: pytest.MonkeyPatch, connection: ModelConnectionRequest,
) -> None:
    workspace = uuid7()
    connection.api_key = SecretStr("")
    connection.provider_id = uuid7()
    saved = ProviderEndpoint(
        connection.provider_id, workspace, "openai", "chat", "https://other.invalid", "test", "m", {},
    )
    monkeypatch.setattr(actions.model_scripts, "read_provider_endpoint", AsyncMock(return_value=saved))
    request = AsyncMock()
    monkeypatch.setattr(actions, "_model_metadata", request)
    with pytest.raises(AgentException, match="重新填写密钥"):
        asyncio.run(actions.detect_models(AsyncSession(), workspace, connection))
    request.assert_not_awaited()


def test_failed_batch_writes_nothing(
    monkeypatch: pytest.MonkeyPatch, connection: ModelConnectionRequest,
) -> None:
    items = [
        {"model_name": "a", "display_name": "甲"},
        {"model_name": "b", "display_name": "乙"},
    ]
    with pytest.raises(ValidationError):
        ModelBatchRequest(**connection.model_dump(), models=items * 2)
    payload = ModelBatchRequest(**connection.model_dump(), models=items)
    checks = [
        ModelTestResponse(success=True, latency_ms=5),
        ModelTestResponse(success=False, latency_ms=5, error="无效"),
    ]
    monkeypatch.setattr(actions, "ping", AsyncMock(side_effect=checks))
    apply = AsyncMock()
    monkeypatch.setattr(actions.model_scripts, "apply_provider_save", apply)
    with pytest.raises(AgentException) as exc:
        asyncio.run(actions.batch_create_providers(AsyncSession(), uuid7(), payload))
    assert exc.value.details["model_name"] == "b"
    apply.assert_not_awaited()


def test_session_selection_priority(monkeypatch: pytest.MonkeyPatch) -> None:
    """显式选型、清除覆盖和更新后的默认模型必须与选择器一致。"""
    user, workspace, agent_id, default, bound, manual = (uuid7() for _ in range(6))
    agent = AgentRuntimeConfig(
        agent_id, "执行", None, (), (), (), "助手", None, model_provider_id=bound,
    )
    monkeypatch.setattr(AgentDefinitionService, "require_runnable", AsyncMock(return_value=agent))

    async def select(
        service: ModelService, space: object, actor: object, provider: object, scenario: str,
    ) -> SimpleNamespace:
        assert space == workspace and actor == user and scenario == "agent"
        return SimpleNamespace(provider_id=provider or default, provider="openai", extra_config={})

    monkeypatch.setattr(ModelService, "select_provider", select)
    session = SessionRecord(
        thinking_effort="fast", model_provider_id=manual, extra={"model_provider_override": True},
    )
    service = SessionService(AsyncSession())
    pinned = asyncio.run(service.model_option_values(session, user, workspace, {}, agent_id=agent_id))
    assert pinned.model_provider_id == manual
    reset = {"model_provider_id": None}
    automatic = asyncio.run(
        service.model_option_values(session, user, workspace, reset, agent_id=agent_id)
    )
    assert automatic.model_provider_id == bound
    assert automatic.provider_override is False
    session.extra = {}
    current = asyncio.run(service.model_option_values(session, user, workspace, {}))
    assert current.model_provider_id == default


def test_legacy_history_does_not_guess_compatible_providers() -> None:
    block = {"kind": "thinking", "text": "思考", "signature": "old"}
    native = SessionMessage(id=uuid7(), role="assistant", content=[block], provider="anthropic")
    gateway = SessionMessage(id=uuid7(), role="assistant", content=[block], provider="openai")
    service = SessionService(AsyncSession())
    native_row, gateway_row = service._messages_to_context([native, gateway])
    assert native_row["content"][0]["source"] == "anthropic"
    assert "source" not in gateway_row["content"][0]
    assert "source" not in block
