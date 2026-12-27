"""模型服务只读忽略旧窗口配置，正常保存时过滤，并保留其他连接参数的并发校验。"""

import asyncio
from collections.abc import Awaitable
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

import database.registry  # noqa: F401
from core.errors import AgentException
from model_service import actions, service
from model_service.models import ModelProviderRecord
from model_service.repository import ModelServiceRepository
from model_service.schemas import (
    ModelProviderInput,
    ModelProviderUpdate,
    ModelTestResponse,
)


@pytest.fixture
def provider() -> ModelProviderRecord:
    config = {"thinking_protocol": "openai", "context_length": "旧值"}
    return ModelProviderRecord(
        provider_id=uuid4(),
        workspace_id=uuid4(),
        display_name="示例服务",
        provider_type="chat",
        provider="openai",
        base_url="https://example.org/v1",
        model_name="example",
        api_key="test",
        extra_config=config,
        is_active=True,
        is_deleted=False,
    )


@pytest.fixture
def repo(monkeypatch: pytest.MonkeyPatch, provider: ModelProviderRecord) -> AsyncMock:
    repository = AsyncMock(spec=ModelServiceRepository)
    repository.get_provider.return_value = provider
    repository.get_provider_for_update.return_value = provider
    repository.list_providers.return_value = [provider]
    monkeypatch.setattr(service, "ModelServiceRepository", Mock(return_value=repository))
    return repository


@pytest.mark.parametrize("legacy", [128_000, -1, "旧值", None])
def test_provider_save_filters_only_the_obsolete_top_level_key(legacy: object) -> None:
    options = {"thinking_protocol": "openai", "custom": {"context_length": 100}}
    supplied = {**options, "context_length": legacy}
    payload = ModelProviderInput(
        display_name="示例服务", provider="openai", model_name="example",
        base_url="https://example.org/v1", extra_config=supplied,
    )
    update = ModelProviderUpdate(extra_config=supplied)
    assert payload.extra_config == update.extra_config == options
    assert supplied["context_length"] == legacy

    async def run() -> None:
        async with AsyncSession() as db:
            workspace_id = uuid4()
            save = await service.read_save_input(db, workspace_id, payload, None)
            plan = await service.plan_provider_save(db, workspace_id, save)
            assert plan.needs_test
            assert plan.values["extra_config"] == plan.endpoint.extra_config == options

    asyncio.run(run())


def test_provider_read_ignores_legacy_capacity_without_mutating_record(
    provider: ModelProviderRecord, repo: AsyncMock,
) -> None:
    async def run() -> None:
        async with AsyncSession() as db:
            workspace_id, provider_id = provider.workspace_id, provider.provider_id
            listed = await service.list_providers(db, workspace_id)
            assert len(listed) == 1 and listed[0].api_key == "********"
            endpoint = await service.read_provider_endpoint(db, workspace_id, provider_id)
            selected = await service.select_model_endpoint(
                db, workspace_id, None, provider_id, "agent",
            )
            assert selected == endpoint
            expected = {"thinking_protocol": "openai"}
            assert endpoint.extra_config == listed[0].extra_config == expected
            assert provider.extra_config["context_length"] == "旧值"
            repo.save.assert_not_awaited()

    asyncio.run(run())


@pytest.mark.parametrize(
    "update",
    [
        ModelProviderUpdate(display_name="新名称"),
        ModelProviderUpdate(extra_config={"context_length": 1000}),
        ModelProviderUpdate(extra_config={"context_length": None, "thinking_protocol": "openai"}),
    ],
)
def test_legacy_capacity_does_not_trigger_ping_or_clear_other_settings(
    provider: ModelProviderRecord, repo: AsyncMock, monkeypatch: pytest.MonkeyPatch,
    update: ModelProviderUpdate,
) -> None:
    ping = AsyncMock()
    monkeypatch.setattr(actions, "ping", ping)

    async def run() -> None:
        async with AsyncSession() as db:
            saved = await actions.save_provider(
                db, provider.workspace_id, update, provider.provider_id,
            )
            assert saved.extra_config == provider.extra_config == {"thinking_protocol": "openai"}
            assert saved.display_name == (update.display_name or "示例服务")
            repo.get_provider_for_update.assert_awaited_once()
            repo.save.assert_awaited_once_with(provider)
            ping.assert_not_awaited()

    asyncio.run(run())


def test_explicit_empty_extra_config_still_clears_and_tests_connection(
    provider: ModelProviderRecord, repo: AsyncMock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ValidationError):
        ModelProviderUpdate(extra_config=None)
    ping = AsyncMock(return_value=ModelTestResponse(success=True, latency_ms=1))
    monkeypatch.setattr(actions, "ping", ping)
    update = ModelProviderUpdate(extra_config={})

    async def run() -> None:
        async with AsyncSession() as db:
            saved = await actions.save_provider(
                db, provider.workspace_id, update, provider.provider_id,
            )
            ping.assert_awaited_once()
            assert ping.await_args is not None
            assert ping.await_args.args[0].extra_config == {}
            assert saved.extra_config == provider.extra_config == {}
            assert saved.last_test_status == "success"
            repo.save.assert_awaited_once_with(provider)

    asyncio.run(run())


@pytest.mark.parametrize("operation", ["save", "test"])
@pytest.mark.parametrize("change_connection", [True, False])
def test_concurrent_changes_only_ignore_obsolete_capacity(
    provider: ModelProviderRecord, repo: AsyncMock, operation: str, change_connection: bool,
) -> None:
    async def run() -> None:
        async with AsyncSession() as db:
            workspace_id, provider_id = provider.workspace_id, provider.provider_id
            update = ModelProviderUpdate(display_name="新名称")
            save = await service.read_save_input(db, workspace_id, update, provider_id)
            plan = await service.plan_provider_save(db, workspace_id, save)
            endpoint = await service.read_provider_endpoint(db, workspace_id, provider_id)
            provider.extra_config["context_length"] = 2048
            if change_connection:
                provider.extra_config["thinking_protocol"] = "deepseek"

            pending: Awaitable[object]
            if operation == "save":
                pending = service.apply_provider_save(db, workspace_id, plan, None)
            else:
                pending = service.record_provider_test(db, workspace_id, endpoint, True)
            if change_connection:
                with pytest.raises(AgentException, match="已被修改") as caught:
                    await pending
                assert caught.value.status_code == 409
                repo.save.assert_not_awaited()
            else:
                await pending
                repo.save.assert_awaited_once_with(provider)

    asyncio.run(run())
