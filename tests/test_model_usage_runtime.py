"""覆盖模型解析、冻结任务和业务时限，一律使用本地替身。"""

import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from harness.adapters.models import resolver
from harness.adapters.models.openai_client import OpenAIClient
from harness.adapters.models.resolver import DatabaseModelResolver
from harness.adapters.models.usage import GenerationMeter
from harness.app.model_timeout import model_timeout
from harness.app.ports import ModelSettings, ModelUsageContext
from harness.domain.model_usage import ModelCall, ModelCallOwner
from memory.jobs import actions
from memory.jobs.extraction import ExtractionSource, MemoryExtractionResult
from memory.scope import USER_SCOPE
from model_service.service import ProviderEndpoint


@pytest.mark.parametrize("workspace_endpoint", [True, False])
def test_frozen_job_uses_original_model_and_owner(
    monkeypatch: pytest.MonkeyPatch, workspace_endpoint: bool
) -> None:
    workspace, user, task, session, turn = (uuid7() for _ in range(5))
    provider = uuid7() if workspace_endpoint else None
    endpoint = ProviderEndpoint(
        provider_id=provider,
        workspace_id=workspace,
        provider="openai",
        provider_type="chat",
        base_url="https://model.invalid",
        api_key="fake",
        model_name="current-default",
        extra_config={},
    )
    source = ExtractionSource(
        job_id=task,
        space_id=uuid7(),
        session_id=session,
        turn_id=turn,
        user_id=user,
        workspace_id=workspace,
        job_model="frozen",
        provider_id=provider,
        prompt_version="v1",
        catalog_version=1,
        catalog_entries=(),
        messages=(),
        local_scope=USER_SCOPE,
    )
    select_endpoint = AsyncMock(return_value=endpoint)
    client = OpenAIClient("env-default", api_key="fake", base_url=endpoint.base_url)
    env_client = Mock(return_value=client)
    generate = AsyncMock(return_value=MemoryExtractionResult())
    monkeypatch.setattr(actions, "AsyncSessionLocal", AsyncSession)
    monkeypatch.setattr(actions, "load_extraction_source", AsyncMock(return_value=source))
    monkeypatch.setattr(resolver, "select_model_endpoint", select_endpoint)
    monkeypatch.setattr(resolver, "create_model_client", env_client)
    monkeypatch.setattr(OpenAIClient, "complete_structured", generate)
    record = AsyncMock()
    models = DatabaseModelResolver(record)
    prepared = asyncio.run(actions.prepare_extraction(models, task, "worker"))
    asyncio.run(actions.extract_with_llm(prepared))
    if workspace_endpoint:
        select_endpoint.assert_awaited_once()
        env_client.assert_not_called()
    else:
        select_endpoint.assert_not_awaited()
        env_client.assert_called_once_with(scenario="memory_extractor")
    generate.assert_awaited_once()
    assert generate.await_args is not None
    options: ModelSettings = generate.await_args.args[1]
    assert options.model_id == "frozen"
    assert options.usage is not None and options.usage.recorder is record
    assert options.usage.owner == ModelCallOwner(
        workspace_id=workspace,
        user_id=user,
        task_id=task,
        session_id=session,
        turn_id=turn,
        scenario="memory_extractor",
        source="memory_extractor",
        model_provider_id=provider,
    )
    record.assert_not_awaited()


@pytest.mark.parametrize("expired", [True, False])
def test_model_deadline_distinguishes_cancellation_and_flushes_usage(expired: bool) -> None:
    calls: list[ModelCall] = []

    async def record(call: ModelCall) -> None:
        await asyncio.sleep(0)
        calls.append(call)

    owner = ModelCallOwner(
        workspace_id=uuid7(), user_id=uuid7(), scenario="memory_dream", source="memory_dream"
    )
    options = ModelSettings(model_id="frozen", usage=ModelUsageContext(owner, record))

    async def generate() -> None:
        async with model_timeout(0 if expired else None) as bind:
            settings = bind(options)
            async with GenerationMeter(settings, "openai", streaming=True) as meter:
                response = {"usage": {"input_tokens": 9, "output_tokens": 2}}
                meter.observe_openai({"type": "response.completed", "response": response})
            assert not calls
            async with GenerationMeter(settings, "openai", streaming=True) as meter:
                response = {"usage": {"input_tokens": 11}}
                meter.observe_openai({"type": "response.created", "response": response})
                if not expired:
                    raise asyncio.CancelledError
                await asyncio.sleep(0)

    with pytest.raises(TimeoutError if expired else asyncio.CancelledError):
        asyncio.run(generate())
    first, second = calls
    assert first.status == "success" and first.total_tokens == 11
    assert first.logical_call_id != second.logical_call_id
    assert second.usage_status == "partial" and second.total_tokens == 11
    assert second.status == ("timeout" if expired else "cancelled")
