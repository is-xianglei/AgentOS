"""用内存中的 SDK 响应验证容量探测、计数与中断清理。"""

import asyncio
import json
from collections import OrderedDict
from collections.abc import AsyncGenerator
from contextlib import aclosing
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import httpx2
import pytest
from anthropic import AsyncAnthropic
from fastapi import Request
from openai import AsyncOpenAI
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession

from auth.service import AuthenticatedUser
from core.context_usage import ContextBudget, ContextCapacity, ContextMeasurement, ContextWindow
from core.errors import AgentException
from core.events import MAIN
from harness.adapters.models import anthropic_client, context_capacity, context_usage, openai_client
from harness.adapters.models.anthropic_client import AnthropicClient
from harness.adapters.models.builder import build_resolved_model
from harness.adapters.models.context_capacity import ModelCapacityReader, metadata_context_length
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.context_budget import assess_context, fit_output
from harness.app.ports import (
    Effort,
    ModelEventKind,
    ModelSettings,
    ModelStreamEvent,
    ModelTurnResult,
)
from harness.domain.context import Context
from harness.domain.messages import UserMessage
from model_service import actions, api
from model_service.schemas import ModelProbeRequest
from model_service.service import ProviderEndpoint
from runtime.stream_assembler import TurnEventAssembler


@pytest.mark.parametrize("provider", ["openai", "anthropic"])
def test_partial_usage_preserves_known_fields(provider: str) -> None:
    parse = openai_client._map_usage if provider == "openai" else anthropic_client._map_usage
    assert parse({}) is None
    assert parse({"input_tokens": None, "output_tokens": -2}) is None
    assert parse({"input_tokens": False, "output_tokens": "无"}) is None
    for invalid in (0, -1, "52", True, 1.0, None):
        assert parse({"input_tokens": invalid}) is None
    usage = parse({"output_tokens": 7})
    assert usage is not None and not usage.input_tokens_known and usage.output_tokens_known
    assert set(usage.to_dict()) == {
        "input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens",
    }
    zero = parse({"input_tokens": 0, "output_tokens": 0})
    assert zero is not None and not zero.input_tokens_known and zero.output_tokens_known
    if provider == "anthropic":
        cached = parse({"input_tokens": 0, "cache_read_input_tokens": 30})
        assert cached is not None and cached.input_tokens_known
    else:
        assert parse({"input_tokens": 0, "input_tokens_details": {"cached_tokens": 30}}) is None

    async def stream() -> AsyncGenerator[ModelStreamEvent]:
        result = ModelTurnResult(text="回复", usage=usage)
        yield ModelStreamEvent(kind=ModelEventKind.TURN_RESULT, result=result)

    async def run() -> None:
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=None)
        window = ContextWindow("test", "assembling", input_tokens=137)
        events = assembler.consume(stream(), context_window=window, provider=provider)
        final = [event async for event in events][-1].to_dict()["context_window"]
        assert final["input_tokens"] == 137
        assert final["total_tokens"] == 144
        assert final["is_estimated"]

    asyncio.run(run())


@pytest.mark.parametrize("invalid", [0, -1, "52", True, 1.0, None, pytest.param(..., id="absent")])
def test_invalid_input_count_is_neither_used_nor_cached(
    monkeypatch: pytest.MonkeyPatch, invalid: object,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    clients: list[httpx2.AsyncClient] = []
    counts = iter([invalid, 42])

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        assert request.url.path == "/v1/responses/input_tokens"
        result: dict[str, object] = {"object": "response.input_tokens"}
        value = next(counts)
        if value is not ...:
            result["input_tokens"] = value
        return httpx2.Response(200, json=result)

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        clients.append(client)
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("test", api_key="test", base_url="https://example.org/v1")
    context = Context[None](instruction=None, messages=(UserMessage("问题"),))
    settings = ModelSettings(model_id="test")

    async def run() -> None:
        assert await llm.count_context_input(context, settings) is None
        assert not context_usage._counts and not context_usage._count_support
        assert await llm.count_context_input(context, settings) == 42
        assert await llm.count_context_input(context, settings) == 42

    asyncio.run(run())
    assert len(clients) == 2
    assert all(client.is_closed for client in clients)


def test_joined_stream_closes_reader_and_cancels_measurements() -> None:
    async def run() -> None:
        reader_started = asyncio.Event()
        reader_closed = asyncio.Event()
        probe_cancelled = asyncio.Event()

        async def stream() -> AsyncGenerator[ModelStreamEvent]:
            try:
                reader_started.set()
                await asyncio.Event().wait()
                yield ModelStreamEvent(kind=ModelEventKind.TURN_RESULT)
            finally:
                reader_closed.set()

        async def first() -> ContextMeasurement:
            await reader_started.wait()
            return ContextMeasurement(input_tokens=42)

        async def pending() -> ContextMeasurement | None:
            try:
                await asyncio.Event().wait()
            finally:
                probe_cancelled.set()
            return None

        merged = context_usage.stream_with_measurements(stream(), [pending, first])
        async with asyncio.timeout(1), aclosing(merged):
            event = await anext(merged)
            assert event.context_measurement == ContextMeasurement(input_tokens=42)
        assert reader_closed.is_set()
        assert probe_cancelled.is_set()

    asyncio.run(run())


def test_cancelled_generation_releases_sdk_and_inflight_requests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    clients: list[httpx2.AsyncClient] = []
    started: set[str] = set()
    closed: set[str] = set()
    ready = asyncio.Event()

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        started.add(request.url.path)
        if len(started) == 3:
            ready.set()
        try:
            await asyncio.Event().wait()
        finally:
            await asyncio.sleep(0)
            closed.add(request.url.path)
        raise AssertionError("请求应已取消")

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        clients.append(client)
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("test", api_key="test", base_url="https://example.org/v1")
    context = Context[None](instruction=None, messages=(UserMessage("问题"),))
    settings = ModelSettings(model_id="test", report_context_usage=True)

    async def run() -> None:
        stream = llm.stream(context, settings)
        async with asyncio.timeout(1), aclosing(stream):
            reading = asyncio.create_task(anext(stream))
            await ready.wait()
            reading.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reading
            assert started == closed == {
                "/v1/responses", "/v1/responses/input_tokens", "/v1/models/test",
            }
            assert len(clients) == 1 and clients[0].is_closed

    asyncio.run(run())


def test_anthropic_capacity_count_and_message_start(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    paths: list[str] = []
    clients: list[httpx.AsyncClient] = []

    async def upstream(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/models/test":
            metadata = {"id": "test", "max_input_tokens": 130_000, "max_output_tokens": 3000}
            return httpx.Response(200, json=metadata)
        if request.url.path == "/v1/messages/count_tokens":
            assert json.loads(request.content)["messages"] == [{"role": "user", "content": "问题"}]
            return httpx.Response(200, json={"input_tokens": 148})
        assert request.url.path == "/v1/messages"
        usage = {
            "input_tokens": 100,
            "cache_creation_input_tokens": 7,
            "cache_read_input_tokens": 41,
            "output_tokens": 1,
        }
        message = {
            "id": "msg", "type": "message", "role": "assistant", "model": "test",
            "content": [], "usage": usage,
        }
        frames: list[dict[str, Any]] = [
            {"type": "message_start", "message": message},
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                "usage": {"output_tokens": 3},
            },
            {"type": "message_stop"},
        ]
        data = "".join(f"event: {row['type']}\ndata: {json.dumps(row)}\n\n" for row in frames)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=data)

    def create_client(**options: Any) -> AsyncAnthropic:
        client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        clients.append(client)
        return AsyncAnthropic(http_client=client, **options)

    monkeypatch.setattr(anthropic_client, "AsyncAnthropic", create_client)
    monkeypatch.setattr(context_capacity, "AsyncAnthropic", create_client)
    llm = AnthropicClient("test", api_key="test", base_url="https://api.anthropic.com")
    context = Context[None](instruction="系统", messages=(UserMessage("问题"),))
    settings = ModelSettings(model_id="test", effort=Effort.FAST, report_context_usage=True)

    async def run() -> None:
        capacity = await llm.capacity.fetch("test")
        assert capacity == ContextCapacity(130_000, "official_api")
        assert llm.capacity.cached("test") == capacity
        assert await llm.count_context_input(context, settings) == 148
        assert await llm.count_context_input(context, settings) == 148
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=None)
        window = ContextWindow("test", "assembling")
        stream = llm.stream(context, settings)
        events = assembler.consume(stream, context_window=window, provider=llm.provider)
        windows = [
            event.to_dict()["context_window"] async for event in events if event.context_window
        ]
        assert windows[-2]["total_tokens"] == 149
        assert not windows[-2]["is_estimated"]
        assert windows[-1]["capacity_tokens"] == 130_000
        assert windows[-1]["total_tokens"] == 151
        assert not windows[-1]["is_estimated"]

    asyncio.run(run())
    assert paths == ["/v1/models/test", "/v1/messages/count_tokens", "/v1/messages"]
    assert all(client.is_closed for client in clients)


@pytest.mark.parametrize("delta_usage", [None, {}, {"input_tokens": 120}])
def test_anthropic_start_usage_cannot_replace_missing_final_output_count(
    monkeypatch: pytest.MonkeyPatch, delta_usage: dict[str, int] | None,
) -> None:
    text = "实际输出" * 50
    message = {
        "id": "msg", "type": "message", "role": "assistant", "model": "test",
        "content": [], "usage": {"input_tokens": 100, "output_tokens": 1},
    }
    frames: list[dict[str, Any]] = [
        {"type": "message_start", "message": message},
        {
            "type": "content_block_start", "index": 0,
            "content_block": {"type": "text", "text": ""},
        },
        {
            "type": "content_block_delta", "index": 0,
            "delta": {"type": "text_delta", "text": text},
        },
        {"type": "content_block_stop", "index": 0},
    ]
    if delta_usage is not None:
        delta = {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn", "stop_sequence": None},
            "usage": delta_usage,
        }
        frames.append(delta)
    frames.append({"type": "message_stop"})

    async def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/messages"
        data = "".join(f"event: {row['type']}\ndata: {json.dumps(row)}\n\n" for row in frames)
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, content=data)

    def create_client(**options: Any) -> AsyncAnthropic:
        client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        return AsyncAnthropic(http_client=client, **options)

    monkeypatch.setattr(anthropic_client, "AsyncAnthropic", create_client)
    llm = AnthropicClient("test", api_key="test", base_url="https://example.org")
    context = Context[None](None, (UserMessage("问题"),))
    settings = ModelSettings(
        model_id="test", effort=Effort.FAST, report_context_usage=True,
        budget=ContextBudget(None, ()),
    )

    async def run() -> None:
        assembler = TurnEventAssembler(MAIN, uuid4(), turn_id=None)
        window = ContextWindow("test", "assembling", input_tokens=79)
        stream = llm.stream(context, settings)
        events = assembler.consume(stream, context_window=window, provider=llm.provider)
        windows = [
            event.to_dict()["context_window"] async for event in events if event.context_window
        ]
        assert windows[1]["total_tokens"] == 101
        assert assembler.last_result.text == text
        usage = assembler.last_result.usage
        assert usage is not None and usage.input_tokens_known and not usage.output_tokens_known
        assert windows[-1]["input_tokens"] == (delta_usage or {}).get("input_tokens", 100)
        assert windows[-1]["output_tokens_so_far"] == 150
        assert windows[-1]["is_estimated"]

    asyncio.run(run())


@pytest.mark.parametrize("status", [404, 405, 501])
def test_anthropic_unsupported_counts_are_cached(
    monkeypatch: pytest.MonkeyPatch, status: int,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    paths: list[str] = []

    async def upstream(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(status, json={"error": {"message": "unsupported"}})

    def create_client(**options: Any) -> AsyncAnthropic:
        client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        return AsyncAnthropic(http_client=client, **options)

    monkeypatch.setattr(anthropic_client, "AsyncAnthropic", create_client)
    llm = AnthropicClient("test", api_key="test", base_url="https://example.org")
    settings = ModelSettings(model_id="test", effort=Effort.FAST)

    async def run() -> None:
        for question in ("问题", "另一个问题"):
            context = Context[None](instruction=None, messages=(UserMessage(question),))
            assert await llm.count_context_input(context, settings) is None

    asyncio.run(run())
    assert paths == ["/v1/messages/count_tokens"]


def test_capacity_cache_expires_after_error_and_prioritizes_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = 0.0
    monkeypatch.setattr(context_usage, "time", SimpleNamespace(monotonic=lambda: clock))
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    calls: list[str] = []
    metadata = {
        "id": "test", "object": "model", "created": 0, "owned_by": "test",
        "context_length": True, "context_window": 96_000, "max_model_len": 88_000,
        "max_input_tokens": 75_000, "max_output_tokens": 32_000,
    }
    assert metadata_context_length(metadata) == 96_000
    assert metadata_context_length({"max_input_tokens": 77}) == 77
    assert metadata_context_length({"max_output_tokens": 42}) is None

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        calls.append(request.url.path)
        if len(calls) == 1:
            return httpx2.Response(503, json={"error": {"message": "temporary"}})
        return httpx2.Response(200, json=metadata)

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(context_capacity, "AsyncOpenAI", create_client)
    endpoint = ProviderEndpoint(
        uuid4(), uuid4(), "openai", "chat", "https://example.org/v1", "test", "test",
        {"context_length": 100_000},
    )
    model = build_resolved_model(endpoint, Effort.FAST)
    context = Context[None](instruction=None, messages=(UserMessage("问题"),))

    async def run() -> None:
        nonlocal clock
        first = await assess_context(context, model, model.settings)
        assert first.capacity is None and first.capacity_checked
        assert fit_output(model.settings, first).max_tokens is None
        assert model.fetch_capacity is not None
        assert await model.fetch_capacity("test") is None
        assert len(calls) == 1
        clock += 31
        found = await assess_context(context, model, model.settings)
        assert found.capacity == ContextCapacity(96_000, "endpoint_metadata")
        assert await model.fetch_capacity("test") == found.capacity
        assert len(calls) == 2
        clock += context_usage._CACHE_TTL
        metadata["context_window"] = 120_000
        updated = await assess_context(context, model, model.settings)
        assert updated.capacity == ContextCapacity(120_000, "endpoint_metadata")
        assert len(calls) == 3

    asyncio.run(run())


def test_model_management_probes_forward_database_session(monkeypatch: pytest.MonkeyPatch) -> None:
    db = AsyncSession()
    workspace_id = uuid4()
    request = Request({"type": "http"})
    payload = ModelProbeRequest(
        provider_id=uuid4(), provider="openai", base_url="https://example.org/v1", model_name="m",
    )
    endpoint = ProviderEndpoint(
        payload.provider_id, workspace_id, "openai", "chat", payload.base_url, "test", "m", {},
    )
    read = AsyncMock(return_value=endpoint)
    monkeypatch.setattr(actions.model_scripts, "read_provider_endpoint", read)
    paths: list[str] = []

    async def metadata(
        session: AsyncSession, workspace: UUID, probe: ModelProbeRequest,
    ) -> dict[str, Any]:
        assert (session, workspace, probe) == (db, workspace_id, payload)
        return {"supported_reasoning_efforts": ["high"]}

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        assert request.headers["authorization"] == "Bearer test"
        return httpx2.Response(200, json={"context_window": 48_000, "max_model_len": 32_000})

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(context_capacity, "AsyncOpenAI", create_client)
    monkeypatch.setattr(actions, "probe_metadata", metadata)

    async def run() -> None:
        async with db:
            user = Mock(spec=AuthenticatedUser)
            context = await api.detect_context(db, payload, request, user, workspace_id)
            reasoning = await api.detect_reasoning(db, payload, request, user, workspace_id)
            assert context["data"]["context_length"] == 48_000
            assert reasoning["data"]["default"] == "high"
            read.assert_awaited_once_with(db, workspace_id, payload.provider_id)
            official = ModelProbeRequest(
                provider="openai", base_url="https://api.openai.com/v1",
                model_name="gpt-4o", api_key=SecretStr("test"),
            )
            result = await actions.detect_context(db, workspace_id, official)
            assert result["context_length"] == 48_000
            assert result["source"] == "models_endpoint"
            assert paths == ["/v1/models/m", "/v1/models/gpt-4o"]

    asyncio.run(run())


def test_invalid_model_address_retains_management_error() -> None:
    payload = ModelProbeRequest(
        provider="openai", base_url="https://[zz::zz]",
        model_name="test", api_key=SecretStr("test"),
    )

    async def run() -> None:
        async with AsyncSession() as db:
            with pytest.raises(AgentException, match="模型服务地址") as caught:
                await actions.detect_context(db, uuid4(), payload)
            assert caught.value.status_code == 400

    asyncio.run(run())


@pytest.mark.parametrize(
    "status,shape", [(404, "data"), (405, "models"), (501, "array"), (200, "data")],
)
def test_model_list_fallback_is_shared_by_budget_and_management(
    monkeypatch: pytest.MonkeyPatch, status: int, shape: str,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    paths: list[str] = []
    rows = [{"id": "other", "context_window": 1}, {"name": "target", "max_context_length": 98_304}]

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/models/target":
            return httpx2.Response(status, json={"id": "target", "max_output_tokens": 5000})
        assert request.url.path == "/v1/models"
        return httpx2.Response(200, json=rows if shape == "array" else {shape: rows})

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(context_capacity, "AsyncOpenAI", create_client)
    payload = ModelProbeRequest(
        provider="openai_compatible", base_url="https://example.org/v1",
        model_name="target", api_key=SecretStr("test"),
    )
    reader = ModelCapacityReader("openai", (payload.base_url, "test"))

    async def run() -> None:
        results = await asyncio.gather(reader.fetch("target"), reader.fetch("target"))
        expected = ContextCapacity(98_304, "endpoint_metadata")
        assert results == [expected, expected]
        assert paths == ["/v1/models/target", "/v1/models"]
        async with AsyncSession() as db:
            result = await actions.detect_context(db, uuid4(), payload)
        assert result["context_length"] == expected.tokens
        assert paths == ["/v1/models/target", "/v1/models"] * 2

    asyncio.run(run())


def test_official_model_without_window_does_not_use_a_static_or_output_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    paths: list[str] = []

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/models/gpt-4o":
            return httpx2.Response(200, json={"id": "gpt-4o", "max_output_tokens": 32_000})
        if request.url.path == "/v1/models":
            rows = [
                {"id": "different", "context_length": 200_000},
                {"id": "gpt-4o", "max_tokens": 1},
            ]
            return httpx2.Response(200, json={"data": rows})
        return httpx2.Response(200, json={"context_window": 104_000})

    def create_client(**options: Any) -> AsyncOpenAI:
        client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=client, **options)

    monkeypatch.setattr(context_capacity, "AsyncOpenAI", create_client)
    payload = ModelProbeRequest(
        provider="openai", base_url="https://api.openai.com/v1", model_name="gpt-4o",
        api_key=SecretStr("test"),
    )
    reader = ModelCapacityReader("openai", (payload.base_url, "test"))

    async def run() -> None:
        assert await reader.fetch("gpt-4o") is None
        assert await reader.fetch("other") == ContextCapacity(104_000, "official_api")
        assert await reader.fetch("gpt-4o") is None
        assert paths == ["/v1/models/gpt-4o", "/v1/models", "/v1/models/other"]
        async with AsyncSession() as db:
            result = await actions.detect_context(db, uuid4(), payload)
        assert result["source"] == "none" and result["context_length"] == 0
        assert "手动" not in str(result["notes"])

    asyncio.run(run())


def test_capacity_cache_is_isolated_by_credentials_endpoint_and_protocol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    probe = AsyncMock(side_effect=[10_000, 20_000, 30_000, 40_000])
    monkeypatch.setattr(ModelCapacityReader, "probe", probe)
    first = ("https://example.org/v1", "test")
    readers = [
        ModelCapacityReader("openai", first),
        ModelCapacityReader("openai", (first[0], "second")),
        ModelCapacityReader("openai", ("https://other.example.org", first[1])),
        ModelCapacityReader("anthropic", first),
        ModelCapacityReader("openai", first),
    ]

    async def run() -> None:
        for reader, expected in zip(readers, [10_000, 20_000, 30_000, 40_000, 10_000], strict=True):
            assert await reader.fetch("same") == ContextCapacity(expected, "endpoint_metadata")
        assert probe.await_count == 4

    asyncio.run(run())


def test_budget_bounds_capacity_lookup_and_cancels_a_slow_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    monkeypatch.setattr(context_capacity, "_METADATA_TIMEOUT", 0.02)
    cancelled = asyncio.Event()

    async def slow_probe(self: ModelCapacityReader, model_id: str) -> int:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        raise AssertionError("慢查询应已取消")

    monkeypatch.setattr(ModelCapacityReader, "probe", slow_probe)
    endpoint = ProviderEndpoint(
        uuid4(), uuid4(), "openai", "chat", "https://example.org/v1", "test", "slow",
        {"context_length": 2048},
    )
    model = build_resolved_model(endpoint, Effort.FAST)
    context = Context[None](None, (UserMessage("测试"),))

    async def run() -> None:
        async with asyncio.timeout(1):
            result = await assess_context(context, model, model.settings)
        assert result.capacity is None and result.capacity_checked
        assert cancelled.is_set()

    asyncio.run(run())


def test_management_reports_only_the_upstream_status_on_authentication_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    paths: list[str] = []

    async def upstream(request: httpx.Request) -> httpx.Response:
        paths.append(request.url.path)
        return httpx.Response(401, json={"error": {"message": "上游内部详情"}})

    def create_client(**options: Any) -> AsyncAnthropic:
        client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
        return AsyncAnthropic(http_client=client, **options)

    monkeypatch.setattr(context_capacity, "AsyncAnthropic", create_client)
    payload = ModelProbeRequest(
        provider="anthropic", base_url="https://example.org", model_name="model",
        api_key=SecretStr("test"),
    )

    async def run() -> None:
        async with AsyncSession() as db:
            with pytest.raises(AgentException) as error:
                await actions.detect_context(db, uuid4(), payload)
        assert error.value.status_code == 400
        assert error.value.details == {"upstream_status": 401}
        assert "上游内部详情" not in str(error.value)
        assert "上游内部详情" not in caplog.text
        assert paths == ["/v1/models/model"]

    asyncio.run(run())
