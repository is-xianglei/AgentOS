"""Responses 计数能力和生成用量的回归测试。"""

import asyncio
import json
from collections import OrderedDict
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx2
import pytest
from openai import NOT_GIVEN, APIStatusError, AsyncOpenAI

from core.context_usage import ContextBudget
from core.events import MAIN, EventType, StreamEvent
from harness.adapters.models import context_usage, openai_client
from harness.adapters.models.openai_client import OpenAIClient
from harness.app.ports import Effort, ModelEventKind, ModelSettings, ResolvedModel
from harness.domain.context import Context
from harness.domain.messages import ArtifactReference, UserMessage
from runtime.lead_context import estimate_context_window
from runtime.step import AgentStep
from runtime.stream_assembler import TurnEventAssembler


def _generation_response() -> httpx2.Response:
    terminal = {
        "type": "response.completed",
        "response": {"usage": {"input_tokens": 25, "output_tokens": 3}},
    }
    data = f"event: response.completed\ndata: {json.dumps(terminal)}\n\n".encode()
    return httpx2.Response(200, headers={"content-type": "text/event-stream"}, content=data)


@pytest.mark.parametrize("unsupported_status", [404, 405, 501])
def test_count_unsupported_is_cached_and_generation_usage_survives(
    monkeypatch: pytest.MonkeyPatch,
    unsupported_status: int,
) -> None:
    count_calls = 0
    generation_calls = 0
    models_calls = 0

    async def run() -> None:
        generation_started = asyncio.Event()
        context = Context[None](instruction="系统", messages=(UserMessage("你好"),))
        emitted: list[StreamEvent] = []

        async def emit(event: StreamEvent) -> None:
            emitted.append(event)

        async def upstream(request: httpx2.Request) -> httpx2.Response:
            nonlocal count_calls, generation_calls, models_calls
            if request.url.path == "/v1/responses/input_tokens":
                count_calls += 1
                await generation_started.wait()
                return httpx2.Response(unsupported_status, json={"error": {"message": "count"}})
            if request.url.path == "/v1/models/deepseek-flash":
                models_calls += 1
                metadata = {
                    "id": "deepseek-flash", "object": "model", "created": 0, "owned_by": "test",
                    "context_window": 96_000,
                }
                return httpx2.Response(200, json=metadata)
            assert request.url.path == "/v1/responses"
            generation_calls += 1
            generation_started.set()
            return _generation_response()

        monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
        monkeypatch.setattr(context_usage, "_counts", OrderedDict())
        clients: list[httpx2.AsyncClient] = []

        def create_client(**options: Any) -> AsyncOpenAI:
            http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
            clients.append(http_client)
            return AsyncOpenAI(http_client=http_client, **options)

        monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
        session_id = uuid4()
        settings = ModelSettings(model_id="deepseek-flash", max_tokens=128)
        for _ in range(2):
            llm = OpenAIClient(
                "deepseek-flash", api_key="test", base_url="https://example.org/v1",
            )
            assembler = TurnEventAssembler(MAIN, session_id, turn_id=None)
            step = AgentStep(llm, assembler, emit, report_context_usage=True)
            async with asyncio.timeout(2):
                await step.run(context, settings)
        assert all(client.is_closed for client in clients)

        windows = [
            event.to_dict()["context_window"] for event in emitted
            if event.type is EventType.CONTEXT_USAGE
        ]
        final_windows = [window for window in windows if window["phase"] == "completed"]
        assert len(final_windows) == 2
        for window in final_windows:
            assert window["input_tokens"] == 25
            assert window["output_tokens_so_far"] == 3
            assert window["capacity_tokens"] == 96_000
            assert window["is_estimated"] is False

    asyncio.run(run())
    assert generation_calls == 2
    assert count_calls == 1
    assert models_calls == 1


def test_count_cache_expires_and_is_scoped_to_connection_and_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    clock = 100.0
    fake_time = SimpleNamespace(monotonic=lambda: clock)
    monkeypatch.setattr(context_usage, "time", fake_time)
    count_calls: list[context_usage.RequestBody] = []
    endpoint = ("https://example.org/v1", "first-key")
    different_credentials = ("https://example.org/v1", "second-key")

    async def count(request: context_usage.RequestBody) -> int:
        count_calls.append(request)
        if "tokens" not in request:
            raise context_usage.CountEndpointUnsupported()
        return request["tokens"]

    async def run() -> None:
        nonlocal clock
        count_with_cache = context_usage.count_with_capability_cache
        unavailable = {"input": "first"}
        available = {"input": "second", "tokens": 10}
        assert await count_with_cache(endpoint, "model-a", unavailable, count) is None
        assert await count_with_cache(endpoint, "model-a", available, count) is None
        assert await count_with_cache(endpoint, "model-b", available, count) == 10
        assert await count_with_cache(different_credentials, "model-a", available, count) == 10
        clock += context_usage._CACHE_TTL
        assert await count_with_cache(endpoint, "model-a", available, count) == 10

    asyncio.run(run())
    assert len(count_calls) == 4


def test_transient_count_failure_can_be_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    count_calls = 0

    async def count(_: context_usage.RequestBody) -> int:
        nonlocal count_calls
        count_calls += 1
        if count_calls == 1:
            raise TimeoutError("计数请求超时")
        return 3

    async def run() -> None:
        count_with_cache = context_usage.count_with_capability_cache
        endpoint = ("https://example.org/v1", "test")
        request = {"input": "test"}
        with pytest.raises(TimeoutError):
            await count_with_cache(endpoint, "model", request, count)
        assert await count_with_cache(endpoint, "model", request, count) == 3

    asyncio.run(run())
    assert count_calls == 2


@pytest.mark.parametrize("preview_first", [True, False])
def test_multimodal_preview_and_stream_share_unsupported_count(
    monkeypatch: pytest.MonkeyPatch, preview_first: bool,
) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    paths: list[str] = []

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/responses/input_tokens":
            return httpx2.Response(404, json={"error": {"message": "unsupported"}})
        assert request.url.path == "/v1/responses"
        return _generation_response()

    def create_client(**options: Any) -> AsyncOpenAI:
        http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=http_client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("vision", api_key="test", base_url="https://example.org/v1")
    settings = ModelSettings(
        model_id="vision", report_context_usage=True, budget=ContextBudget(None, ()),
    )
    model = ResolvedModel(client=llm, settings=settings, count_input=llm.count_context_input)
    image = ArtifactReference(uuid4(), "test.png", "image/png", data=b"test-image")
    context = Context[None](instruction="系统", messages=(UserMessage("看图", (image,)),))

    async def run() -> None:
        if preview_first:
            assert await estimate_context_window(context, model, settings) is None
        events = [event async for event in llm.stream(context, settings)]
        assert events[-1].result is not None
        assert events[-1].result.usage is not None
        assert events[-1].result.usage.input_tokens == 25
        assert await estimate_context_window(context, model, settings) is None

    asyncio.run(run())
    assert paths.count("/v1/responses/input_tokens") == 1
    assert paths.count("/v1/responses") == 1


@pytest.mark.parametrize("timeout, endpoint_timeout", [(3.5, 17.0), (None, 17.0), (None, None)])
def test_multimodal_preview_preserves_exact_count_and_timeout(
    monkeypatch: pytest.MonkeyPatch, timeout: float | None, endpoint_timeout: float | None,
) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    count_calls = 0

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        nonlocal count_calls
        count_calls += 1
        assert request.url.path == "/v1/responses/input_tokens"
        body = json.loads(request.content)
        assert body["model"] == "vision"
        assert body["instructions"] == "系统"
        assert body["reasoning"] == {"effort": "low"}
        assert body["input"][0]["content"][-1] == {
            "type": "input_image",
            "image_url": "data:image/png;base64,dGVzdC1pbWFnZQ==",
        }
        if count_calls == 1:
            return httpx2.Response(503, json={"error": {"message": "retry later"}})
        return httpx2.Response(200, json={"object": "response.input_tokens", "input_tokens": 239})

    def create_client(**options: Any) -> AsyncOpenAI:
        expected_timeout = timeout if timeout is not None else endpoint_timeout
        expected_sdk_timeout = expected_timeout if expected_timeout is not None else NOT_GIVEN
        assert options["timeout"] == expected_sdk_timeout
        assert options["max_retries"] == 0
        http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=http_client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient(
        "vision", api_key="test", base_url="https://example.org/v1",
        timeout=endpoint_timeout, thinking_protocol="openai",
    )
    image = ArtifactReference(uuid4(), "test.png", "image/png", data=b"test-image")
    context = Context[None](instruction="系统", messages=(UserMessage("看图", (image,)),))
    settings = ModelSettings(model_id="vision", effort=Effort.LOW, timeout=timeout)
    model = ResolvedModel(client=llm, settings=settings, count_input=llm.count_context_input)

    async def run() -> None:
        with pytest.raises(APIStatusError) as exc:
            await estimate_context_window(context, model, settings)
        assert exc.value.status_code == 503
        window = await estimate_context_window(context, model, settings)
        assert window is not None
        assert window.input_tokens == 239

    asyncio.run(run())
    assert count_calls == 2


def test_full_input_count_reused_without_category_probes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    paths: list[str] = []

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        if request.url.path == "/v1/responses":
            return _generation_response()
        assert request.url.path == "/v1/responses/input_tokens"
        data = json.loads(request.content)
        assert data["instructions"] == "系统"
        assert data["input"] == [{"role": "user", "content": "问题"}]
        return httpx2.Response(200, json={"object": "response.input_tokens", "input_tokens": 25})

    def create_client(**options: Any) -> AsyncOpenAI:
        http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=http_client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("same-input", api_key="test", base_url="https://example.org/v1")
    context = Context[None](instruction="系统", messages=(UserMessage("问题"),))
    settings = ModelSettings(
        model_id="same-input", report_context_usage=True, budget=ContextBudget(None, ()),
    )

    async def run() -> None:
        counts = await asyncio.gather(
            llm.count_context_input(context, settings), llm.count_context_input(context, settings),
        )
        assert counts == [25, 25]
        events = [event async for event in llm.stream(context, settings)]
        measurements = [event.context_measurement for event in events if event.context_measurement]
        assert len(measurements) == 1
        assert measurements[0].input_tokens == 25
        assert not measurements[0].input_is_estimated
        assert events[-1].kind is ModelEventKind.TURN_RESULT

    asyncio.run(run())
    assert paths == ["/v1/responses/input_tokens", "/v1/responses"]


@pytest.mark.parametrize("measured", [None, 27])
def test_preflight_suppresses_duplicate_requests(
    monkeypatch: pytest.MonkeyPatch, measured: int | None,
) -> None:
    paths: list[str] = []

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        paths.append(request.url.path)
        return _generation_response()

    def create_client(**options: Any) -> AsyncOpenAI:
        http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        return AsyncOpenAI(http_client=http_client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("budget", api_key="test", base_url="https://example.org/v1")
    context = Context[None](instruction="系统", messages=(UserMessage("问题"),))
    budget = ContextBudget(
        capacity=None, breakdown=(), measured_input_tokens=measured, count_attempted=True,
    )
    settings = ModelSettings(model_id="budget", report_context_usage=True, budget=budget)

    async def run() -> None:
        events = [event async for event in llm.stream(context, settings)]
        assert events[-1].kind is ModelEventKind.TURN_RESULT

    asyncio.run(run())
    assert paths == ["/v1/responses"]


def test_slow_count_does_not_hold_terminal_result(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(context_usage, "_count_support", OrderedDict())
    monkeypatch.setattr(context_usage, "_counts", OrderedDict())
    started = asyncio.Event()
    cancelled = asyncio.Event()
    clients: list[httpx2.AsyncClient] = []

    async def upstream(request: httpx2.Request) -> httpx2.Response:
        if request.url.path == "/v1/responses":
            await started.wait()
            return _generation_response()
        assert request.url.path == "/v1/responses/input_tokens"
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()
        raise AssertionError("计数应被取消")

    def create_client(**options: Any) -> AsyncOpenAI:
        http_client = httpx2.AsyncClient(transport=httpx2.MockTransport(upstream))
        clients.append(http_client)
        return AsyncOpenAI(http_client=http_client, **options)

    monkeypatch.setattr(openai_client, "AsyncOpenAI", create_client)
    llm = OpenAIClient("slow", api_key="test", base_url="https://example.org/v1")
    context = Context[None](instruction=None, messages=(UserMessage("问题"),))
    settings = ModelSettings(
        model_id="slow", report_context_usage=True, budget=ContextBudget(None, ()),
    )

    async def run() -> None:
        async with asyncio.timeout(1):
            events = [event async for event in llm.stream(context, settings)]
        assert events[-1].kind is ModelEventKind.TURN_RESULT
        assert cancelled.is_set()
        assert all(client.is_closed for client in clients)

    asyncio.run(run())
